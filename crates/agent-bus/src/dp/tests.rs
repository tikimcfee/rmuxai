use std::io::{Read, Write};
use std::net::{Shutdown, UdpSocket};
use std::os::fd::AsRawFd;
use std::os::unix::fs::PermissionsExt;
use std::os::unix::net::UnixStream as StdUnixStream;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tempfile::TempDir;
use tokio::io::Interest;
use tokio::net::UnixStream;
use tokio::sync::{Notify, mpsc, oneshot, watch};

use crate::contract::{
    PROBE_REASON_NETWORK, PROBE_REASON_WAKE, STREAM_ERR_BAD_REQUEST, STREAM_ERR_REFUSED,
    STREAM_ERR_TIMEOUT, StreamOpenReply,
};
use crate::dp::channel::{
    ERR_SUPERSEDED, SplitChannelPumpParams, effective_datagram_max_bps,
    run_split_channel_data_fd_pump,
};
use crate::dp::close::{
    BridgeExitReason, BridgeRole, ERR_BRIDGE_ERROR, ERR_CLIENT_CLOSED, ERR_SHUTDOWN,
    ExplicitSendStream, bridge_stream,
};
use crate::dp::config::{
    DEFAULT_ADHOC_DATAGRAM_MAX_BPS, DEFAULT_DATAGRAM_MAX_BPS, DEFAULT_DP_PORT, DESKTOP_SEND_WINDOW,
    DpConfig, EDGE_SEND_WINDOW, HARD_MAX_DATAGRAM_BPS, PRIO_BACKGROUND, PRIO_INTERACTIVE,
    PRIO_TRANSCRIPT, peer_dp_addr, priority_for_service,
};
use crate::dp::data_frame::{
    DataFrame, DataFrameOutbox, ResetDirection, read_data_frame, write_data_frame,
};
use crate::dp::endpoint::{
    DpDialOutcome, DpDialParams, DpEndpoint, DpOpenError, DpReload, ResolvedTarget,
    nudge_sender_fn, target_resolver_fn,
};
use crate::dp::ipc::{
    DpIpcClient, DpIpcResp, DpIpcServer, DpIpcTargetReq, DpIpcTargetResp, dp_socket_path,
    recv_fd_frame_async, recv_fd_frame_blocking, send_fd_frame_async, send_fd_frame_blocking,
    verify_peer_uid,
};
use crate::dp::preamble::{
    DP_ERROR_CODES, DataChannelMode, MAX_PREAMBLE_LINE, PreambleError, is_valid_dp_error_code,
    normalize_dp_error_code, read_open_reply, read_open_req, write_open_reply, write_open_req,
};
use crate::dp::tls::{PeerTrustTable, parse_identity_key_der, sni_for_host};
use crate::identity::{Identity, init_identity};
use crate::stream::{ResolvedService, ServiceResolver, StreamDialError, StreamErrorCode};

const TEST_TIMEOUT: Duration = Duration::from_secs(5);

fn make_identity(host: &str) -> (TempDir, Identity) {
    let dir = TempDir::new().expect("tempdir");
    std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(0o700)).unwrap();
    let id = init_identity(dir.path(), host).expect("init_identity");
    (dir, id)
}

fn trust_of(peers: &[&Identity]) -> PeerTrustTable {
    let bundles: Vec<_> = peers.iter().map(|p| p.public_bundle("")).collect();
    PeerTrustTable::from_peers(&bundles).expect("PeerTrustTable::from_peers")
}

async fn write_all_tokio_unix(sock: &UnixStream, data: &[u8]) {
    let mut off = 0;
    while off < data.len() {
        sock.writable().await.expect("unix writable");
        match sock.try_io(Interest::WRITABLE, || {
            #[cfg(target_os = "linux")]
            let flags = libc::MSG_NOSIGNAL | libc::MSG_DONTWAIT;
            #[cfg(not(target_os = "linux"))]
            let flags = libc::MSG_DONTWAIT;
            // SAFETY: open connected socket fd and valid slice.
            let n = unsafe {
                libc::send(
                    sock.as_raw_fd(),
                    data[off..].as_ptr().cast(),
                    data.len() - off,
                    flags,
                )
            };
            if n < 0 {
                Err(std::io::Error::last_os_error())
            } else {
                Ok(n as usize)
            }
        }) {
            Ok(n) => off += n,
            Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => continue,
            Err(e) => panic!("write_all_tokio_unix failed: {e}"),
        }
    }
}

async fn read_to_eof_tokio_unix(sock: &UnixStream) -> Vec<u8> {
    let mut out = Vec::new();
    let mut buf = [0u8; 4096];
    loop {
        sock.readable().await.expect("unix readable");
        match sock.try_io(Interest::READABLE, || {
            // SAFETY: open connected socket fd and valid writable slice.
            let n = unsafe {
                libc::recv(
                    sock.as_raw_fd(),
                    buf.as_mut_ptr().cast(),
                    buf.len(),
                    libc::MSG_DONTWAIT,
                )
            };
            if n < 0 {
                Err(std::io::Error::last_os_error())
            } else {
                Ok(n as usize)
            }
        }) {
            Ok(0) => return out,
            Ok(n) => out.extend_from_slice(&buf[..n]),
            Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => continue,
            Err(e) if e.kind() == std::io::ErrorKind::ConnectionReset => return out,
            Err(e) => panic!("read_to_eof_tokio_unix failed: {e}"),
        }
    }
}

async fn read_exact_tokio_unix(sock: &UnixStream, n: usize) -> Vec<u8> {
    let mut out = Vec::with_capacity(n);
    let mut buf = vec![0u8; n];
    while out.len() < n {
        sock.readable().await.expect("unix readable");
        let want = n - out.len();
        match sock.try_io(Interest::READABLE, || {
            // SAFETY: open connected socket fd and valid writable slice.
            let got = unsafe {
                libc::recv(
                    sock.as_raw_fd(),
                    buf[..want].as_mut_ptr().cast(),
                    want,
                    libc::MSG_DONTWAIT,
                )
            };
            if got < 0 {
                Err(std::io::Error::last_os_error())
            } else {
                Ok(got as usize)
            }
        }) {
            Ok(0) => panic!("unexpected EOF after {} of {n} bytes", out.len()),
            Ok(got) => out.extend_from_slice(&buf[..got]),
            Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => continue,
            Err(e) => panic!("read_exact_tokio_unix failed: {e}"),
        }
    }
    out
}

fn shutdown_write_unix(sock: &UnixStream) {
    // SAFETY: valid open socket fd.
    let rc = unsafe { libc::shutdown(sock.as_raw_fd(), libc::SHUT_WR) };
    assert_eq!(rc, 0, "shutdown(SHUT_WR) failed");
}

async fn setup_raw_quic_pair(
    client_id: &Identity,
    server_id: &Identity,
) -> (
    quinn::Endpoint,
    quinn::Endpoint,
    quinn::Connection,
    quinn::Connection,
) {
    let srv_cfg = DpConfig::hub("127.0.0.1:0".parse().unwrap())
        .build_server_config(server_id, trust_of(&[client_id]))
        .expect("server config");
    let cli_cfg = DpConfig::leaf()
        .build_client_config(client_id, trust_of(&[server_id]))
        .expect("client config");

    let srv_sock = UdpSocket::bind("127.0.0.1:0").expect("bind server udp");
    let srv_addr = srv_sock.local_addr().unwrap();
    let srv_ep = quinn::Endpoint::new(
        DpConfig::leaf().build_endpoint_config(),
        Some(srv_cfg),
        srv_sock,
        Arc::new(quinn::TokioRuntime),
    )
    .expect("server endpoint");

    let cli_sock = UdpSocket::bind("127.0.0.1:0").expect("bind client udp");
    let mut cli_ep = quinn::Endpoint::new(
        DpConfig::leaf().build_endpoint_config(),
        None,
        cli_sock,
        Arc::new(quinn::TokioRuntime),
    )
    .expect("client endpoint");
    cli_ep.set_default_client_config(cli_cfg);

    let srv_accept = async {
        srv_ep
            .accept()
            .await
            .expect("incoming")
            .await
            .expect("server handshake")
    };
    let cli_connect = async {
        cli_ep
            .connect(srv_addr, &sni_for_host(&server_id.host))
            .expect("connect")
            .await
            .expect("client handshake")
    };

    let (srv_conn, cli_conn) = tokio::join!(srv_accept, cli_connect);
    (cli_ep, srv_ep, cli_conn, srv_conn)
}

// ---------------------------------------------------------------------------
// 1. TLS / Per-Host SPKI Pinning (`I2`, Checklist #6 & #10)
// ---------------------------------------------------------------------------

#[tokio::test]
async fn wrong_host_trusted_cert_refused() {
    let (_d1, hub_id) = make_identity("hub");
    let (_d2, ws_id) = make_identity("workstation");
    let (_d3, lap_id) = make_identity("laptop-2");

    // `workstation` trusts BOTH `hub` and `laptop-2`.
    let ws_trust = trust_of(&[&hub_id, &lap_id]);
    // Server runs with `laptop-2`'s identity (trusting `workstation`).
    let lap_trust = trust_of(&[&ws_id]);

    let lap_ep = DpEndpoint::bind(
        &lap_id,
        lap_trust,
        DpConfig::hub("127.0.0.1:0".parse().unwrap()),
    )
    .expect("bind laptop-2");
    lap_ep.set_resolver(Some(target_resolver_fn(|caller, _svc| async move {
        assert_eq!(caller, "workstation");
        let (a, b) = UnixStream::pair().unwrap();
        tokio::spawn(async move {
            write_all_tokio_unix(&b, b"ok").await;
        });
        Ok(ResolvedTarget {
            stream: a,
            on_close: None,
        })
    })));
    let lap_addr = lap_ep.local_addr().unwrap().to_string();

    let ws_ep = DpEndpoint::bind(&ws_id, ws_trust, DpConfig::leaf()).expect("bind workstation");

    // Dialing `laptop-2`'s address while intending `"hub"` MUST be refused by
    // PinnedServerVerifier even though `laptop-2` IS in `workstation`'s trust table!
    let wrong_host_res = ws_ep
        .open_bi_stream("hub", "termd/agents", Some(&lap_addr), None)
        .await;
    assert!(
        matches!(wrong_host_res, Err(DpOpenError::FallbackZenoh { .. })),
        "expected handshake refusal when laptop-2 cert answers for intended host hub, got: {:?}",
        wrong_host_res.err()
    );

    // Clear failure cache (simulating probe/link event) and confirm dialing the
    // exact matching host `"laptop-2"` succeeds!
    ws_ep.on_peer_link_up("laptop-2");
    let ok = tokio::time::timeout(
        TEST_TIMEOUT,
        ws_ep.open_bi_stream("laptop-2", "termd/agents", Some(&lap_addr), None),
    )
    .await
    .expect("dial timeout")
    .expect("matching host laptop-2 must succeed");

    let mut recv = ok.recv;
    let mut send = ok.send;
    let data = recv.read_to_end(16).await.expect("read ok");
    assert_eq!(data, b"ok");
    let _ = send.finish();
    let _ = send.stopped().await;
    drop(ok.guard);

    ws_ep.shutdown().await;
    lap_ep.shutdown().await;
}

#[tokio::test]
async fn untrusted_client_cert_refused() {
    let (_d1, hub_id) = make_identity("hub");
    let (_d2, ws_id) = make_identity("workstation");
    let (_d3, lap_id) = make_identity("laptop-2");

    // Hub trusts ONLY `workstation`, NOT `laptop-2`.
    let hub_ep = DpEndpoint::bind(
        &hub_id,
        trust_of(&[&ws_id]),
        DpConfig::hub("127.0.0.1:0".parse().unwrap()),
    )
    .expect("bind hub");
    let hub_addr = hub_ep.local_addr().unwrap().to_string();

    // `laptop-2` trusts `hub`, so server cert passes, but `hub`'s PinnedClientVerifier
    // must reject `laptop-2`'s untrusted client cert.
    let mut lap_cfg = DpConfig::leaf();
    lap_cfg.connect_timeout = Duration::from_secs(2);
    let lap_ep = DpEndpoint::bind(&lap_id, trust_of(&[&hub_id]), lap_cfg).expect("bind laptop-2");

    let res = lap_ep
        .open_bi_stream("hub", "termd/agents", Some(&hub_addr), None)
        .await;
    assert!(
        matches!(res, Err(DpOpenError::FallbackZenoh { .. })),
        "untrusted client must be refused"
    );

    lap_ep.shutdown().await;
    hub_ep.shutdown().await;
}

#[test]
fn config_and_sni_and_key_helpers() {
    let desktop = DpConfig::leaf();
    assert!(desktop.build_transport_config().is_ok());

    let mut edge = DpConfig::leaf();
    edge.edge_profile = true;
    edge.enable_gso = Some(false);
    assert!(edge.build_transport_config().is_ok());

    assert_eq!(priority_for_service("termd/agents"), PRIO_INTERACTIVE);
    assert_eq!(priority_for_service("transcript/worker"), PRIO_TRANSCRIPT);
    assert_eq!(
        priority_for_service("transcript-session/abc123"),
        PRIO_TRANSCRIPT
    );
    assert_eq!(priority_for_service("index.sync/v1"), PRIO_BACKGROUND);

    assert_eq!(
        peer_dp_addr("tls://192.0.2.10:7422", DEFAULT_DP_PORT).unwrap(),
        "192.0.2.10:7423"
    );
    assert_eq!(
        peer_dp_addr("tls://hub.example:7422", 8423).unwrap(),
        "hub.example:8423"
    );
    assert_eq!(
        peer_dp_addr("tls://[::1]:7422", DEFAULT_DP_PORT).unwrap(),
        "[::1]:7423"
    );
    assert!(peer_dp_addr("http://hub:7422", DEFAULT_DP_PORT).is_err());

    assert_eq!(sni_for_host("hub"), "hub");
    assert_eq!(sni_for_host("laptop-2"), "laptop-2");
    let numeric_sni = sni_for_host("123");
    assert!(rustls_pki_types::DnsName::try_from(numeric_sni.as_str()).is_ok());

    let (_d, id) = make_identity("workstation");
    assert!(parse_identity_key_der(&id.key_pem).is_ok());
}

#[tokio::test]
async fn legacy_sec1_ec_key_completes_mtls_handshake() {
    use base64::Engine as _;
    use rustls_pki_types::PrivateKeyDer;
    use rustls_pki_types::pem::PemObject;

    let (_d1, hub_id) = make_identity("hub");
    let (_d2, mut ws_id) = make_identity("workstation");

    // Extract the inner SEC 1 ECPrivateKey OCTET STRING from PKCS#8 P-256 DER
    // and re-encode as a Go-era SEC 1 EC private-key PEM.
    let PrivateKeyDer::Pkcs8(pkcs8) = PrivateKeyDer::from_pem_slice(&ws_id.key_pem).unwrap() else {
        panic!("expected PKCS#8 key from init_identity");
    };
    let der = pkcs8.secret_pkcs8_der();
    // PKCS#8 P-256 layout: SEQUENCE { ver(3), algId(21), OCTET STRING { sec1 } }
    let octet_pos = der
        .windows(2)
        .position(|w| w[0] == 0x04 && w[1] > 0x40)
        .expect("locate SEC 1 OCTET STRING inside PKCS#8");
    let sec1_len = der[octet_pos + 1] as usize;
    let sec1_der = &der[octet_pos + 2..octet_pos + 2 + sec1_len];
    let b64 = base64::engine::general_purpose::STANDARD.encode(sec1_der);
    let pem_begin = concat!("-----BEGIN ", "EC PRIVATE KEY-----");
    let pem_end = concat!("-----END ", "EC PRIVATE KEY-----");
    let sec1_pem = format!("{pem_begin}\n{b64}\n{pem_end}\n");
    ws_id.key_pem = sec1_pem.into_bytes();

    // Verify full QUIC TLS 1.3 mTLS handshake succeeds with the legacy SEC 1 key!
    let (cli_ep, srv_ep, _cli_conn, _srv_conn) = setup_raw_quic_pair(&ws_id, &hub_id).await;
    cli_ep.close(quinn::VarInt::from_u32(0), b"done");
    srv_ep.close(quinn::VarInt::from_u32(0), b"done");
}

// ---------------------------------------------------------------------------
// 2. Preamble (`J1`, Checklist #4)
// ---------------------------------------------------------------------------

#[tokio::test]
async fn preamble_roundtrip_all_9_error_codes_pipelining_and_oversize() {
    let (_d1, hub_id) = make_identity("hub");
    let (_d2, ws_id) = make_identity("workstation");
    let (cli_ep, srv_ep, cli_conn, srv_conn) = setup_raw_quic_pair(&ws_id, &hub_id).await;

    // 1. All 9 error codes roundtrip + unknown code normalizes to `refused`.
    assert_eq!(DP_ERROR_CODES.len(), 9);
    for &code in &DP_ERROR_CODES {
        assert!(is_valid_dp_error_code(code));
        assert_eq!(normalize_dp_error_code(code).as_str(), code);
    }
    assert!(!is_valid_dp_error_code("bogus_code"));
    assert_eq!(
        normalize_dp_error_code("bogus_code").as_str(),
        STREAM_ERR_REFUSED
    );

    // 2. Pipelined bytes after `\n` are preserved in leftover.
    let (mut c_send, mut c_recv) = cli_conn.open_bi().await.unwrap();
    let srv_task = tokio::spawn(async move {
        let (mut s_send, mut s_recv) = srv_conn.accept_bi().await.unwrap();
        let (req, leftover) = read_open_req(&mut s_recv).await.unwrap();
        assert_eq!(req.service, "termd/agents");
        assert_eq!(leftover, b"pipelined-c2s");
        write_open_reply(&mut s_send, &StreamOpenReply::ok(0))
            .await
            .unwrap();
        s_send.write_all(b"pipelined-s2c").await.unwrap();
        s_send.finish().unwrap();
        let _ = s_send.stopped().await;

        // 3. Oversize request (> 4096 B) rejected with PreambleError::TooLong.
        let (_s2_send, mut s2_recv) = srv_conn.accept_bi().await.unwrap();
        let err = read_open_req(&mut s2_recv).await.unwrap_err();
        assert_eq!(err, PreambleError::TooLong);
    });

    write_open_req(&mut c_send, "termd/agents").await.unwrap();
    c_send.write_all(b"pipelined-c2s").await.unwrap();
    c_send.finish().unwrap();

    let (reply, leftover) = read_open_reply(&mut c_recv).await.unwrap();
    assert!(reply.ok);
    let mut rest = leftover;
    rest.extend_from_slice(&c_recv.read_to_end(64).await.unwrap());
    assert_eq!(rest, b"pipelined-s2c");

    // Send an oversize line with no newline within 4096 bytes.
    let (mut c2_send, _c2_recv) = cli_conn.open_bi().await.unwrap();
    let big = vec![b'a'; MAX_PREAMBLE_LINE + 64];
    let _ = c2_send.write_all(&big).await;
    let _ = c2_send.finish();

    tokio::time::timeout(TEST_TIMEOUT, srv_task)
        .await
        .expect("server task timeout")
        .unwrap();

    cli_ep.close(quinn::VarInt::from_u32(0), b"done");
    srv_ep.close(quinn::VarInt::from_u32(0), b"done");
}

// ---------------------------------------------------------------------------
// 3. Bidirectional Streams on One Leaf-Dialed Connection + Hub->Leaf Nudge
//    + Leaf-Only Rebind (`M7`) + Event-Driven Idle Close (`J9`)
// ---------------------------------------------------------------------------

#[tokio::test]
async fn bidirectional_streams_over_one_leaf_dialed_connection_with_nudge_and_idle_close() {
    let (_d1, hub_id) = make_identity("hub");
    let (_d2, ws_id) = make_identity("workstation");

    let hub_ep = DpEndpoint::bind(
        &hub_id,
        trust_of(&[&ws_id]),
        DpConfig::hub("127.0.0.1:0".parse().unwrap()),
    )
    .expect("bind hub");
    let hub_addr = hub_ep.local_addr().unwrap().to_string();

    let leaf_ep =
        DpEndpoint::bind(&ws_id, trust_of(&[&hub_id]), DpConfig::leaf()).expect("bind workstation");

    // M7: Hub never rebinds; leaf rebinds cleanly.
    assert!(!hub_ep.rebind_on_network_change().unwrap());
    assert!(leaf_ep.rebind_on_network_change().unwrap());

    // Wire event-driven hub -> leaf nudge over an in-memory channel (simulating
    // `rmux/workstation/rpc/dp_nudge/hub`).
    let (nudge_tx, mut nudge_rx) = mpsc::unbounded_channel::<String>();
    hub_ep.set_nudge_sender(Some(nudge_sender_fn(move |leaf_host| {
        let tx = nudge_tx.clone();
        async move {
            tx.send(leaf_host).map_err(|e| anyhow::anyhow!("{e}"))?;
            Ok(())
        }
    })));

    let leaf_for_nudge = leaf_ep.clone();
    let hub_addr_for_nudge = hub_addr.clone();
    let nudge_task = tokio::spawn(async move {
        while let Some(target_leaf) = nudge_rx.recv().await {
            assert_eq!(target_leaf, "workstation");
            leaf_for_nudge
                .dial_peer("hub", &hub_addr_for_nudge)
                .await
                .expect("leaf dial_peer on nudge");
        }
    });

    // Install echo resolvers on both ends, asserting verified caller identities.
    hub_ep.set_resolver(Some(target_resolver_fn(|caller, svc| async move {
        assert_eq!(caller, "workstation");
        assert_eq!(svc, "termd/hub-ns");
        let (a, b) = UnixStream::pair().unwrap();
        tokio::spawn(async move {
            let msg = read_exact_tokio_unix(&b, 11).await;
            assert_eq!(msg, b"leaf-to-hub");
            write_all_tokio_unix(&b, b"hub-echo-ok").await;
        });
        Ok(ResolvedTarget {
            stream: a,
            on_close: None,
        })
    })));

    leaf_ep.set_resolver(Some(target_resolver_fn(|caller, svc| async move {
        assert_eq!(caller, "hub");
        assert_eq!(svc, "termd/leaf-ns");
        let (a, b) = UnixStream::pair().unwrap();
        tokio::spawn(async move {
            let msg = read_exact_tokio_unix(&b, 11).await;
            assert_eq!(msg, b"hub-to-leaf");
            write_all_tokio_unix(&b, b"leaf-echo!!").await;
        });
        Ok(ResolvedTarget {
            stream: a,
            on_close: None,
        })
    })));

    // Step 1: Hub opens a stream to outbound-only leaf (`peer_addr = None` -> nudge).
    let (hub_viewer, hub_bridge_sock) = UnixStream::pair().unwrap();
    let outcome1 = tokio::time::timeout(
        TEST_TIMEOUT,
        hub_ep.dial_and_bridge(
            DpDialParams::new("workstation", "termd/leaf-ns").with_write_ok_reply(false),
            hub_bridge_sock,
        ),
    )
    .await
    .expect("hub->leaf dial timeout");
    assert_eq!(outcome1, DpDialOutcome::Connected);

    // Step 2: While hub->leaf stream is open, leaf opens a leaf->hub stream
    // over the EXACT SAME single QUIC connection!
    let (leaf_viewer, leaf_bridge_sock) = UnixStream::pair().unwrap();
    let outcome2 = tokio::time::timeout(
        TEST_TIMEOUT,
        leaf_ep.dial_and_bridge(
            DpDialParams::new("hub", "termd/hub-ns")
                .with_peer_addr(&hub_addr)
                .with_write_ok_reply(false),
            leaf_bridge_sock,
        ),
    )
    .await
    .expect("leaf->hub dial timeout");
    assert_eq!(outcome2, DpDialOutcome::Connected);

    // Verify exactly ONE QUIC connection carries BOTH directions symmetrically.
    assert_eq!(hub_ep.stats().active_connections, 1);
    assert_eq!(leaf_ep.stats().active_connections, 1);

    // Exchange payloads on both streams concurrently.
    write_all_tokio_unix(&hub_viewer, b"hub-to-leaf").await;
    write_all_tokio_unix(&leaf_viewer, b"leaf-to-hub").await;
    shutdown_write_unix(&hub_viewer);
    shutdown_write_unix(&leaf_viewer);

    let (got_from_leaf, got_from_hub) = tokio::join!(
        read_to_eof_tokio_unix(&hub_viewer),
        read_to_eof_tokio_unix(&leaf_viewer)
    );
    assert_eq!(got_from_leaf, b"leaf-echo!!");
    assert_eq!(got_from_hub, b"hub-echo-ok");

    drop(hub_viewer);
    drop(leaf_viewer);

    // Step 3: Event-driven idle close (`J9`) — both endpoints immediately close
    // the connection once the last stream's `stopped()` resolves (ZERO timers!).
    tokio::time::timeout(TEST_TIMEOUT, hub_ep.wait_all_connections_closed())
        .await
        .expect("hub idle close");
    tokio::time::timeout(TEST_TIMEOUT, leaf_ep.wait_all_connections_closed())
        .await
        .expect("leaf idle close");
    assert_eq!(hub_ep.stats().active_connections, 0);
    assert_eq!(leaf_ep.stats().active_connections, 0);

    nudge_task.abort();
    leaf_ep.shutdown().await;
    hub_ep.shutdown().await;
}

// ---------------------------------------------------------------------------
// 4. Close-Semantics Matrix (All 6 Rows — `I4`, Checklist #7)
// ---------------------------------------------------------------------------

#[tokio::test]
async fn close_matrix_row1_target_eof_and_econnreset_drain_error_restart() {
    let (_d1, hub_id) = make_identity("hub");
    let (_d2, ws_id) = make_identity("workstation");

    // Part A: Target writes `ERROR restart\n` and closes cleanly (EOF) while
    // connection idle-closes immediately once `bridge_stream` returns.
    let hub_ep = DpEndpoint::bind(
        &hub_id,
        trust_of(&[&ws_id]),
        DpConfig::hub("127.0.0.1:0".parse().unwrap()),
    )
    .expect("bind hub");
    let hub_addr = hub_ep.local_addr().unwrap().to_string();
    let leaf_ep =
        DpEndpoint::bind(&ws_id, trust_of(&[&hub_id]), DpConfig::leaf()).expect("bind leaf");

    let target_done = Arc::new(Notify::new());
    let target_done_cl = Arc::clone(&target_done);
    hub_ep.set_resolver(Some(target_resolver_fn(move |_caller, _svc| {
        let done = Arc::clone(&target_done_cl);
        async move {
            let (svc_bridge, svc_app) = UnixStream::pair().unwrap();
            tokio::spawn(async move {
                write_all_tokio_unix(&svc_app, b"ERROR restart\n").await;
                drop(svc_app);
            });
            Ok(ResolvedTarget {
                stream: svc_bridge,
                on_close: Some(Box::new(move |reason, _| {
                    assert!(
                        reason == "local_close" || reason == "eof",
                        "unexpected target close reason: {reason}"
                    );
                    done.notify_one();
                })),
            })
        }
    })));

    let (viewer, viewer_bridge) = UnixStream::pair().unwrap();
    let res = leaf_ep
        .dial_and_bridge(
            DpDialParams::new("hub", "termd/agents")
                .with_peer_addr(&hub_addr)
                .with_write_ok_reply(false),
            viewer_bridge,
        )
        .await;
    assert_eq!(res, DpDialOutcome::Connected);

    let got = tokio::time::timeout(TEST_TIMEOUT, read_to_eof_tokio_unix(&viewer))
        .await
        .expect("viewer read timeout");
    assert_eq!(got, b"ERROR restart\n");
    drop(viewer);

    tokio::time::timeout(TEST_TIMEOUT, target_done.notified())
        .await
        .expect("target close hook");
    tokio::time::timeout(TEST_TIMEOUT, hub_ep.wait_all_connections_closed())
        .await
        .expect("hub connection idle close after FIN stopped()");
    tokio::time::timeout(TEST_TIMEOUT, leaf_ep.wait_all_connections_closed())
        .await
        .expect("leaf connection idle close");

    leaf_ep.shutdown().await;
    hub_ep.shutdown().await;

    // Part B: Direct Row 1 `ECONNRESET` after bytes read (target has unread c2s
    // bytes in its socket recv buffer when it writes `ERROR restart\n` and closes).
    let (cli_ep, srv_ep, cli_conn, srv_conn) = setup_raw_quic_pair(&ws_id, &hub_id).await;
    let (c_send, c_recv) = cli_conn.open_bi().await.unwrap();
    let (mut c_send_init, c_recv) = (c_send, c_recv);
    // Write 1 byte so server's accept_bi yields immediately.
    c_send_init.write_all(b"X").await.unwrap();
    let (s_send, s_recv) = srv_conn.accept_bi().await.unwrap();

    let (viewer_app, viewer_bridge) = UnixStream::pair().unwrap();
    let (target_bridge, target_app) = UnixStream::pair().unwrap();

    // Put unread bytes into `target_app`'s receive buffer AND write `ERROR restart\n`
    // from `target_app`, then drop `target_app` immediately so reading `target_bridge`
    // yields `ERROR restart\n` followed by `ECONNRESET` on Linux!
    write_all_tokio_unix(&target_bridge, b"unread-c2s-bytes-provoking-econnreset").await;
    write_all_tokio_unix(&target_app, b"ERROR restart\n").await;
    drop(target_app);

    let target_task = tokio::spawn(bridge_stream(
        BridgeRole::Target,
        target_bridge,
        s_send,
        s_recv,
        Vec::new(),
        Vec::new(),
        None,
    ));
    let caller_task = tokio::spawn(bridge_stream(
        BridgeRole::Caller,
        viewer_bridge,
        c_send_init,
        c_recv,
        Vec::new(),
        Vec::new(),
        None,
    ));

    let got = tokio::time::timeout(TEST_TIMEOUT, read_to_eof_tokio_unix(&viewer_app))
        .await
        .expect("viewer read drained ECONNRESET");
    assert_eq!(got, b"ERROR restart\n");
    drop(viewer_app);

    let target_out = tokio::time::timeout(TEST_TIMEOUT, target_task)
        .await
        .unwrap()
        .unwrap();
    assert!(
        matches!(
            target_out.reason,
            BridgeExitReason::LocalDrainedReset
                | BridgeExitReason::LocalClose
                | BridgeExitReason::Eof
        ),
        "expected graceful drained FIN on target, got {:?}",
        target_out.reason
    );
    let _ = tokio::time::timeout(TEST_TIMEOUT, caller_task)
        .await
        .unwrap()
        .unwrap();

    cli_ep.close(quinn::VarInt::from_u32(0), b"done");
    srv_ep.close(quinn::VarInt::from_u32(0), b"done");
}

#[tokio::test]
async fn close_matrix_row2_epipe_writing_c2s_still_drains_s2c() {
    let (_d1, hub_id) = make_identity("hub");
    let (_d2, ws_id) = make_identity("workstation");
    let (cli_ep, srv_ep, cli_conn, srv_conn) = setup_raw_quic_pair(&ws_id, &hub_id).await;

    let (mut c_send, c_recv) = cli_conn.open_bi().await.unwrap();
    c_send.write_all(b"flood-c2s-payload").await.unwrap();
    let (s_send, s_recv) = srv_conn.accept_bi().await.unwrap();

    let (viewer_app, viewer_bridge) = UnixStream::pair().unwrap();
    let (target_bridge, target_app) = UnixStream::pair().unwrap();

    // Target closes its read side (or whole socket after writing its final banner)
    // BEFORE target bridge writes `flood-c2s-payload` -> forces EPIPE on target write!
    write_all_tokio_unix(&target_app, b"ERROR restart\n").await;
    drop(target_app);

    let target_task = tokio::spawn(bridge_stream(
        BridgeRole::Target,
        target_bridge,
        s_send,
        s_recv,
        Vec::new(),
        b"initial-c2s-triggering-epipe".to_vec(),
        None,
    ));
    let caller_task = tokio::spawn(bridge_stream(
        BridgeRole::Caller,
        viewer_bridge,
        c_send,
        c_recv,
        Vec::new(),
        Vec::new(),
        None,
    ));

    // Caller must STILL receive `ERROR restart\n` + clean EOF despite target EPIPE!
    let got = tokio::time::timeout(TEST_TIMEOUT, read_to_eof_tokio_unix(&viewer_app))
        .await
        .expect("viewer read after target EPIPE");
    assert_eq!(got, b"ERROR restart\n");
    drop(viewer_app);

    let target_out = tokio::time::timeout(TEST_TIMEOUT, target_task)
        .await
        .unwrap()
        .unwrap();
    assert!(
        matches!(
            target_out.reason,
            BridgeExitReason::LocalClose
                | BridgeExitReason::LocalDrainedReset
                | BridgeExitReason::Eof
        ),
        "target must finish gracefully after EPIPE, got {:?}",
        target_out.reason
    );
    let _ = tokio::time::timeout(TEST_TIMEOUT, caller_task)
        .await
        .unwrap()
        .unwrap();

    cli_ep.close(quinn::VarInt::from_u32(0), b"done");
    srv_ep.close(quinn::VarInt::from_u32(0), b"done");
}

#[tokio::test]
async fn close_matrix_row3_viewer_shut_wr_keeps_reading_target_response() {
    let (_d1, hub_id) = make_identity("hub");
    let (_d2, ws_id) = make_identity("workstation");
    let (cli_ep, srv_ep, cli_conn, srv_conn) = setup_raw_quic_pair(&ws_id, &hub_id).await;

    let (mut c_send, c_recv) = cli_conn.open_bi().await.unwrap();
    c_send.write_all(b"H").await.unwrap();
    let (s_send, mut s_recv) = srv_conn.accept_bi().await.unwrap();
    let mut b1 = [0u8; 1];
    s_recv.read_exact(&mut b1).await.unwrap();
    assert_eq!(&b1, b"H");

    let (viewer_app, viewer_bridge) = UnixStream::pair().unwrap();
    let (target_bridge, target_app) = UnixStream::pair().unwrap();

    let caller_task = tokio::spawn(bridge_stream(
        BridgeRole::Caller,
        viewer_bridge,
        c_send,
        c_recv,
        Vec::new(),
        Vec::new(),
        None,
    ));
    let target_task = tokio::spawn(bridge_stream(
        BridgeRole::Target,
        target_bridge,
        s_send,
        s_recv,
        Vec::new(),
        Vec::new(),
        None,
    ));

    // Viewer writes request and half-closes write side (`SHUT_WR`), keeping read open.
    write_all_tokio_unix(&viewer_app, b"request-body").await;
    shutdown_write_unix(&viewer_app);

    // Target reads until EOF (proving `send.finish()` propagated `SHUT_WR` to target),
    // and ONLY AFTER seeing EOF writes its response!
    let req = tokio::time::timeout(TEST_TIMEOUT, read_to_eof_tokio_unix(&target_app))
        .await
        .expect("target read EOF after viewer SHUT_WR");
    assert_eq!(req, b"request-body");

    write_all_tokio_unix(&target_app, b"response-after-client-eof").await;
    drop(target_app);

    let resp = tokio::time::timeout(TEST_TIMEOUT, read_to_eof_tokio_unix(&viewer_app))
        .await
        .expect("viewer read response after SHUT_WR");
    assert_eq!(resp, b"response-after-client-eof");
    drop(viewer_app);

    let caller_out = tokio::time::timeout(TEST_TIMEOUT, caller_task)
        .await
        .unwrap()
        .unwrap();
    let target_out = tokio::time::timeout(TEST_TIMEOUT, target_task)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(caller_out.reason, BridgeExitReason::Eof);
    assert!(matches!(
        target_out.reason,
        BridgeExitReason::Eof | BridgeExitReason::LocalClose
    ));

    cli_ep.close(quinn::VarInt::from_u32(0), b"done");
    srv_ep.close(quinn::VarInt::from_u32(0), b"done");
}

#[tokio::test]
async fn close_matrix_row4_viewer_full_close_resets_and_stops_sending() {
    let (_d1, hub_id) = make_identity("hub");
    let (_d2, ws_id) = make_identity("workstation");
    let (cli_ep, srv_ep, cli_conn, srv_conn) = setup_raw_quic_pair(&ws_id, &hub_id).await;

    let (mut c_send, c_recv) = cli_conn.open_bi().await.unwrap();
    c_send.write_all(b"H").await.unwrap();
    let (s_send, mut s_recv) = srv_conn.accept_bi().await.unwrap();
    let mut b1 = [0u8; 1];
    s_recv.read_exact(&mut b1).await.unwrap();

    let (viewer_app, viewer_bridge) = UnixStream::pair().unwrap();
    let (target_bridge, target_app) = UnixStream::pair().unwrap();

    let caller_task = tokio::spawn(bridge_stream(
        BridgeRole::Caller,
        viewer_bridge,
        c_send,
        c_recv,
        Vec::new(),
        Vec::new(),
        None,
    ));
    let target_task = tokio::spawn(bridge_stream(
        BridgeRole::Target,
        target_bridge,
        s_send,
        s_recv,
        Vec::new(),
        Vec::new(),
        None,
    ));

    // Synchronize via 1-byte ping so both bridges are actively running.
    write_all_tokio_unix(&viewer_app, b"!").await;
    assert_eq!(read_exact_tokio_unix(&target_app, 1).await, b"!");

    // Viewer performs full close (not SHUT_WR).
    drop(viewer_app);

    let caller_out = tokio::time::timeout(TEST_TIMEOUT, caller_task)
        .await
        .expect("caller exit timeout")
        .unwrap();
    assert_eq!(caller_out.reason, BridgeExitReason::ClientClosed);

    // Target must immediately see RESET / STOP_SENDING(ERR_CLIENT_CLOSED) and abort.
    let target_out = tokio::time::timeout(TEST_TIMEOUT, target_task)
        .await
        .expect("target exit timeout")
        .unwrap();
    assert_eq!(target_out.reason, BridgeExitReason::RemoteReset);
    assert_eq!(read_to_eof_tokio_unix(&target_app).await, Vec::<u8>::new());

    cli_ep.close(quinn::VarInt::from_u32(0), b"done");
    srv_ep.close(quinn::VarInt::from_u32(0), b"done");
}

#[tokio::test]
async fn close_matrix_row5_quic_connection_lost_abortive_close() {
    let (_d1, hub_id) = make_identity("hub");
    let (_d2, ws_id) = make_identity("workstation");
    let (cli_ep, srv_ep, cli_conn, srv_conn) = setup_raw_quic_pair(&ws_id, &hub_id).await;

    let (mut c_send, c_recv) = cli_conn.open_bi().await.unwrap();
    c_send.write_all(b"H").await.unwrap();
    let (s_send, mut s_recv) = srv_conn.accept_bi().await.unwrap();
    let mut b1 = [0u8; 1];
    s_recv.read_exact(&mut b1).await.unwrap();

    let (viewer_app, viewer_bridge) = UnixStream::pair().unwrap();
    let (target_bridge, target_app) = UnixStream::pair().unwrap();

    let caller_task = tokio::spawn(bridge_stream(
        BridgeRole::Caller,
        viewer_bridge,
        c_send,
        c_recv,
        Vec::new(),
        Vec::new(),
        None,
    ));
    let target_task = tokio::spawn(bridge_stream(
        BridgeRole::Target,
        target_bridge,
        s_send,
        s_recv,
        Vec::new(),
        Vec::new(),
        None,
    ));

    // Barrier byte so both bridges are live.
    write_all_tokio_unix(&viewer_app, b"!").await;
    assert_eq!(read_exact_tokio_unix(&target_app, 1).await, b"!");

    // Abruptly kill the QUIC connection.
    srv_conn.close(quinn::VarInt::from_u32(99), b"link_lost");

    let caller_out = tokio::time::timeout(TEST_TIMEOUT, caller_task)
        .await
        .expect("caller exit on conn lost")
        .unwrap();
    assert_eq!(caller_out.reason, BridgeExitReason::ConnectionLost);

    let target_out = tokio::time::timeout(TEST_TIMEOUT, target_task)
        .await
        .expect("target exit on conn lost")
        .unwrap();
    assert_eq!(target_out.reason, BridgeExitReason::ConnectionLost);

    // Local sockets were closed abortively (peer reads EOF immediately).
    assert_eq!(read_to_eof_tokio_unix(&viewer_app).await, Vec::<u8>::new());
    assert_eq!(read_to_eof_tokio_unix(&target_app).await, Vec::<u8>::new());

    cli_ep.close(quinn::VarInt::from_u32(0), b"done");
    srv_ep.close(quinn::VarInt::from_u32(0), b"done");
}

#[tokio::test]
async fn close_matrix_row6_explicit_reset_on_error_and_drop_never_sends_fin() {
    let (_d1, hub_id) = make_identity("hub");
    let (_d2, ws_id) = make_identity("workstation");
    let (cli_ep, srv_ep, cli_conn, srv_conn) = setup_raw_quic_pair(&ws_id, &hub_id).await;

    // Part A: Dropping `ExplicitSendStream` while open MUST send RESET(ERR_BRIDGE_ERROR),
    // NEVER quinn's implicit FIN!
    let (c_send, _c_recv) = cli_conn.open_bi().await.unwrap();
    let mut guarded = ExplicitSendStream::new(c_send);
    guarded.write(b"partial").await.unwrap();
    let (_s_send, mut s_recv) = srv_conn.accept_bi().await.unwrap();
    let mut got = [0u8; 7];
    s_recv.read_exact(&mut got).await.unwrap();
    assert_eq!(&got, b"partial");

    // Drop without finish(): must trigger explicit RESET(ERR_BRIDGE_ERROR).
    drop(guarded);

    let mut tail = [0u8; 16];
    let err = tokio::time::timeout(TEST_TIMEOUT, s_recv.read(&mut tail))
        .await
        .expect("read after drop timeout")
        .expect_err("peer MUST observe Reset, never clean FIN!");
    assert_eq!(
        err,
        quinn::ReadError::Reset(quinn::VarInt::from_u32(ERR_BRIDGE_ERROR))
    );

    // Part B: Bridge cancelled mid-stream MUST send explicit RESET(ERR_SHUTDOWN), never FIN!
    let (mut c2_send, c2_recv) = cli_conn.open_bi().await.unwrap();
    c2_send.write_all(b"Z").await.unwrap();
    let (_s2_send, mut s2_recv) = srv_conn.accept_bi().await.unwrap();
    let mut z = [0u8; 1];
    s2_recv.read_exact(&mut z).await.unwrap();
    assert_eq!(&z, b"Z");

    let (_viewer_app, viewer_bridge) = UnixStream::pair().unwrap();
    let (cancel_tx, cancel_rx) = watch::channel(false);
    let bridge = tokio::spawn(bridge_stream(
        BridgeRole::Caller,
        viewer_bridge,
        c2_send,
        c2_recv,
        Vec::new(),
        Vec::new(),
        Some(cancel_rx),
    ));

    cancel_tx.send(true).unwrap();
    let out = tokio::time::timeout(TEST_TIMEOUT, bridge)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(out.reason, BridgeExitReason::Cancelled);

    let err2 = tokio::time::timeout(TEST_TIMEOUT, s2_recv.read(&mut tail))
        .await
        .expect("read after cancel timeout")
        .expect_err("peer MUST observe Reset(ERR_SHUTDOWN), never clean FIN!");
    assert_eq!(
        err2,
        quinn::ReadError::Reset(quinn::VarInt::from_u32(ERR_SHUTDOWN))
    );

    cli_ep.close(quinn::VarInt::from_u32(0), b"done");
    srv_ep.close(quinn::VarInt::from_u32(0), b"done");
}

// ---------------------------------------------------------------------------
// 5. Bounded Connect Timeout -> Fallback + Event-Cleared UDP Failure Cache (`B3`, `J8`)
// ---------------------------------------------------------------------------

#[tokio::test]
async fn bounded_connect_timeout_returns_fallback_and_probe_clears_cache() {
    let (_d1, hub_id) = make_identity("hub");
    let (_d2, ws_id) = make_identity("workstation");

    // Bind a silent UDP socket that never replies (simulates firewall/Wi-Fi UDP blackhole).
    let blackhole = UdpSocket::bind("127.0.0.1:0").expect("bind blackhole udp");
    let blackhole_addr = blackhole.local_addr().unwrap().to_string();

    let mut leaf_cfg = DpConfig::leaf();
    leaf_cfg.connect_timeout = Duration::from_millis(120);
    let leaf_ep = DpEndpoint::bind(&ws_id, trust_of(&[&hub_id]), leaf_cfg).expect("bind leaf");

    let (viewer_app, viewer_bridge) = UnixStream::pair().unwrap();
    let t0 = std::time::Instant::now();
    let outcome = leaf_ep
        .dial_and_bridge(
            DpDialParams::new("hub", "termd/agents").with_peer_addr(&blackhole_addr),
            viewer_bridge,
        )
        .await;
    let elapsed = t0.elapsed();

    assert!(
        matches!(outcome, DpDialOutcome::FallbackZenoh { .. }),
        "expected FallbackZenoh on UDP blackhole, got {outcome:?}"
    );
    assert!(
        elapsed < Duration::from_secs(2),
        "connect timeout was not bounded: {elapsed:?}"
    );

    // Viewer socket was left completely untouched (0 bytes written before drop).
    assert_eq!(read_to_eof_tokio_unix(&viewer_app).await, Vec::<u8>::new());

    let st = leaf_ep.stats();
    assert_eq!(st.fallback_zenoh_total, 1);
    let cached_reason = st
        .udp_failed_peers
        .get("hub")
        .expect("hub must be cached in udp_failed_peers")
        .clone();

    // Drain any UDP packets sent by the first handshake attempt, then verify a
    // second dial returns the exact cached failure reason with ZERO new UDP packets
    // sent to `blackhole` (deterministic, zero wall-clock timing assertion, `M7`).
    blackhole.set_nonblocking(true).unwrap();
    let mut drain_buf = [0u8; 2048];
    while blackhole.recv(&mut drain_buf).is_ok() {}

    let (_v2, v2_bridge) = UnixStream::pair().unwrap();
    let outcome2 = leaf_ep
        .dial_and_bridge(
            DpDialParams::new("hub", "termd/agents").with_peer_addr(&blackhole_addr),
            v2_bridge,
        )
        .await;
    assert_eq!(
        outcome2,
        DpDialOutcome::FallbackZenoh {
            reason: cached_reason
        },
        "cached udp_failed dial must return the cached reason directly"
    );
    assert_eq!(
        blackhole.recv(&mut drain_buf).unwrap_err().kind(),
        std::io::ErrorKind::WouldBlock,
        "cached udp_failed dial must NOT send any UDP packets"
    );
    assert_eq!(leaf_ep.stats().fallback_zenoh_total, 2);

    // Event-driven clearing: `on_peer_link_up` clears the failure cache.
    leaf_ep.on_peer_link_up("hub");
    assert!(leaf_ep.is_udp_failed("hub").is_none());
    assert!(leaf_ep.stats().udp_failed_peers.is_empty());

    // Fail again, then verify `on_probe_event` clears it too.
    let (_v3, v3_bridge) = UnixStream::pair().unwrap();
    let outcome3 = leaf_ep
        .dial_and_bridge(
            DpDialParams::new("hub", "termd/agents").with_peer_addr(&blackhole_addr),
            v3_bridge,
        )
        .await;
    assert!(matches!(outcome3, DpDialOutcome::FallbackZenoh { .. }));
    assert!(leaf_ep.is_udp_failed("hub").is_some());

    leaf_ep.on_probe_event(PROBE_REASON_NETWORK);
    assert!(leaf_ep.is_udp_failed("hub").is_none());

    drop(blackhole);
    leaf_ep.shutdown().await;
}

// ---------------------------------------------------------------------------
// 6. Single Retry on ConnectionLost (`I6`) & Event-Driven Idle Close (`J9`)
// ---------------------------------------------------------------------------

#[tokio::test]
async fn single_retry_on_connection_lost_and_multi_stream_idle_close() {
    let (_d1, hub_id) = make_identity("hub");
    let (_d2, ws_id) = make_identity("workstation");

    let hub_ep = DpEndpoint::bind(
        &hub_id,
        trust_of(&[&ws_id]),
        DpConfig::hub("127.0.0.1:0".parse().unwrap()),
    )
    .expect("bind hub");
    let hub_addr = hub_ep.local_addr().unwrap().to_string();
    let leaf_ep =
        DpEndpoint::bind(&ws_id, trust_of(&[&hub_id]), DpConfig::leaf()).expect("bind leaf");

    let resolved_count = Arc::new(AtomicUsize::new(0));
    let rc_cl = Arc::clone(&resolved_count);
    hub_ep.set_resolver(Some(target_resolver_fn(move |_caller, _svc| {
        let n = rc_cl.fetch_add(1, Ordering::SeqCst);
        async move {
            let (a, b) = UnixStream::pair().unwrap();
            tokio::spawn(async move {
                let msg = format!("stream-{n}");
                write_all_tokio_unix(&b, msg.as_bytes()).await;
                let _ = read_to_eof_tokio_unix(&b).await;
            });
            Ok(ResolvedTarget {
                stream: a,
                on_close: None,
            })
        }
    })));

    // Open 2 concurrent streams on 1 connection; closing stream 1 keeps connection
    // open until stream 2 finishes, then event-driven idle close shuts it down.
    let s1 = leaf_ep
        .open_bi_stream("hub", "termd/a", Some(&hub_addr), None)
        .await
        .expect("open s1");
    let s2 = leaf_ep
        .open_bi_stream("hub", "termd/b", Some(&hub_addr), None)
        .await
        .expect("open s2");
    assert_eq!(leaf_ep.stats().active_connections, 1);
    assert_eq!(leaf_ep.stats().active_streams_out, 2);

    // Finish s1 cleanly.
    let mut s1_send = s1.send;
    let mut s1_recv = s1.recv;
    s1_send.finish().unwrap();
    let d1 = s1_recv.read_to_end(32).await.unwrap();
    assert_eq!(d1, b"stream-0");
    let _ = s1_send.stopped().await;
    drop(s1.guard);

    // Connection MUST still be open while s2 is active!
    assert_eq!(leaf_ep.stats().active_connections, 1);
    assert_eq!(leaf_ep.stats().active_streams_out, 1);

    // Finish s2 cleanly -> connection closes immediately as an event.
    let mut s2_send = s2.send;
    let mut s2_recv = s2.recv;
    s2_send.finish().unwrap();
    let d2 = s2_recv.read_to_end(32).await.unwrap();
    assert_eq!(d2, b"stream-1");
    let _ = s2_send.stopped().await;
    drop(s2.guard);

    tokio::time::timeout(TEST_TIMEOUT, leaf_ep.wait_all_connections_closed())
        .await
        .expect("leaf idle close after s2");
    tokio::time::timeout(TEST_TIMEOUT, hub_ep.wait_all_connections_closed())
        .await
        .expect("hub idle close after s2");

    // Simulate `ConnectionLost` retry (`I6`): establish connection via `dial_peer`,
    // abruptly wake-reset on hub so leaf's cached connection is dead, then verify
    // `leaf.open_bi_stream` transparently retries once and succeeds on a fresh connection!
    leaf_ep
        .dial_peer("hub", &hub_addr)
        .await
        .expect("dial_peer");
    // Wait until hub has accepted the connection (barrier via stats check after handshake).
    let s3 = leaf_ep
        .open_bi_stream("hub", "termd/c", Some(&hub_addr), None)
        .await
        .expect("s3 open");
    // Force hub to close the underlying connection while leaf still holds it.
    hub_ep.on_probe_event(crate::contract::PROBE_REASON_WAKE);
    // Drop s3 without blocking on dead conn, then open s4: leaf retries once on ConnectionLost.
    let mut s3_send = s3.send;
    let mut s3_recv = s3.recv;
    let _ = s3_send.reset(quinn::VarInt::from_u32(ERR_CLIENT_CLOSED));
    let _ = s3_recv.stop(quinn::VarInt::from_u32(ERR_CLIENT_CLOSED));
    drop(s3.guard);

    let s4 = tokio::time::timeout(
        TEST_TIMEOUT,
        leaf_ep.open_bi_stream("hub", "termd/d", Some(&hub_addr), None),
    )
    .await
    .expect("s4 retry timeout")
    .expect("s4 must succeed after single ConnectionLost retry");
    let mut s4_send = s4.send;
    let mut s4_recv = s4.recv;
    s4_send.finish().unwrap();
    let d4 = s4_recv.read_to_end(32).await.unwrap();
    assert!(d4.starts_with(b"stream-"));
    let _ = s4_send.stopped().await;
    drop(s4.guard);

    tokio::time::timeout(TEST_TIMEOUT, leaf_ep.wait_all_connections_closed())
        .await
        .expect("leaf final idle close");

    leaf_ep.shutdown().await;
    hub_ep.shutdown().await;
}

// ---------------------------------------------------------------------------
// 7. Cross-Platform `SCM_RIGHTS` FD-Passing IPC (`B1`, `I3`)
// ---------------------------------------------------------------------------

#[tokio::test]
async fn ipc_raw_scm_rights_roundtrip_blocking_and_async() {
    let dir = TempDir::new().unwrap();
    std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(0o700)).unwrap();
    let sock_path = dir.path().join("raw.sock");

    let std_listener = std::os::unix::net::UnixListener::bind(&sock_path).unwrap();
    std_listener.set_nonblocking(true).unwrap();
    let listener = tokio::net::UnixListener::from_std(std_listener).unwrap();

    let path_client = sock_path.clone();
    let client_thread = std::thread::spawn(move || {
        let ipc_sock = StdUnixStream::connect(&path_client).unwrap();
        verify_peer_uid(ipc_sock.as_raw_fd()).unwrap();

        // Send a UnixStream FD blocking -> async.
        let (mut local_a, local_b) = StdUnixStream::pair().unwrap();
        send_fd_frame_blocking(&ipc_sock, b"hello-from-blocking", Some(local_b.as_raw_fd()))
            .unwrap();
        // Drop our copy of `local_b` immediately to prove the receiver got a live dup!
        drop(local_b);

        // Read reply written over the transferred FD by the async side.
        let mut buf = [0u8; 16];
        local_a.read_exact(&mut buf).unwrap();
        assert_eq!(&buf, b"over-passed-fd!!");

        // Receive an FD sent async -> blocking.
        let (resp_bytes, maybe_fd) = recv_fd_frame_blocking(&ipc_sock).unwrap();
        assert_eq!(resp_bytes, b"reply-from-async");
        let passed_back = StdUnixStream::from(maybe_fd.expect("expected FD from async"));
        let mut passed_back = passed_back;
        passed_back.write_all(b"back-via-fd").unwrap();
    });

    let (srv_sock, _) = listener.accept().await.unwrap();
    verify_peer_uid(srv_sock.as_raw_fd()).unwrap();

    let (req_bytes, maybe_fd) = recv_fd_frame_async(&srv_sock).await.unwrap();
    assert_eq!(req_bytes, b"hello-from-blocking");
    let fd = maybe_fd.expect("expected FD from blocking");
    let passed_std = StdUnixStream::from(fd);
    passed_std.set_nonblocking(true).unwrap();
    let passed_async = UnixStream::from_std(passed_std).unwrap();
    write_all_tokio_unix(&passed_async, b"over-passed-fd!!").await;

    let (ret_a, ret_b) = StdUnixStream::pair().unwrap();
    send_fd_frame_async(&srv_sock, b"reply-from-async", Some(ret_b.as_raw_fd()))
        .await
        .unwrap();
    drop(ret_b);

    ret_a.set_nonblocking(true).unwrap();
    let ret_async = UnixStream::from_std(ret_a).unwrap();
    let got = read_exact_tokio_unix(&ret_async, 11).await;
    assert_eq!(got, b"back-via-fd");

    client_thread.join().unwrap();
}

#[tokio::test]
async fn ipc_dp_sock_end_to_end_dial_target_resolver_audit_and_refused_gate() {
    let (hub_dir, hub_id) = make_identity("hub");
    let (leaf_dir, ws_id) = make_identity("workstation");

    let hub_ep = DpEndpoint::bind(
        &hub_id,
        trust_of(&[&ws_id]),
        DpConfig::hub("127.0.0.1:0".parse().unwrap()),
    )
    .expect("bind hub");
    let hub_udp_addr = hub_ep.local_addr().unwrap().to_string();

    let leaf_ep =
        DpEndpoint::bind(&ws_id, trust_of(&[&hub_id]), DpConfig::leaf()).expect("bind leaf");

    let hub_sock = dp_socket_path(hub_dir.path());
    let leaf_sock = dp_socket_path(leaf_dir.path());

    let hub_ipc = DpIpcServer::bind(&hub_sock, hub_ep.clone()).expect("bind hub dp.sock");
    let leaf_ipc = DpIpcServer::bind(&leaf_sock, leaf_ep.clone()).expect("bind leaf dp.sock");

    // Verify mode 0600 on bound dp.sock files.
    let mode = std::fs::symlink_metadata(&hub_sock)
        .unwrap()
        .permissions()
        .mode()
        & 0o777;
    assert_eq!(mode, 0o600);

    // Hub `agent bus run` target resolver running synchronously in a Tokio-free thread,
    // enforcing a `--remote-ops` / service gate (`I3`) and recording close audit hooks.
    let (closed_tx, closed_rx) = oneshot::channel::<String>();
    let closed_tx_slot = Arc::new(Mutex::new(Some(closed_tx)));

    struct GatedResolver {
        closed_tx: Arc<Mutex<Option<oneshot::Sender<String>>>>,
    }
    impl ServiceResolver for GatedResolver {
        fn connect(&self, caller: &str, service: &str) -> Result<ResolvedService, StreamDialError> {
            assert_eq!(caller, "workstation");
            if service == "termd/forbidden" {
                return Err(StreamDialError::new(
                    StreamErrorCode::Refused,
                    "stream op disabled by --remote-ops",
                ));
            }
            if service != "termd/agents" {
                return Err(StreamDialError::new(
                    StreamErrorCode::NotFound,
                    format!("unknown service {service}"),
                ));
            }
            let (svc_bridge, mut svc_app) = StdUnixStream::pair().unwrap();
            std::thread::spawn(move || {
                let mut buf = [0u8; 9];
                svc_app.read_exact(&mut buf).unwrap();
                assert_eq!(&buf, b"pipe+body");
                svc_app.write_all(b"hello-via-dp-ipc").unwrap();
            });
            let tx_slot = Arc::clone(&self.closed_tx);
            Ok(ResolvedService {
                stream: svc_bridge,
                on_close: Some(Box::new(move |reason, _dur| {
                    if let Some(tx) = tx_slot.lock().unwrap().take() {
                        let _ = tx.send(reason.to_string());
                    }
                })),
            })
        }
    }

    let stop_resolver = Arc::new(AtomicBool::new(false));
    let stop_cl = Arc::clone(&stop_resolver);
    let hub_sock_for_thread = hub_sock.clone();
    let resolver = Arc::new(GatedResolver {
        closed_tx: closed_tx_slot,
    });
    let (reg_ready_tx, reg_ready_rx) = oneshot::channel::<()>();
    let resolver_thread = std::thread::spawn(move || {
        let sock = DpIpcClient::connect_target_resolver(&hub_sock_for_thread).unwrap();
        // `connect_target_resolver` returned `Ack`, so hub's TargetResolver is already installed!
        let _ = reg_ready_tx.send(());
        let _ = DpIpcClient::run_target_resolver_loop(sock, resolver, stop_cl);
    });
    tokio::time::timeout(TEST_TIMEOUT, reg_ready_rx)
        .await
        .expect("resolver registration timeout")
        .unwrap();

    let leaf_sock_cl = leaf_sock.clone();
    let hub_udp_cl = hub_udp_addr.clone();
    let dial_handle = tokio::task::spawn_blocking(move || {
        // 1. Test `--remote-ops` / service refusal over QUIC (`I3`): must return
        //    `ok: false, code: "refused", fallback_zenoh: false` and leave viewer untouched.
        let (mut v_ref_app, v_ref_bridge) = StdUnixStream::pair().unwrap();
        let resp = DpIpcClient::dial(
            &leaf_sock_cl,
            &DpDialParams::new("hub", "termd/forbidden").with_peer_addr(&hub_udp_cl),
            v_ref_bridge.as_raw_fd(),
        )
        .unwrap();
        assert_eq!(
            resp,
            DpIpcResp::Dial {
                ok: false,
                code: STREAM_ERR_REFUSED.to_string(),
                message: "stream op disabled by --remote-ops".to_string(),
                fallback_zenoh: false,
            }
        );
        drop(v_ref_bridge);
        let mut leftover = Vec::new();
        v_ref_app.read_to_end(&mut leftover).unwrap();
        assert!(
            leftover.is_empty(),
            "viewer socket must be untouched on refusal"
        );

        // 2. Test allowed dial with `write_ok_reply = true` + pipelined initial bytes!
        let (mut viewer_app, viewer_bridge) = StdUnixStream::pair().unwrap();
        let resp = DpIpcClient::dial(
            &leaf_sock_cl,
            &DpDialParams::new("hub", "termd/agents")
                .with_peer_addr(&hub_udp_cl)
                .with_priority(PRIO_INTERACTIVE)
                .with_initial_bytes(b"pipe+".to_vec()),
            viewer_bridge.as_raw_fd(),
        )
        .unwrap();
        assert_eq!(
            resp,
            DpIpcResp::Dial {
                ok: true,
                code: String::new(),
                message: String::new(),
                fallback_zenoh: false,
            }
        );
        // Drop bus-run's copy of viewer_bridge; busd now owns its duplicate!
        drop(viewer_bridge);

        // Read `{"ok":true}\n` written by busd, then send remaining bytes and read reply.
        let mut ok_line = [0u8; 12];
        viewer_app.read_exact(&mut ok_line).unwrap();
        assert_eq!(&ok_line, b"{\"ok\":true}\n");

        viewer_app.write_all(b"body").unwrap();
        viewer_app.shutdown(Shutdown::Write).unwrap();

        let mut reply = Vec::new();
        viewer_app.read_to_end(&mut reply).unwrap();
        assert_eq!(reply, b"hello-via-dp-ipc");
        drop(viewer_app);

        // 4. Control ops (`Status`, `NotifyLinkUp`, `NotifyNudge`, `DialPeer`).
        let st = DpIpcClient::status(&leaf_sock_cl).unwrap();
        assert!(st.streams_opened_total >= 1);
        DpIpcClient::notify_link_up(&leaf_sock_cl, "hub").unwrap();
        DpIpcClient::notify_nudge(&leaf_sock_cl, "hub").unwrap();
        DpIpcClient::dial_peer(&leaf_sock_cl, "hub", &hub_udp_cl).unwrap();
    });

    tokio::time::timeout(TEST_TIMEOUT, dial_handle)
        .await
        .expect("ipc dial test timeout")
        .unwrap();

    // Verify `on_close` audit hook fired on hub `bus run` side via `DpIpcTargetReq::Closed`!
    let close_reason = tokio::time::timeout(TEST_TIMEOUT, closed_rx)
        .await
        .expect("on_close audit hook timeout")
        .expect("on_close channel");
    assert!(
        close_reason == "eof" || close_reason == "local_close",
        "unexpected audit close reason: {close_reason}"
    );

    stop_resolver.store(true, Ordering::SeqCst);
    leaf_ipc.shutdown().await;
    hub_ipc.shutdown().await;
    leaf_ep.shutdown().await;
    hub_ep.shutdown().await;
    let _ = resolver_thread.join();

    // Verify invalid service name returns `bad_request`.
    assert_eq!(
        normalize_dp_error_code(STREAM_ERR_BAD_REQUEST),
        StreamErrorCode::BadRequest
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn dp_ipc_nudge_handler_registration_and_roundtrip() {
    let (hub_dir, hub_id) = make_identity("hub");
    let (leaf_dir, leaf_id) = make_identity("leaf");

    let hub_ep = DpEndpoint::bind(
        &hub_id,
        trust_of(&[&leaf_id]),
        DpConfig::hub("127.0.0.1:0".parse().unwrap()),
    )
    .unwrap();
    let hub_udp = hub_ep.local_addr().unwrap();
    let leaf_ep = DpEndpoint::bind(&leaf_id, trust_of(&[&hub_id]), DpConfig::leaf()).unwrap();

    // Leaf serves echo target over QUIC.
    leaf_ep.set_resolver(Some(target_resolver_fn(|caller, svc| async move {
        assert_eq!(caller, "hub");
        assert_eq!(svc, "echo");
        let (a, b) = UnixStream::pair().unwrap();
        tokio::spawn(async move {
            let mut msg = read_to_eof_tokio_unix(&b).await;
            msg.extend_from_slice(b":ack");
            write_all_tokio_unix(&b, &msg).await;
            let _ = b.into_std().map(|s| s.shutdown(Shutdown::Write));
        });
        Ok(ResolvedTarget {
            stream: a,
            on_close: None,
        })
    })));

    let hub_sock = dp_socket_path(hub_dir.path());
    let leaf_sock = dp_socket_path(leaf_dir.path());
    let hub_ipc = DpIpcServer::bind(&hub_sock, hub_ep.clone()).unwrap();
    let leaf_ipc = DpIpcServer::bind(&leaf_sock, leaf_ep.clone()).unwrap();

    // Register blocking `RegisterNudgeHandler` on hub's `dp.sock` using a pipe wake fd.
    let mut wake_fds = [0 as libc::c_int; 2];
    assert_eq!(unsafe { libc::pipe(wake_fds.as_mut_ptr()) }, 0);
    let (wake_rd, wake_wr) = (wake_fds[0], wake_fds[1]);
    let stop_nudge = Arc::new(AtomicBool::new(false));
    let stop_nudge_cl = Arc::clone(&stop_nudge);
    let hub_sock_cl = hub_sock.clone();
    let leaf_sock_cl = leaf_sock.clone();
    let seen_port = Arc::new(AtomicUsize::new(0));
    let seen_port_cl = Arc::clone(&seen_port);
    let (reg_tx, reg_rx) = oneshot::channel::<()>();

    let nudge_thread = std::thread::spawn(move || {
        let sock = DpIpcClient::connect_nudge_handler(&hub_sock_cl).unwrap();
        let _ = reg_tx.send(());
        let handler: crate::dp::DpNudgeHandlerFn = Arc::new(move |leaf_host, dp_port| {
            assert_eq!(leaf_host, "leaf");
            seen_port_cl.store(dp_port as usize, Ordering::SeqCst);
            let addr = format!("127.0.0.1:{dp_port}");
            DpIpcClient::dial_peer(&leaf_sock_cl, "hub", &addr)
        });
        let _ =
            DpIpcClient::run_nudge_handler_loop_with_wake(sock, handler, stop_nudge_cl, wake_rd);
        unsafe {
            libc::close(wake_rd);
        }
    });

    tokio::time::timeout(TEST_TIMEOUT, reg_rx)
        .await
        .expect("nudge handler registration timeout")
        .unwrap();

    // Hub dials idle leaf (peer_addr = None): triggers IPC nudge -> leaf dials hub -> bi-stream opens!
    let hub_sock_dial = hub_sock.clone();
    let dial_res = tokio::task::spawn_blocking(move || {
        let (mut viewer_app, viewer_bridge) = StdUnixStream::pair().unwrap();
        let resp = DpIpcClient::dial(
            &hub_sock_dial,
            &DpDialParams::new("leaf", "echo"),
            viewer_bridge.as_raw_fd(),
        )
        .unwrap();
        assert_eq!(
            resp,
            DpIpcResp::Dial {
                ok: true,
                code: String::new(),
                message: String::new(),
                fallback_zenoh: false,
            }
        );
        drop(viewer_bridge);

        let mut ok_line = [0u8; 12];
        viewer_app.read_exact(&mut ok_line).unwrap();
        assert_eq!(&ok_line, b"{\"ok\":true}\n");
        viewer_app.write_all(b"ping").unwrap();
        viewer_app.shutdown(Shutdown::Write).unwrap();
        let mut out = Vec::new();
        viewer_app.read_to_end(&mut out).unwrap();
        assert_eq!(out, b"ping:ack");
    });

    tokio::time::timeout(TEST_TIMEOUT, dial_res)
        .await
        .expect("hub->leaf IPC nudge dial timeout")
        .unwrap();
    assert_eq!(seen_port.load(Ordering::SeqCst), hub_udp.port() as usize);

    // Verify stop_wake_rd cleanly exits nudge handler thread even while `hub_ipc` is still live.
    stop_nudge.store(true, Ordering::SeqCst);
    let b = [1u8];
    unsafe {
        let _ = libc::write(wake_wr, b.as_ptr().cast(), 1);
        libc::close(wake_wr);
    }
    tokio::time::timeout(
        TEST_TIMEOUT,
        tokio::task::spawn_blocking(move || nudge_thread.join().unwrap()),
    )
    .await
    .expect("nudge handler thread failed to exit on stop_wake_rd")
    .unwrap();

    leaf_ipc.shutdown().await;
    hub_ipc.shutdown().await;
    leaf_ep.shutdown().await;
    hub_ep.shutdown().await;
}

// ---------------------------------------------------------------------------
// 7. Phase 2a + 3a/3b: `data_frame.rs` Wire Layout, `I10` Outbox, `I8` TokenBucket,
//    `M5` TelemetryTracker, `<bus_dir>/data.sock`, Ephemeral `adhoc/*`, `allow_hosts`,
//    and Split `(ctrl_fd, data_fd)` `SCM_RIGHTS` Over Real Loopback QUIC
// ---------------------------------------------------------------------------

#[test]
fn data_frame_wire_layout_exact_match_i10_outbox_i8_bucket_and_m5_telemetry() {
    use std::io::Cursor;
    use std::time::Instant;

    use crate::dp::channel::{TelemetryTracker, TokenBucket};
    use crate::dp::data_frame::{
        DataFrame, DataFrameError, DataFrameOutbox, MAX_DATA_FRAME_PAYLOAD, OP_DATAGRAM,
        OP_PATH_TELEMETRY, OP_STREAM_APPEND, OP_STREAM_NEW, OP_STREAM_RESET,
        PATH_TELEMETRY_WIRE_LEN, PathTelemetry, TELEMETRY_FLAG_CONGESTED,
        TELEMETRY_FLAG_MTU_CHANGED, TELEMETRY_FLAG_STALLED_50MS, read_data_frame, write_data_frame,
    };

    // 1. Exact 24-byte LE PathTelemetry wire layout (matching local-sock/src/data_frame.rs).
    let telemetry = PathTelemetry {
        srtt_us: 9_400,
        cwnd_bytes: 65_536,
        lost_packets: 3,
        max_datagram_payload: 1_414,
        tx_queue_age_ms: 55,
        flags: TELEMETRY_FLAG_STALLED_50MS | TELEMETRY_FLAG_MTU_CHANGED,
        pacing_rate_kbps: 24_000,
    };
    let raw = telemetry.to_bytes();
    assert_eq!(raw.len(), PATH_TELEMETRY_WIRE_LEN);
    assert_eq!(raw.len(), 24);
    assert_eq!(&raw[0..4], &9_400u32.to_le_bytes());
    assert_eq!(&raw[4..8], &65_536u32.to_le_bytes());
    assert_eq!(&raw[8..12], &3u32.to_le_bytes());
    assert_eq!(&raw[12..14], &1_414u16.to_le_bytes());
    assert_eq!(&raw[14..16], &55u16.to_le_bytes());
    assert_eq!(
        &raw[16..20],
        &(TELEMETRY_FLAG_STALLED_50MS | TELEMETRY_FLAG_MTU_CHANGED).to_le_bytes()
    );
    assert_eq!(&raw[20..24], &24_000u32.to_le_bytes());
    assert_eq!(PathTelemetry::from_bytes(&raw).unwrap(), telemetry);
    assert!(telemetry.is_stalled_50ms());
    assert!(!telemetry.is_congested());

    // 2. All 5 opcodes 0x01..=0x05 wire header + payload roundtrip.
    assert_eq!(OP_DATAGRAM, 0x01);
    assert_eq!(OP_STREAM_NEW, 0x02);
    assert_eq!(OP_STREAM_APPEND, 0x03);
    assert_eq!(OP_STREAM_RESET, 0x04);
    assert_eq!(OP_PATH_TELEMETRY, 0x05);

    let frames = vec![
        DataFrame::Datagram(vec![1, 2, 3, 4]),
        DataFrame::StreamNew(vec![0xAA; 32]),
        DataFrame::StreamAppend(vec![0xBB; 17]),
        DataFrame::StreamReset {
            direction: ResetDirection::Inbound,
            error_code: 0x0001,
        },
        DataFrame::StreamReset {
            direction: ResetDirection::Outbound,
            error_code: 0x0002,
        },
        DataFrame::StreamReset {
            direction: ResetDirection::Both,
            error_code: 0x0003,
        },
        DataFrame::PathTelemetry(telemetry),
    ];
    let mut wire = Vec::new();
    for f in &frames {
        write_data_frame(&mut wire, f).unwrap();
    }
    let mut cursor = Cursor::new(wire);
    let mut decoded = Vec::new();
    for _ in 0..frames.len() {
        decoded.push(read_data_frame(&mut cursor).unwrap());
    }
    assert_eq!(decoded, frames);
    // 4-byte legacy STREAM_RESET is rejected (`M4`: strict 8-byte wire format).
    assert_eq!(
        DataFrame::decode_payload(OP_STREAM_RESET, &42u32.to_le_bytes()),
        Err(DataFrameError::BadResetLen(4))
    );
    // Unknown STREAM_RESET direction selector (> 2) is rejected (`I13`).
    let mut bad_dir = [0u8; 8];
    bad_dir[0..4].copy_from_slice(&14u32.to_le_bytes());
    bad_dir[4..8].copy_from_slice(&1u32.to_le_bytes());
    assert_eq!(
        DataFrame::decode_payload(OP_STREAM_RESET, &bad_dir),
        Err(DataFrameError::InvalidResetDirection(14))
    );
    assert_eq!(
        DataFrame::decode_payload(0x99, &[]),
        Err(DataFrameError::UnknownOp(0x99))
    );
    assert_eq!(
        DataFrame::decode_payload(OP_PATH_TELEMETRY, &[0u8; 23]),
        Err(DataFrameError::BadTelemetryLen(23))
    );
    let mut bad_hdr = [0u8; 5];
    bad_hdr[0] = OP_STREAM_NEW;
    bad_hdr[1..5].copy_from_slice(&((MAX_DATA_FRAME_PAYLOAD as u32) + 1).to_le_bytes());
    assert_eq!(
        read_data_frame(&mut Cursor::new(bad_hdr))
            .unwrap_err()
            .kind(),
        std::io::ErrorKind::InvalidData
    );

    // 3. `I10` 1+1 partial-write outbox preserves in-progress frame, evicts unstarted,
    //    orders STREAM_RESET strictly after active, and keeps telemetry separate.
    struct BudgetWriter {
        budget: usize,
        out: Vec<u8>,
    }
    impl Write for BudgetWriter {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            if self.budget == 0 {
                return Err(std::io::Error::from(std::io::ErrorKind::WouldBlock));
            }
            let n = buf.len().min(self.budget);
            self.budget -= n;
            self.out.extend_from_slice(&buf[..n]);
            Ok(n)
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    let mut outbox = DataFrameOutbox::new();
    let f1 = DataFrame::StreamNew(vec![0x11; 20]);
    let f2 = DataFrame::StreamAppend(vec![0x22; 12]);
    let f3 = DataFrame::StreamAppend(vec![0x33; 12]);
    let rst = DataFrame::StreamReset {
        direction: ResetDirection::Both,
        error_code: 7,
    };
    let pt = DataFrame::PathTelemetry(telemetry);
    let f4 = DataFrame::StreamNew(vec![0x44; 16]);

    outbox.push(&f1).unwrap();
    let mut sink = BudgetWriter {
        budget: 7,
        out: Vec::new(),
    };
    assert!(!outbox.flush(&mut sink).unwrap());
    assert_eq!(sink.out.len(), 7);

    outbox.push(&f2).unwrap();
    outbox.push(&f3).unwrap();
    assert_eq!(outbox.evicted_count(), 1);
    outbox.push(&rst).unwrap();
    assert_eq!(outbox.evicted_count(), 2);
    outbox.push(&pt).unwrap();
    outbox.push(&f4).unwrap();

    sink.budget = usize::MAX;
    assert!(outbox.flush(&mut sink).unwrap());
    assert!(!outbox.has_pending());

    let mut cur = Cursor::new(sink.out);
    assert_eq!(read_data_frame(&mut cur).unwrap(), f1);
    assert_eq!(read_data_frame(&mut cur).unwrap(), rst);
    assert_eq!(read_data_frame(&mut cur).unwrap(), pt);
    assert_eq!(read_data_frame(&mut cur).unwrap(), f4);

    // 4. `I8` TokenBucket deterministic rate enforcement (injectable Instant, zero sleeps).
    let t0 = Instant::now();
    let mut bucket = TokenBucket::new(8_000); // 1000 B/s
    assert!(bucket.try_consume_at(200, t0));
    assert!(!bucket.try_consume_at(200, t0));
    assert_eq!(bucket.dropped_count(), 1);
    assert!(!bucket.try_consume_at(200, t0 + Duration::from_millis(100)));
    assert!(bucket.try_consume_at(200, t0 + Duration::from_millis(200)));

    // 5. `M5` TelemetryTracker zero-timer event triggers + P2-2 factored metrics.
    use crate::dp::data_frame::{FactoredPathMetrics, TELEMETRY_LEGACY_FLAGS_MASK};
    let mut tracker = TelemetryTracker::new();
    let first = tracker
        .maybe_build(10_000, 65_536, 100, 0, 0, 1_190, 5, false, false, t0)
        .expect("first event emits");
    // Legacy bits 0..=2 are clear; bit 3 (HAS_FACTORED) is set with zeroed initial factored metrics.
    assert_eq!(first.flags & TELEMETRY_LEGACY_FLAGS_MASK, 0);
    assert_eq!(
        first.factored_metrics(),
        Some(FactoredPathMetrics::default())
    );
    assert_eq!(first.pacing_rate_kbps, 52_428);
    // Same metrics 10ms later -> no duplicate spam.
    assert!(
        tracker
            .maybe_build(
                10_000,
                65_536,
                110,
                0,
                0,
                1_190,
                5,
                false,
                false,
                t0 + Duration::from_millis(10)
            )
            .is_none()
    );
    // MTU change -> immediate emit with MTU_CHANGED.
    let mtu_ev = tracker
        .maybe_build(
            10_000,
            65_536,
            120,
            0,
            0,
            1_414,
            5,
            false,
            false,
            t0 + Duration::from_millis(12),
        )
        .expect("mtu change emits");
    assert_ne!(mtu_ev.flags & TELEMETRY_FLAG_MTU_CHANGED, 0);
    // Stall >= 50ms -> immediate emit with STALLED_50MS + congestion.
    let stall_ev = tracker
        .maybe_build(
            10_000,
            32_768,
            140,
            1,
            1,
            1_414,
            62,
            false,
            false,
            t0 + Duration::from_millis(15),
        )
        .expect("stall emits");
    assert_ne!(stall_ev.flags & TELEMETRY_FLAG_STALLED_50MS, 0);
    assert_ne!(stall_ev.flags & TELEMETRY_FLAG_CONGESTED, 0);
    assert_eq!(
        stall_ev.factored_metrics(),
        Some(FactoredPathMetrics {
            queue_delay_ms: 0,
            loss_permille: 50, // 1 / 20 = 50 permille
            cc_events_delta: 1,
        })
    );
}

fn read_json_line_bytewise(stream: &mut StdUnixStream) -> serde_json::Value {
    let mut line = Vec::new();
    let mut b = [0u8; 1];
    loop {
        match stream.read(&mut b) {
            Ok(0) => panic!(
                "EOF before newline; partial={:?}",
                String::from_utf8_lossy(&line)
            ),
            Ok(_) => {
                if b[0] == b'\n' {
                    break;
                }
                line.push(b[0]);
            }
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(e) => panic!("reading reply line: {e}"),
        }
    }
    serde_json::from_slice(&line)
        .unwrap_or_else(|e| panic!("bad JSON {:?}: {e}", String::from_utf8_lossy(&line)))
}

struct RecordingAudit {
    events: Mutex<Vec<String>>,
    notify: Notify,
}

impl RecordingAudit {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            events: Mutex::new(Vec::new()),
            notify: Notify::new(),
        })
    }

    async fn wait_count(&self, want: usize) -> Vec<String> {
        loop {
            let notified = self.notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            {
                let g = self.events.lock().unwrap();
                if g.len() >= want {
                    return g.clone();
                }
            }
            notified.await;
        }
    }
}

impl crate::dp::channel::ChannelAuditSink for RecordingAudit {
    fn on_channel_open(
        &self,
        verified_caller: &str,
        capability: &str,
        mode: crate::dp::preamble::DataChannelMode,
    ) {
        self.events.lock().unwrap().push(format!(
            "open:{verified_caller}:{capability}:{}",
            mode.as_str()
        ));
        self.notify.notify_waiters();
    }

    fn on_channel_close(
        &self,
        verified_caller: &str,
        capability: &str,
        mode: crate::dp::preamble::DataChannelMode,
        reason: &str,
        _duration: Duration,
    ) {
        self.events.lock().unwrap().push(format!(
            "close:{verified_caller}:{capability}:{}:{reason}",
            mode.as_str()
        ));
        self.notify.notify_waiters();
    }
}

#[tokio::test]
async fn data_sock_ephemeral_adhoc_reliable_stream_and_fd_close_unregisters() {
    use crate::dp::data_sock::{DataSockServer, data_socket_path};
    use crate::dp::ipc::recv_one_fd_blocking;

    let (hub_dir, hub_id) = make_identity("hub");
    let (leaf_dir, leaf_id) = make_identity("leaf");

    let hub_ep = DpEndpoint::bind(
        &hub_id,
        trust_of(&[&leaf_id]),
        DpConfig::hub("127.0.0.1:0".parse().unwrap()),
    )
    .unwrap();
    let audit = RecordingAudit::new();
    hub_ep.set_channel_audit_sink(Some(Arc::clone(&audit) as _));
    let hub_addr = hub_ep.local_addr().unwrap().to_string();

    let leaf_ep = DpEndpoint::bind(&leaf_id, trust_of(&[&hub_id]), DpConfig::leaf()).unwrap();
    leaf_ep.set_peer_addr("hub", &hub_addr);

    let hub_data_path = data_socket_path(hub_dir.path());
    let leaf_data_path = data_socket_path(leaf_dir.path());
    let hub_srv = DataSockServer::bind(&hub_data_path, hub_ep.clone()).unwrap();
    let leaf_srv = DataSockServer::bind(&leaf_data_path, leaf_ep.clone()).unwrap();

    // Verify 0600 permissions on data.sock.
    let mode = std::fs::symlink_metadata(&hub_data_path)
        .unwrap()
        .permissions()
        .mode()
        & 0o777;
    assert_eq!(mode, 0o600);

    // 1. Register ephemeral FD-bound `adhoc/tester/echo/v1` listener on hub's data.sock.
    let hub_path_listen = hub_data_path.clone();
    let listen_sock = tokio::task::spawn_blocking(move || {
        let mut s = StdUnixStream::connect(&hub_path_listen).unwrap();
        s.set_read_timeout(Some(TEST_TIMEOUT)).unwrap();
        s.write_all(
            br#"{"op":"listen","capability":"adhoc/tester/echo/v1","modes":["reliable_stream"],"ack_fds":true}"#,
        )
        .unwrap();
        s.write_all(b"\n").unwrap();
        let ack = read_json_line_bytewise(&mut s);
        assert_eq!(ack["ok"], true, "listen ack = {ack}");
        assert_eq!(ack["capability"], "adhoc/tester/echo/v1");
        s
    })
    .await
    .unwrap();

    // 2. Spawn listener accept handler (receives 1 SCM_RIGHTS FD + 1-line JSON notice).
    let (accepted_tx, accepted_rx) = oneshot::channel::<serde_json::Value>();
    let (live_tx, live_rx) = oneshot::channel::<()>();
    let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
    let listener_handle = tokio::task::spawn_blocking(move || {
        let mut notice_buf = [0u8; 4096];
        let (n, mut ch_fd) = recv_one_fd_blocking(&listen_sock, &mut notice_buf).unwrap();
        (&listen_sock).write_all(b"\n").unwrap(); // `ack_fds`
        let line = notice_buf[..n].split(|&b| b == b'\n').next().unwrap();
        let notice: serde_json::Value = serde_json::from_slice(line).unwrap();
        let _ = accepted_tx.send(notice);
        let _ = live_tx.send(());
        let _ = release_rx.recv_timeout(TEST_TIMEOUT);

        ch_fd.set_read_timeout(Some(TEST_TIMEOUT)).unwrap();
        let mut buf = [0u8; 4096];
        while let Ok(k) = ch_fd.read(&mut buf) {
            if k == 0 {
                break;
            }
            ch_fd.write_all(&buf[..k]).unwrap();
        }
        let _ = ch_fd.shutdown(Shutdown::Write);
        listen_sock
    });

    // 3. Open `adhoc/tester/echo/v1` from leaf's data.sock using Stage's exact in-place JSON shape!
    let leaf_path_open = leaf_data_path.clone();
    let open_handle = tokio::task::spawn_blocking(move || {
        let mut s = StdUnixStream::connect(&leaf_path_open).unwrap();
        s.set_read_timeout(Some(TEST_TIMEOUT)).unwrap();
        // Pipeline payload immediately after open line? Wait: send open line, read reply bytewise, then stream!
        s.write_all(
            br#"{"op":"open","host":"hub","capability":"adhoc/tester/echo/v1","mode":"reliable_stream","framing":"raw"}"#,
        )
        .unwrap();
        s.write_all(b"\n").unwrap();
        let rep = read_json_line_bytewise(&mut s);
        assert_eq!(rep["ok"], true, "open reply = {rep}");
        assert!(rep["channel_id"].as_u64().unwrap_or(0) > 0, "{rep}");
        assert!(
            rep["max_datagram_payload"].as_u64().unwrap_or(0) >= 1_000,
            "{rep}"
        );
        s.write_all(b"SECRET_ECHO_PAYLOAD_12345").unwrap();
        s.shutdown(Shutdown::Write).unwrap();
        let mut out = Vec::new();
        s.read_to_end(&mut out).unwrap();
        out
    });

    // Verify live active channel counts while the channel is genuinely open (zero sleeps!).
    tokio::time::timeout(TEST_TIMEOUT, live_rx)
        .await
        .expect("channel live barrier")
        .unwrap();
    assert_eq!(
        hub_ep.stats().active_channels_in,
        1,
        "hub active_channels_in must be 1 while channel is open"
    );
    assert_eq!(
        leaf_ep.stats().active_channels_out,
        1,
        "leaf active_channels_out must be 1 while channel is open"
    );
    let _ = release_tx.send(());

    let echoed = open_handle.await.unwrap();
    assert_eq!(echoed, b"SECRET_ECHO_PAYLOAD_12345");

    let notice = tokio::time::timeout(TEST_TIMEOUT, accepted_rx)
        .await
        .expect("accept notice timeout")
        .unwrap();
    assert_eq!(notice["caller"], "leaf");
    assert_eq!(notice["capability"], "adhoc/tester/echo/v1");
    assert_eq!(notice["mode"], "reliable_stream");

    let listen_sock = listener_handle.await.unwrap();
    assert_eq!(
        hub_ep.stats().active_listeners,
        1,
        "listener must be counted while listen_sock is held"
    );
    let audit_events = tokio::time::timeout(TEST_TIMEOUT, audit.wait_count(2))
        .await
        .expect("audit open+close timeout");
    assert_eq!(
        audit_events[0],
        "open:leaf:adhoc/tester/echo/v1:reliable_stream"
    );
    assert!(
        audit_events[1].starts_with("close:leaf:adhoc/tester/echo/v1:reliable_stream:"),
        "{audit_events:?}"
    );
    assert!(
        !audit_events
            .iter()
            .any(|e| e.contains("SECRET_ECHO_PAYLOAD")),
        "audit must never record payload bytes: {audit_events:?}"
    );

    // 4. Close the listener FD -> IMMEDIATELY unregisters capability (`not_found`, ZERO sleeps!).
    drop(listen_sock);
    let leaf_path_after = leaf_data_path.clone();
    let rep_after = tokio::task::spawn_blocking(move || {
        let mut s = StdUnixStream::connect(&leaf_path_after).unwrap();
        s.set_read_timeout(Some(TEST_TIMEOUT)).unwrap();
        s.write_all(
            br#"{"op":"open","host":"hub","capability":"adhoc/tester/echo/v1","mode":"reliable_stream","framing":"raw"}"#,
        )
        .unwrap();
        s.write_all(b"\n").unwrap();
        read_json_line_bytewise(&mut s)
    })
    .await
    .unwrap();
    assert_eq!(rep_after["ok"], false, "expected not_found: {rep_after}");
    assert_eq!(rep_after["code"], "not_found", "{rep_after}");

    // Event-driven idle close (`J9`): connection closes with zero linger timer.
    tokio::time::timeout(TEST_TIMEOUT, leaf_ep.wait_all_connections_closed())
        .await
        .expect("leaf connection idle close");
    assert_eq!(hub_ep.stats().active_listeners, 0);
    assert_eq!(hub_ep.stats().active_channels_in, 0);
    assert_eq!(leaf_ep.stats().active_channels_out, 0);

    leaf_srv.shutdown().await;
    hub_srv.shutdown().await;
    leaf_ep.shutdown().await;
    hub_ep.shutdown().await;
}

/// Panics unless `end` is still connected with nothing to read. Asks the kernel: a fresh tokio
/// socket says `WouldBlock` without looking.
fn assert_still_open(end: &StdUnixStream) {
    end.set_nonblocking(true).unwrap();
    match (&*end).read(&mut [0u8; 8]) {
        Err(e) => assert_eq!(e.kind(), std::io::ErrorKind::WouldBlock),
        Ok(n) => panic!("closed in transit: read {n} bytes"),
    }
}

async fn wait_closed(end: StdUnixStream) {
    end.set_nonblocking(true).unwrap();
    let end = UnixStream::from_std(end).unwrap();
    let got = tokio::time::timeout(TEST_TIMEOUT, read_to_eof_tokio_unix(&end)).await;
    assert_eq!(got.expect("busd still holds its copy"), b"");
}

/// busd's copies of a delivery outlive the listener's, one ack letting go of the oldest and the
/// listener closing letting go of the rest. A listener that never promised acks isn't waited for.
#[tokio::test]
async fn listener_deliveries_stay_open_here_until_acked() {
    use crate::dp::channel::{ListenerAcceptNotice, ListenerRegistry, ListenerSpec};
    use crate::dp::ipc::recv_one_fd_blocking;

    for ack_fds in [true, false] {
        let (busd, mut listener) = StdUnixStream::pair().unwrap();
        busd.set_nonblocking(true).unwrap();
        listener.set_read_timeout(Some(TEST_TIMEOUT)).unwrap();
        let (_stop_tx, stop_rx) = watch::channel(false);
        let registry = ListenerRegistry::new();
        let spec = ListenerSpec {
            capability: "adhoc/tester/ack/v1".into(),
            modes: vec![DataChannelMode::ReliableStream],
            paired_control: Some(false),
            max_channels: 4,
            allow_hosts: None,
            meta: None,
            ack_fds,
        };
        let busd = UnixStream::from_std(busd).unwrap();
        registry.register(spec, busd, stop_rx).await.unwrap();
        assert_eq!(read_json_line_bytewise(&mut listener)["ok"], true);
        let entry = registry.lookup_live("adhoc/tester/ack/v1").unwrap();

        let mut ends = Vec::new();
        for channel_id in [2, 4] {
            let (end, app) = StdUnixStream::pair().unwrap();
            let notice = ListenerAcceptNotice {
                caller: "leaf".into(),
                capability: "adhoc/tester/ack/v1".into(),
                channel_id,
                mode: DataChannelMode::ReliableStream,
                paired_control: false,
                framing: Default::default(),
                max_datagram_payload: 0,
                meta: None,
            };
            entry.deliver(&notice, vec![app]).await.unwrap();
            drop(recv_one_fd_blocking(&listener, &mut [0u8; 4096]).unwrap());
            ends.push(end);
        }
        let (second, first) = (ends.pop().unwrap(), ends.pop().unwrap());
        if ack_fds {
            assert_still_open(&first);
            listener.write_all(b"\n").unwrap();
            wait_closed(first).await;
            assert_still_open(&second);
            drop(listener);
            wait_closed(second).await;
        } else {
            wait_closed(first).await;
            wait_closed(second).await;
        }
    }
}

/// `agent bus run`'s half: its copy of a resolved socket outlives the send, until `Received`.
#[tokio::test]
async fn resolved_target_stays_open_in_bus_run_until_busd_has_it() {
    use std::sync::mpsc::{Sender, channel};

    // Dropped when the resolve worker's thread ends, after everything the worker owned.
    struct OnThreadExit(Sender<()>);
    impl Drop for OnThreadExit {
        fn drop(&mut self) {
            let _ = self.0.send(());
        }
    }
    thread_local! {
        static WORKER: std::cell::RefCell<Option<OnThreadExit>> = const { std::cell::RefCell::new(None) };
    }
    struct OneStream(Mutex<Option<StdUnixStream>>, Mutex<Sender<()>>);
    impl ServiceResolver for OneStream {
        fn connect(&self, _: &str, _: &str) -> Result<ResolvedService, StreamDialError> {
            let exit = OnThreadExit(self.1.lock().unwrap().clone());
            WORKER.with(|w| *w.borrow_mut() = Some(exit));
            Ok(ResolvedService {
                stream: self.0.lock().unwrap().take().unwrap(),
                on_close: None,
            })
        }
    }

    let (busd, bus_run) = StdUnixStream::pair().unwrap();
    busd.set_read_timeout(Some(TEST_TIMEOUT)).unwrap();
    let (service, target) = StdUnixStream::pair().unwrap();
    let (exit_tx, exit_rx) = channel();
    let resolver = Arc::new(OneStream(Mutex::new(Some(target)), Mutex::new(exit_tx)));
    let bus_run_loop = std::thread::spawn(move || {
        DpIpcClient::run_target_resolver_loop(bus_run, resolver, Arc::default())
    });

    let send = |msg: &DpIpcTargetReq| {
        send_fd_frame_blocking(&busd, &serde_json::to_vec(msg).unwrap(), None).unwrap();
    };
    send(&DpIpcTargetReq::Resolve {
        req_id: 7,
        verified_caller: "leaf".into(),
        service: "termd/agents".into(),
    });
    let (_, fd) = recv_fd_frame_blocking(&busd).unwrap();
    drop(fd.expect("target fd"));
    exit_rx.recv_timeout(TEST_TIMEOUT).expect("worker exit");
    assert_still_open(&service);
    send(&DpIpcTargetReq::Received { req_id: 7 });
    wait_closed(service).await;
    drop(busd);
    bus_run_loop.join().unwrap().unwrap();
}

/// busd's half: it says `Received` as soon as a target FD arrives.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn busd_reports_a_target_fd_received() {
    let (hub_dir, hub_id) = make_identity("hub");
    let (_leaf_dir, leaf_id) = make_identity("leaf");
    let hub_cfg = DpConfig::hub("127.0.0.1:0".parse().unwrap());
    let hub_ep = DpEndpoint::bind(&hub_id, trust_of(&[&leaf_id]), hub_cfg).unwrap();
    let hub_addr = hub_ep.local_addr().unwrap().to_string();
    let leaf_ep = DpEndpoint::bind(&leaf_id, trust_of(&[&hub_id]), DpConfig::leaf()).unwrap();
    let dp_sock = dp_socket_path(hub_dir.path());
    let ipc_srv = DpIpcServer::bind(&dp_sock, hub_ep.clone()).unwrap();

    let bus_run = tokio::task::spawn_blocking(move || {
        let sock = DpIpcClient::connect_target_resolver(&dp_sock).unwrap();
        sock.set_read_timeout(Some(TEST_TIMEOUT)).unwrap();
        sock
    })
    .await
    .unwrap();
    let dial = tokio::spawn({
        let leaf_ep = leaf_ep.clone();
        async move {
            let opened = leaf_ep.open_bi_stream("hub", "termd/agents", Some(&hub_addr), None);
            opened.await.map(|_| ())
        }
    });
    tokio::task::spawn_blocking(move || {
        let read = || -> DpIpcTargetReq {
            serde_json::from_slice(&recv_fd_frame_blocking(&bus_run).unwrap().0).unwrap()
        };
        let DpIpcTargetReq::Resolve { req_id, .. } = read() else {
            panic!("expected a resolve first");
        };
        let (_service, target) = StdUnixStream::pair().unwrap();
        let resp = DpIpcTargetResp {
            req_id,
            ok: true,
            code: String::new(),
            message: String::new(),
        };
        let resp = serde_json::to_vec(&resp).unwrap();
        send_fd_frame_blocking(&bus_run, &resp, Some(target.as_raw_fd())).unwrap();
        assert_eq!(read(), DpIpcTargetReq::Received { req_id });
    })
    .await
    .unwrap();
    let _ = dial.await;

    ipc_srv.shutdown().await;
    leaf_ep.shutdown().await;
    hub_ep.shutdown().await;
}

#[tokio::test]
async fn data_sock_allow_hosts_refusal_and_adhoc_caps() {
    use crate::dp::data_sock::{DataSockServer, data_socket_path};
    use crate::dp::ipc::recv_one_fd_blocking;

    let (hub_dir, hub_id) = make_identity("hub");
    let (ws_dir, ws_id) = make_identity("workstation");
    let (lap_dir, lap_id) = make_identity("laptop-2");

    let mut hub_cfg = DpConfig::hub("127.0.0.1:0".parse().unwrap());
    hub_cfg.max_adhoc_per_caller = 2;
    let hub_ep = DpEndpoint::bind(&hub_id, trust_of(&[&ws_id, &lap_id]), hub_cfg).unwrap();
    let hub_addr = hub_ep.local_addr().unwrap().to_string();

    let ws_ep = DpEndpoint::bind(&ws_id, trust_of(&[&hub_id]), DpConfig::leaf()).unwrap();
    ws_ep.set_peer_addr("hub", &hub_addr);
    let lap_ep = DpEndpoint::bind(&lap_id, trust_of(&[&hub_id]), DpConfig::leaf()).unwrap();
    lap_ep.set_peer_addr("hub", &hub_addr);

    let hub_sock_path = data_socket_path(hub_dir.path());
    let ws_sock_path = data_socket_path(ws_dir.path());
    let lap_sock_path = data_socket_path(lap_dir.path());
    let hub_srv = DataSockServer::bind(&hub_sock_path, hub_ep.clone()).unwrap();
    let ws_srv = DataSockServer::bind(&ws_sock_path, ws_ep.clone()).unwrap();
    let lap_srv = DataSockServer::bind(&lap_sock_path, lap_ep.clone()).unwrap();

    // Register listener restricted strictly to `allow_hosts: ["workstation"]`.
    let hub_p = hub_sock_path.clone();
    let listen_sock = tokio::task::spawn_blocking(move || {
        let mut s = StdUnixStream::connect(&hub_p).unwrap();
        s.set_read_timeout(Some(TEST_TIMEOUT)).unwrap();
        s.write_all(
            br#"{"op":"listen","capability":"adhoc/tester/only-ws/v1","modes":["reliable_stream"],"allow_hosts":["workstation"]}"#,
        )
        .unwrap();
        s.write_all(b"\n").unwrap();
        let ack = read_json_line_bytewise(&mut s);
        assert_eq!(ack["ok"], true, "{ack}");
        s
    })
    .await
    .unwrap();

    // 1. Trusted peer `laptop-2` is NOT in `allow_hosts` -> immediately refused!
    let lap_p = lap_sock_path.clone();
    let lap_rep = tokio::task::spawn_blocking(move || {
        let mut s = StdUnixStream::connect(&lap_p).unwrap();
        s.set_read_timeout(Some(TEST_TIMEOUT)).unwrap();
        s.write_all(
            br#"{"op":"open","host":"hub","capability":"adhoc/tester/only-ws/v1","mode":"reliable_stream"}"#,
        )
        .unwrap();
        s.write_all(b"\n").unwrap();
        read_json_line_bytewise(&mut s)
    })
    .await
    .unwrap();
    assert_eq!(lap_rep["ok"], false, "{lap_rep}");
    assert_eq!(lap_rep["code"], "refused", "{lap_rep}");

    // 2. `workstation` IS allowed; verify `max_adhoc_per_caller = 2` enforces `too_many` on #3!
    let accept_task = tokio::task::spawn_blocking(move || {
        let mut kept = Vec::new();
        for _ in 0..2 {
            let mut buf = [0u8; 4096];
            let (_n, ch_fd) = recv_one_fd_blocking(&listen_sock, &mut buf).unwrap();
            kept.push(ch_fd);
        }
        (listen_sock, kept)
    });

    let ws_p = ws_sock_path.clone();
    let open_ws = move || {
        let mut s = StdUnixStream::connect(&ws_p).unwrap();
        s.set_read_timeout(Some(TEST_TIMEOUT)).unwrap();
        s.write_all(
            br#"{"op":"open","host":"hub","capability":"adhoc/tester/only-ws/v1","mode":"reliable_stream"}"#,
        )
        .unwrap();
        s.write_all(b"\n").unwrap();
        let rep = read_json_line_bytewise(&mut s);
        (rep, s)
    };

    let open_fn = open_ws.clone();
    let (rep1, ch1) = tokio::task::spawn_blocking(open_fn).await.unwrap();
    assert_eq!(rep1["ok"], true, "{rep1}");
    let open_fn = open_ws.clone();
    let (rep2, ch2) = tokio::task::spawn_blocking(open_fn).await.unwrap();
    assert_eq!(rep2["ok"], true, "{rep2}");

    // 3rd concurrent adhoc channel hits `too_many`.
    let (rep3, _ch3) = tokio::task::spawn_blocking(open_ws).await.unwrap();
    assert_eq!(rep3["ok"], false, "{rep3}");
    assert_eq!(rep3["code"], "too_many", "{rep3}");

    drop(ch1);
    drop(ch2);
    let (_listen_sock, _kept) = accept_task.await.unwrap();

    lap_srv.shutdown().await;
    ws_srv.shutdown().await;
    hub_srv.shutdown().await;
    lap_ep.shutdown().await;
    ws_ep.shutdown().await;
    hub_ep.shutdown().await;
}

#[tokio::test]
async fn data_sock_split_ctrl_data_fd_datagrams_i8_latest_wins_reset_and_telemetry() {
    use crate::dp::channel::ERR_SUPERSEDED;
    use crate::dp::data_frame::{
        DataFrame, OP_PATH_TELEMETRY, PATH_TELEMETRY_WIRE_LEN, read_data_frame, write_data_frame,
    };
    use crate::dp::data_sock::{DataSockServer, data_socket_path};
    use crate::dp::ipc::recv_split_pair_blocking;

    let (hub_dir, hub_id) = make_identity("hub");
    let (leaf_dir, leaf_id) = make_identity("leaf");

    let hub_ep = DpEndpoint::bind(
        &hub_id,
        trust_of(&[&leaf_id]),
        DpConfig::hub("127.0.0.1:0".parse().unwrap()),
    )
    .unwrap();
    let hub_addr = hub_ep.local_addr().unwrap().to_string();

    let leaf_ep = DpEndpoint::bind(&leaf_id, trust_of(&[&hub_id]), DpConfig::leaf()).unwrap();
    leaf_ep.set_peer_addr("hub", &hub_addr);

    let hub_sock_path = data_socket_path(hub_dir.path());
    let leaf_sock_path = data_socket_path(leaf_dir.path());
    let hub_srv = DataSockServer::bind(&hub_sock_path, hub_ep.clone()).unwrap();
    let leaf_srv = DataSockServer::bind(&leaf_sock_path, leaf_ep.clone()).unwrap();

    // Register split-mode listener for both `latest_wins` and `datagram`.
    let hub_p = hub_sock_path.clone();
    let listen_sock = tokio::task::spawn_blocking(move || {
        let mut s = StdUnixStream::connect(&hub_p).unwrap();
        s.set_read_timeout(Some(TEST_TIMEOUT)).unwrap();
        s.write_all(
            br#"{"op":"listen","capability":"stage.media/v1","modes":["latest_wins","datagram"],"paired_control":true,"ack_fds":true}"#,
        )
        .unwrap();
        s.write_all(b"\n").unwrap();
        let ack = read_json_line_bytewise(&mut s);
        assert_eq!(ack["ok"], true, "{ack}");
        s
    })
    .await
    .unwrap();

    // --- Part A: Full split `(ctrl_fd, data_fd)` `latest_wins` + `0x01 DATAGRAM` +
    //     `0x02 STREAM_NEW` reset -> `0x04 STREAM_RESET` + `0x03 STREAM_APPEND` +
    //     bidirectional `STOP_SENDING` + exact 24-byte `0x05 PATH_TELEMETRY` ---
    let (srv_ready_tx, srv_ready_rx) = oneshot::channel::<()>();
    let (srv_stop_sent_tx, srv_stop_sent_rx) = oneshot::channel::<()>();
    let srv_part_a = tokio::task::spawn_blocking(move || {
        let mut buf = [0u8; 4096];
        let (n, mut ctrl_fd, mut data_fd) =
            recv_split_pair_blocking(&listen_sock, &mut buf).unwrap();
        (&listen_sock).write_all(b"\n").unwrap(); // `ack_fds`
        let notice: serde_json::Value =
            serde_json::from_slice(buf[..n].split(|&b| b == b'\n').next().unwrap()).unwrap();
        assert_eq!(notice["caller"], "leaf");
        assert_eq!(notice["capability"], "stage.media/v1");
        assert_eq!(notice["paired_control"], true);
        let ch_id = notice["channel_id"].as_u64().unwrap();
        assert!(
            ch_id > 0 && ch_id.is_multiple_of(2),
            "server target allocates even channel_id: {ch_id}"
        );

        ctrl_fd.set_read_timeout(Some(TEST_TIMEOUT)).unwrap();
        data_fd.set_read_timeout(Some(TEST_TIMEOUT)).unwrap();

        // 1. Paired ctrl_fd reliable bidirectional exchange (`+20`).
        let mut hello = [0u8; 10];
        ctrl_fd.read_exact(&mut hello).unwrap();
        assert_eq!(&hello, b"CTRL_HELLO");
        ctrl_fd.write_all(b"CTRL_READY").unwrap();
        let _ = srv_ready_tx.send(());

        // Helper reading next non-telemetry frame while validating any piggybacked 0x05 PathTelemetry.
        let mut saw_telemetry = false;
        let mut next_non_telem = |fd: &mut StdUnixStream| -> DataFrame {
            loop {
                match read_data_frame(fd).unwrap() {
                    DataFrame::PathTelemetry(t) => {
                        let wire = t.to_bytes();
                        assert_eq!(wire.len(), PATH_TELEMETRY_WIRE_LEN);
                        assert!(t.max_datagram_payload >= 1_000, "{t:?}");
                        saw_telemetry = true;
                    }
                    other => return other,
                }
            }
        };

        // 2. Receive 0x01 DATAGRAM (channel_id stripped by busd!).
        assert_eq!(
            next_non_telem(&mut data_fd),
            DataFrame::Datagram(b"cursor-pose-42".to_vec())
        );

        // 3. Receive 0x02 STREAM_NEW + 0x03 STREAM_APPEND on GOP #1, then ack on ctrl_fd
        //    so sender sends superseding GOP #2 strictly after GOP #1 is in-flight.
        assert_eq!(
            next_non_telem(&mut data_fd),
            DataFrame::StreamNew(b"gop1-idr-bytes".to_vec())
        );
        assert_eq!(
            next_non_telem(&mut data_fd),
            DataFrame::StreamAppend(b"gop1-p1-bytes".to_vec())
        );
        ctrl_fd.write_all(b"GOT1").unwrap();

        // 4. Sender opens GOP #2 via 0x02 STREAM_NEW -> resets GOP #1 -> we MUST receive
        //    0x04 STREAM_RESET(RESET_INBOUND, ERR_SUPERSEDED) followed by 0x02 STREAM_NEW(gop2-idr)!
        assert_eq!(
            next_non_telem(&mut data_fd),
            DataFrame::StreamReset {
                direction: ResetDirection::Inbound,
                error_code: ERR_SUPERSEDED,
            }
        );
        assert_eq!(
            next_non_telem(&mut data_fd),
            DataFrame::StreamNew(b"gop2-idr-bytes".to_vec())
        );

        // 5. Receiver sends 0x04 STREAM_RESET(RESET_INBOUND, 0x0042) -> invokes QUIC
        //    stop_sending(0x0042) on the active inbound uni-stream -> sender observes
        //    STREAM_RESET(RESET_OUTBOUND, 0x0042)!
        write_data_frame(
            &mut data_fd,
            &DataFrame::StreamReset {
                direction: ResetDirection::Inbound,
                error_code: 0x0042,
            },
        )
        .unwrap();
        let _ = srv_stop_sent_tx.send(());

        // Wait for caller to close ctrl_fd (verifying J1 channel lifetime == ctrl bi-stream).
        let mut eof_buf = [0u8; 8];
        let _ = ctrl_fd.read(&mut eof_buf);
        assert!(
            saw_telemetry,
            "server target must observe piggybacked 0x05 PATH_TELEMETRY"
        );
        listen_sock
    });

    // Caller dials split `(ctrl_fd, data_fd)` matching Stage's exact `dial_data_socket_split` JSON!
    let leaf_p = leaf_sock_path.clone();
    let cli_part_a = tokio::task::spawn_blocking(move || {
        let mut s = StdUnixStream::connect(&leaf_p).unwrap();
        s.set_read_timeout(Some(TEST_TIMEOUT)).unwrap();
        s.write_all(
            br#"{"op":"open","host":"hub","capability":"stage.media/v1","mode":"latest_wins","paired_control":true}"#,
        )
        .unwrap();
        s.write_all(b"\n").unwrap();

        let mut reply_buf = [0u8; 4096];
        let (n, mut ctrl_fd, mut data_fd) = recv_split_pair_blocking(&s, &mut reply_buf).unwrap();
        drop(s);
        let reply: serde_json::Value =
            serde_json::from_slice(reply_buf[..n].split(|&b| b == b'\n').next().unwrap()).unwrap();
        assert_eq!(reply["ok"], true, "{reply}");
        assert_eq!(reply["mode"], "latest_wins");
        assert_eq!(reply["paired_control"], true);
        assert!(reply["max_datagram_payload"].as_u64().unwrap_or(0) >= 1_000);

        ctrl_fd.set_read_timeout(Some(TEST_TIMEOUT)).unwrap();
        data_fd.set_read_timeout(Some(TEST_TIMEOUT)).unwrap();

        // 1. Ctrl exchange.
        ctrl_fd.write_all(b"CTRL_HELLO").unwrap();
        let mut ready = [0u8; 10];
        ctrl_fd.read_exact(&mut ready).unwrap();
        assert_eq!(&ready, b"CTRL_READY");

        // 2. Send 0x01 DATAGRAM.
        write_data_frame(
            &mut data_fd,
            &DataFrame::Datagram(b"cursor-pose-42".to_vec()),
        )
        .unwrap();

        // Read piggybacked 0x05 PATH_TELEMETRY on sender side and verify exact 24-byte wire encoding!
        let telem_frame = read_data_frame(&mut data_fd).unwrap();
        match telem_frame {
            DataFrame::PathTelemetry(t) => {
                let encoded = telem_frame.encode_wire().unwrap();
                assert_eq!(encoded[0], OP_PATH_TELEMETRY);
                assert_eq!(
                    u32::from_le_bytes(encoded[1..5].try_into().unwrap()),
                    PATH_TELEMETRY_WIRE_LEN as u32
                );
                assert_eq!(encoded.len(), 5 + 24);
                assert!(t.max_datagram_payload >= 1_000, "{t:?}");
                assert!(t.cwnd_bytes > 0, "{t:?}");
            }
            other => panic!("expected piggybacked PathTelemetry after send, got {other:?}"),
        }

        // 3. Send GOP #1 STREAM_NEW + STREAM_APPEND, wait for receiver ctrl ack so GOP #1
        //    is strictly in-flight on QUIC, then supersede with GOP #2 STREAM_NEW!
        write_data_frame(
            &mut data_fd,
            &DataFrame::StreamNew(b"gop1-idr-bytes".to_vec()),
        )
        .unwrap();
        write_data_frame(
            &mut data_fd,
            &DataFrame::StreamAppend(b"gop1-p1-bytes".to_vec()),
        )
        .unwrap();
        let mut got1 = [0u8; 4];
        ctrl_fd.read_exact(&mut got1).unwrap();
        assert_eq!(&got1, b"GOT1");
        write_data_frame(
            &mut data_fd,
            &DataFrame::StreamNew(b"gop2-idr-bytes".to_vec()),
        )
        .unwrap();

        // 4. Wait for receiver's bidirectional 0x04 STREAM_RESET(RESET_OUTBOUND, 0x0042) via QUIC STOP_SENDING!
        let got_stop = loop {
            match read_data_frame(&mut data_fd).unwrap() {
                DataFrame::PathTelemetry(_) => continue,
                DataFrame::StreamReset {
                    direction,
                    error_code,
                } => break (direction, error_code),
                other => panic!("unexpected frame waiting for STOP_SENDING: {other:?}"),
            }
        };
        assert_eq!(got_stop, (ResetDirection::Outbound, 0x0042));

        // 5. Close ctrl_fd -> must tear down data_fd as well (`J1`).
        drop(ctrl_fd);
        let mut drain = [0u8; 64];
        loop {
            match data_fd.read(&mut drain) {
                Ok(0) | Err(_) => break,
                Ok(_) => continue,
            }
        }
    });

    tokio::time::timeout(TEST_TIMEOUT, srv_ready_rx)
        .await
        .unwrap()
        .unwrap();
    tokio::time::timeout(TEST_TIMEOUT, srv_stop_sent_rx)
        .await
        .unwrap()
        .unwrap();
    cli_part_a.await.unwrap();
    let listen_sock = srv_part_a.await.unwrap();

    // --- Part B: `I8` bandwidth cap test over live loopback QUIC `data.sock` (ZERO sleeps!) ---
    let srv_part_b = tokio::task::spawn_blocking(move || {
        let mut buf = [0u8; 4096];
        let (_n, mut ctrl_fd, mut data_fd) =
            recv_split_pair_blocking(&listen_sock, &mut buf).unwrap();
        data_fd.set_read_timeout(Some(TEST_TIMEOUT)).unwrap();
        let mut dgrams = 0usize;
        loop {
            match read_data_frame(&mut data_fd).unwrap() {
                DataFrame::Datagram(p) => {
                    assert_eq!(p.len(), 200);
                    dgrams += 1;
                }
                DataFrame::StreamNew(b) if b == b"I8_BARRIER" => break,
                DataFrame::PathTelemetry(_) | DataFrame::StreamReset { .. } => continue,
                other => panic!("unexpected frame in I8 test: {other:?}"),
            }
        }
        ctrl_fd.write_all(b"DONE").unwrap();
        drop(ctrl_fd);
        drop(data_fd);
        drop(listen_sock);
        dgrams
    });

    let leaf_p2 = leaf_sock_path.clone();
    let cli_part_b = tokio::task::spawn_blocking(move || {
        let mut s = StdUnixStream::connect(&leaf_p2).unwrap();
        s.set_read_timeout(Some(TEST_TIMEOUT)).unwrap();
        // Tight 8_000 bps (1_000 B/s) cap: blasting 20 x 200 B datagrams must be capped!
        s.write_all(
            br#"{"op":"open","host":"hub","capability":"stage.media/v1","mode":"datagram","paired_control":true,"max_bandwidth_bps":8000}"#,
        )
        .unwrap();
        s.write_all(b"\n").unwrap();
        let mut reply_buf = [0u8; 4096];
        let (_n, mut ctrl_fd, mut data_fd) = recv_split_pair_blocking(&s, &mut reply_buf).unwrap();
        drop(s);
        ctrl_fd.set_read_timeout(Some(TEST_TIMEOUT)).unwrap();
        data_fd.set_read_timeout(Some(TEST_TIMEOUT)).unwrap();

        let payload = vec![0x5A; 200];
        for _ in 0..20 {
            write_data_frame(&mut data_fd, &DataFrame::Datagram(payload.clone())).unwrap();
        }
        // Barrier frame processed strictly AFTER all 20 datagrams in busd's data_fd reader.
        write_data_frame(&mut data_fd, &DataFrame::StreamNew(b"I8_BARRIER".to_vec())).unwrap();

        // Sender must observe congested PathTelemetry piggybacked due to I8 rate-limiting!
        let mut saw_congested = false;
        while let Ok(frame) = read_data_frame(&mut data_fd) {
            if let DataFrame::PathTelemetry(t) = frame
                && t.is_congested()
            {
                saw_congested = true;
                break;
            }
        }
        assert!(
            saw_congested,
            "I8 rate limit must piggyback CONGESTED telemetry back to sender"
        );
        // Keep channel open until server receives I8_BARRIER and replies DONE on ctrl_fd.
        let mut done = [0u8; 4];
        ctrl_fd.read_exact(&mut done).unwrap();
        assert_eq!(&done, b"DONE");
        drop(ctrl_fd);
        drop(data_fd);
    });

    cli_part_b.await.unwrap();
    let delivered = srv_part_b.await.unwrap();
    assert!(
        (1..=3).contains(&delivered),
        "I8 8kbps cap must deliver 1..=3 of 20 burst datagrams, got {delivered}"
    );

    tokio::time::timeout(TEST_TIMEOUT, leaf_ep.wait_all_connections_closed())
        .await
        .expect("connections close cleanly after split channels end");

    leaf_srv.shutdown().await;
    hub_srv.shutdown().await;
    leaf_ep.shutdown().await;
    hub_ep.shutdown().await;
}

// ---------------------------------------------------------------------------
// Regression tests for adversarial review defects (#2, #5, #6, #7, #9, #11-#15)
// ---------------------------------------------------------------------------

async fn read_line_tokio_unix(sock: &UnixStream) -> String {
    let mut line = Vec::new();
    let mut b = [0u8; 1];
    loop {
        sock.readable().await.expect("unix readable");
        match sock.try_io(Interest::READABLE, || {
            // SAFETY: open connected socket fd and 1-byte buffer.
            let n = unsafe {
                libc::recv(
                    sock.as_raw_fd(),
                    b.as_mut_ptr().cast(),
                    1,
                    libc::MSG_DONTWAIT,
                )
            };
            if n < 0 {
                Err(std::io::Error::last_os_error())
            } else {
                Ok(n as usize)
            }
        }) {
            Ok(0) => panic!("unexpected EOF reading line"),
            Ok(_) if b[0] == b'\n' => return String::from_utf8(line).unwrap(),
            Ok(_) => line.push(b[0]),
            Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => continue,
            Err(e) => panic!("read_line_tokio_unix failed: {e}"),
        }
    }
}

#[test]
fn dp_public_ca_chain_refused_by_pinned_server_and_client_verifiers() {
    use rustls::CertificateError;
    use rustls::client::danger::ServerCertVerifier as _;
    use rustls::server::danger::ClientCertVerifier as _;
    use rustls_pki_types::pem::PemObject as _;
    use rustls_pki_types::{CertificateDer, ServerName, UnixTime};

    use crate::dp::config::DESKTOP_DATAGRAM_RECEIVE_BUFFER;
    use crate::dp::tls::{PinnedClientVerifier, PinnedServerVerifier};

    const PUBLIC_CHAIN: &[u8] = include_bytes!("../../testdata/public-ca/example.com-chain.pem");
    const CAPTURED_AT: u64 = 1_795_886_575;

    let certs: Vec<CertificateDer<'static>> = CertificateDer::pem_slice_iter(PUBLIC_CHAIN)
        .collect::<Result<Vec<_>, _>>()
        .expect("parse public CA chain fixture");
    assert!(certs.len() >= 2);
    let now = UnixTime::since_unix_epoch(Duration::from_secs(CAPTURED_AT));
    let server_name = ServerName::try_from("example.com".to_string()).unwrap();
    let provider = Arc::new(rustls::crypto::ring::default_provider());

    // 1. Empty PeerTrustTable: both verifiers refuse the publicly signed chain.
    let empty_trust = PeerTrustTable::new();
    let srv_v_empty = PinnedServerVerifier::new(empty_trust.clone(), Arc::clone(&provider));
    let cli_v_empty = PinnedClientVerifier::new(empty_trust, Arc::clone(&provider));
    assert_eq!(
        srv_v_empty
            .verify_server_cert(&certs[0], &certs[1..], &server_name, &[], now)
            .unwrap_err(),
        rustls::Error::InvalidCertificate(CertificateError::UnknownIssuer)
    );
    assert_eq!(
        cli_v_empty
            .verify_client_cert(&certs[0], &certs[1..], now)
            .unwrap_err(),
        rustls::Error::InvalidCertificate(CertificateError::UnknownIssuer)
    );

    // 2. Populated PeerTrustTable (with a blessed fleet host `hub`):
    //    - public-CA chain presented for `example.com` is refused as `UnknownIssuer`
    //    - public-CA chain presented for `hub` is refused as `NotValidForName`
    //    - public-CA chain presented as a client cert is refused as `UnknownIssuer`
    let (_d, blessed) = make_identity("hub");
    let populated = PeerTrustTable::new();
    populated.upsert_peer("hub", &blessed.cert_sha).unwrap();
    let srv_v = PinnedServerVerifier::new(populated.clone(), Arc::clone(&provider));
    let cli_v = PinnedClientVerifier::new(populated, provider);
    assert_eq!(
        srv_v
            .verify_server_cert(&certs[0], &certs[1..], &server_name, &[], now)
            .unwrap_err(),
        rustls::Error::InvalidCertificate(CertificateError::UnknownIssuer)
    );
    let hub_name = ServerName::try_from("hub".to_string()).unwrap();
    assert_eq!(
        srv_v
            .verify_server_cert(&certs[0], &certs[1..], &hub_name, &[], now)
            .unwrap_err(),
        rustls::Error::InvalidCertificate(CertificateError::NotValidForName)
    );
    assert_eq!(
        cli_v
            .verify_client_cert(&certs[0], &certs[1..], now)
            .unwrap_err(),
        rustls::Error::InvalidCertificate(CertificateError::UnknownIssuer)
    );

    // 3. Desktop datagram receive buffer matches PLAN.md §2.3 (256 KiB).
    assert_eq!(DESKTOP_DATAGRAM_RECEIVE_BUFFER, 256 * 1024);
}

#[test]
fn data_frame_outbox_preserves_promoted_reset_telemetry_and_separates_datagrams() {
    use std::io;

    use crate::dp::channel::ERR_SUPERSEDED;
    use crate::dp::data_frame::{DataFrame, DataFrameOutbox, PathTelemetry, read_data_frame};

    struct BlockingWriter;
    impl Write for BlockingWriter {
        fn write(&mut self, _buf: &[u8]) -> io::Result<usize> {
            Err(io::Error::from(io::ErrorKind::WouldBlock))
        }
        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    struct LimitedWriter {
        out: Vec<u8>,
        remaining: usize,
    }
    impl Write for LimitedWriter {
        fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
            if self.remaining == 0 {
                return Err(io::Error::from(io::ErrorKind::WouldBlock));
            }
            let n = buf.len().min(self.remaining);
            self.out.extend_from_slice(&buf[..n]);
            self.remaining -= n;
            Ok(n)
        }
        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    // Part A: Promoted `OP_STREAM_RESET` at offset == 0 must NEVER be evicted by a
    // superseding `StreamNew`!
    let mut outbox = DataFrameOutbox::new();
    let reset = DataFrame::StreamReset {
        direction: ResetDirection::Both,
        error_code: ERR_SUPERSEDED,
    };
    outbox.push(&reset).unwrap();
    assert!(!outbox.flush(&mut BlockingWriter).unwrap());
    let gop2 = DataFrame::StreamNew(b"gop2-idr".to_vec());
    outbox.push(&gop2).unwrap();
    let mut wire = Vec::new();
    assert!(outbox.flush(&mut wire).unwrap());
    let mut cur = &wire[..];
    assert_eq!(read_data_frame(&mut cur).unwrap(), reset);
    assert_eq!(read_data_frame(&mut cur).unwrap(), gop2);
    assert!(cur.is_empty());

    // Part B: Promoted `OP_PATH_TELEMETRY` at offset == 0 must NEVER be evicted by
    // `StreamNew` or `StreamReset`!
    let mut outbox2 = DataFrameOutbox::new();
    let telem = DataFrame::PathTelemetry(PathTelemetry {
        srtt_us: 1200,
        cwnd_bytes: 32_768,
        lost_packets: 1,
        max_datagram_payload: 1200,
        tx_queue_age_ms: 4,
        flags: 0,
        pacing_rate_kbps: 10_000,
    });
    outbox2.push(&telem).unwrap();
    assert!(!outbox2.flush(&mut BlockingWriter).unwrap());
    outbox2.push(&gop2).unwrap();
    let mut wire2 = Vec::new();
    assert!(outbox2.flush(&mut wire2).unwrap());
    let mut cur2 = &wire2[..];
    assert_eq!(read_data_frame(&mut cur2).unwrap(), telem);
    assert_eq!(read_data_frame(&mut cur2).unwrap(), gop2);
    assert!(cur2.is_empty());

    // Part C: Pushing `Datagram` frames must NEVER overwrite a queued `StreamNew` or
    // `StreamAppend` in `pending_stream`!
    let mut outbox3 = DataFrameOutbox::new();
    let s_new = DataFrame::StreamNew(b"gop1-idr-payload".to_vec());
    let s_app = DataFrame::StreamAppend(b"gop1-p1-payload".to_vec());
    let dg1 = DataFrame::Datagram(b"cursor-old".to_vec());
    let dg2 = DataFrame::Datagram(b"cursor-new".to_vec());
    outbox3.push(&s_new).unwrap();
    let mut partial = LimitedWriter {
        out: Vec::new(),
        remaining: 3,
    };
    assert!(!outbox3.flush(&mut partial).unwrap());
    outbox3.push(&s_app).unwrap();
    outbox3.push(&dg1).unwrap();
    outbox3.push(&dg2).unwrap();
    assert_eq!(outbox3.evicted_count(), 1, "only dg1 evicted by dg2");
    assert!(outbox3.flush(&mut partial.out).unwrap());

    let mut cur3 = &partial.out[..];
    let mut decoded = Vec::new();
    while !cur3.is_empty() {
        decoded.push(read_data_frame(&mut cur3).unwrap());
    }
    assert_eq!(decoded[0], s_new);
    assert!(decoded.contains(&s_app), "StreamAppend lost: {decoded:?}");
    assert!(decoded.contains(&dg2), "newest Datagram lost: {decoded:?}");
    assert!(!decoded.contains(&dg1), "older Datagram should be evicted");
}

#[tokio::test]
async fn close_matrix_row1_idle_close_race_drains_error_restart() {
    use crate::dp::close::ERR_CONN_IDLE;

    let (_d1, hub_id) = make_identity("hub");
    let (_d2, ws_id) = make_identity("workstation");

    // Part A: Target writes `ERROR restart\n` + FIN, awaits `send.stopped()`, and
    // immediately closes the QUIC connection with `ERR_CONN_IDLE` BEFORE Caller's
    // `bridge_stream` even starts polling! Caller MUST still deliver all bytes + EOF.
    let (cli_ep, srv_ep, cli_conn, srv_conn) = setup_raw_quic_pair(&ws_id, &hub_id).await;
    let (mut c_send, c_recv) = cli_conn.open_bi().await.unwrap();
    c_send.write_all(b"H").await.unwrap();
    let (mut s_send, mut s_recv) = srv_conn.accept_bi().await.unwrap();
    let mut h = [0u8; 1];
    s_recv.read_exact(&mut h).await.unwrap();

    s_send.write_all(b"ERROR restart\n").await.unwrap();
    s_send.finish().unwrap();
    let _ = s_send.stopped().await;
    // Immediately emit CONNECTION_CLOSE(ERR_CONN_IDLE) just like `ActiveStreamGuard::drop`!
    srv_conn.close(quinn::VarInt::from_u32(ERR_CONN_IDLE), b"idle");

    // Wait deterministically until Caller's QUIC stack has processed CONNECTION_CLOSE(ERR_CONN_IDLE),
    // guaranteeing `send.stopped()` is already ready on the very first poll of `biased; select!`.
    let _ = tokio::time::timeout(TEST_TIMEOUT, cli_conn.closed())
        .await
        .expect("caller observed CONNECTION_CLOSE(ERR_CONN_IDLE)");

    let (viewer_app, viewer_bridge) = UnixStream::pair().unwrap();
    let caller_task = tokio::spawn(bridge_stream(
        BridgeRole::Caller,
        viewer_bridge,
        c_send,
        c_recv,
        Vec::new(),
        b"PRE:".to_vec(),
        None,
    ));

    let got = tokio::time::timeout(TEST_TIMEOUT, read_to_eof_tokio_unix(&viewer_app))
        .await
        .expect("viewer drained ERROR restart despite ERR_CONN_IDLE race");
    assert_eq!(got, b"PRE:ERROR restart\n");
    drop(viewer_app);

    let caller_out = tokio::time::timeout(TEST_TIMEOUT, caller_task)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(caller_out.reason, BridgeExitReason::RemoteEof);

    cli_ep.close(quinn::VarInt::from_u32(0), b"done");
    srv_ep.close(quinn::VarInt::from_u32(0), b"done");

    // Part B: Negative control — if Target did NOT finish its send stream before
    // `ERR_CONN_IDLE`, Caller must still detect ConnectionLost when `recv.read()` fails.
    let (cli_ep2, srv_ep2, cli_conn2, srv_conn2) = setup_raw_quic_pair(&ws_id, &hub_id).await;
    let (mut c2_send, c2_recv) = cli_conn2.open_bi().await.unwrap();
    c2_send.write_all(b"H").await.unwrap();
    let (_s2_send, mut s2_recv) = srv_conn2.accept_bi().await.unwrap();
    s2_recv.read_exact(&mut h).await.unwrap();
    srv_conn2.close(quinn::VarInt::from_u32(ERR_CONN_IDLE), b"premature");
    let _ = tokio::time::timeout(TEST_TIMEOUT, cli_conn2.closed())
        .await
        .unwrap();

    let (viewer_app2, viewer_bridge2) = UnixStream::pair().unwrap();
    let caller_out2 = tokio::time::timeout(
        TEST_TIMEOUT,
        bridge_stream(
            BridgeRole::Caller,
            viewer_bridge2,
            c2_send,
            c2_recv,
            Vec::new(),
            Vec::new(),
            None,
        ),
    )
    .await
    .unwrap();
    assert_eq!(caller_out2.reason, BridgeExitReason::ConnectionLost);
    drop(viewer_app2);

    cli_ep2.close(quinn::VarInt::from_u32(0), b"done");
    srv_ep2.close(quinn::VarInt::from_u32(0), b"done");
}

#[tokio::test]
async fn concurrent_cold_start_dials_coalesce_and_never_kill_live_streams() {
    let (_d1, hub_id) = make_identity("hub");
    let (_d2, ws_id) = make_identity("workstation");

    let hub_ep = DpEndpoint::bind(
        &hub_id,
        trust_of(&[&ws_id]),
        DpConfig::hub("127.0.0.1:0".parse().unwrap()),
    )
    .unwrap();
    let hub_addr = hub_ep.local_addr().unwrap().to_string();

    // Echo target service so every concurrent stream proves live end-to-end I/O.
    hub_ep.set_resolver(Some(target_resolver_fn(|_caller, _svc| async move {
        let (srv_bridge, srv_app) = UnixStream::pair().unwrap();
        tokio::spawn(async move {
            let mut buf = [0u8; 64];
            let mut off = 0usize;
            while off < 8 {
                if srv_app.readable().await.is_err() {
                    return;
                }
                match srv_app.try_read(&mut buf[off..]) {
                    Ok(0) => return,
                    Ok(n) => off += n,
                    Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => continue,
                    Err(_) => return,
                }
            }
            write_all_tokio_unix(&srv_app, &buf[..off]).await;
            drop(srv_app);
        });
        Ok(ResolvedTarget {
            stream: srv_bridge,
            on_close: None,
        })
    })));

    let leaf_ep = DpEndpoint::bind(&ws_id, trust_of(&[&hub_id]), DpConfig::leaf()).unwrap();

    // Fire 8 concurrent cold-start opens simultaneously before any PeerConn exists!
    let mut handles = Vec::new();
    for i in 0u8..8 {
        let ep = leaf_ep.clone();
        let addr = hub_addr.clone();
        handles.push(tokio::spawn(async move {
            let (viewer, viewer_bridge) = UnixStream::pair().unwrap();
            let outcome = ep
                .dial_and_bridge(
                    DpDialParams::new("hub", "termd/agents")
                        .with_peer_addr(&addr)
                        .with_write_ok_reply(true),
                    viewer_bridge,
                )
                .await;
            assert_eq!(outcome, DpDialOutcome::Connected, "caller {i} failed");
            let reply = read_line_tokio_unix(&viewer).await;
            assert_eq!(reply, "{\"ok\":true}", "caller {i} bad reply");
            let msg = format!("PING-{i:03}");
            write_all_tokio_unix(&viewer, msg.as_bytes()).await;
            let got = read_to_eof_tokio_unix(&viewer).await;
            assert_eq!(got, msg.as_bytes(), "caller {i} aborted mid-stream!");
            drop(viewer);
        }));
    }

    for h in handles {
        tokio::time::timeout(TEST_TIMEOUT, h)
            .await
            .expect("concurrent cold-start open timed out")
            .unwrap();
    }

    tokio::time::timeout(TEST_TIMEOUT, leaf_ep.wait_all_connections_closed())
        .await
        .expect("leaf idle close after concurrent opens");
    tokio::time::timeout(TEST_TIMEOUT, hub_ep.wait_all_connections_closed())
        .await
        .expect("hub idle close after concurrent opens");

    // Part B: Verify a second inbound connection from the same peer identity does NOT
    // kill an active stream on the first connection (`install_peer_conn` evicts & drains).
    let leaf_ep2 = DpEndpoint::bind(&ws_id, trust_of(&[&hub_id]), DpConfig::leaf()).unwrap();
    let (v1, v1_bridge) = UnixStream::pair().unwrap();
    assert_eq!(
        leaf_ep
            .dial_and_bridge(
                DpDialParams::new("hub", "termd/agents")
                    .with_peer_addr(&hub_addr)
                    .with_write_ok_reply(true),
                v1_bridge,
            )
            .await,
        DpDialOutcome::Connected
    );
    assert_eq!(read_line_tokio_unix(&v1).await, "{\"ok\":true}");

    // Second independent endpoint with same identity dials hub, replacing hub's peers entry.
    let (v2, v2_bridge) = UnixStream::pair().unwrap();
    assert_eq!(
        leaf_ep2
            .dial_and_bridge(
                DpDialParams::new("hub", "termd/agents")
                    .with_peer_addr(&hub_addr)
                    .with_write_ok_reply(true),
                v2_bridge,
            )
            .await,
        DpDialOutcome::Connected
    );
    assert_eq!(read_line_tokio_unix(&v2).await, "{\"ok\":true}");

    // Stream on first (evicted) connection MUST still complete cleanly!
    write_all_tokio_unix(&v1, b"FIRST-OK").await;
    assert_eq!(read_to_eof_tokio_unix(&v1).await, b"FIRST-OK");
    drop(v1);

    write_all_tokio_unix(&v2, b"SECONDOK").await;
    assert_eq!(read_to_eof_tokio_unix(&v2).await, b"SECONDOK");
    drop(v2);

    tokio::time::timeout(TEST_TIMEOUT, leaf_ep.wait_all_connections_closed())
        .await
        .unwrap();
    tokio::time::timeout(TEST_TIMEOUT, leaf_ep2.wait_all_connections_closed())
        .await
        .unwrap();
    tokio::time::timeout(TEST_TIMEOUT, hub_ep.wait_all_connections_closed())
        .await
        .unwrap();

    leaf_ep.shutdown().await;
    leaf_ep2.shutdown().await;
    hub_ep.shutdown().await;
}

#[tokio::test]
async fn split_channel_data_fd_pump_cancels_cleanly_when_open_uni_blocked() {
    use crate::dp::channel::{
        ChannelInboundEvent, SplitChannelPumpParams, run_split_channel_data_fd_pump,
    };
    use crate::dp::data_frame::{DataFrame, read_data_frame, write_data_frame};

    let (_d1, hub_id) = make_identity("hub");
    let (_d2, ws_id) = make_identity("workstation");

    // Build a raw QUIC pair with server's `max_concurrent_uni_streams = 1` so we can
    // deterministically exhaust uni-stream credits on the client with 1 open uni-stream.
    let cfg = DpConfig::leaf();
    let mut srv_cfg = cfg
        .build_server_config(&hub_id, trust_of(&[&ws_id]))
        .unwrap();
    let mut transport = quinn::TransportConfig::default();
    transport.max_concurrent_uni_streams(quinn::VarInt::from_u32(1));
    transport.datagram_receive_buffer_size(Some(64 * 1024));
    transport.datagram_send_buffer_size(24 * 1024);
    srv_cfg.transport_config(Arc::new(transport));

    let srv_ep = quinn::Endpoint::server(srv_cfg, "127.0.0.1:0".parse().unwrap()).unwrap();
    let srv_addr = srv_ep.local_addr().unwrap();
    let mut cli_ep = quinn::Endpoint::client("127.0.0.1:0".parse().unwrap()).unwrap();
    cli_ep.set_default_client_config(
        cfg.build_client_config(&ws_id, trust_of(&[&hub_id]))
            .unwrap(),
    );

    let accept_task = tokio::spawn(async move {
        let conn = srv_ep.accept().await.unwrap().await.unwrap();
        (srv_ep, conn)
    });
    let cli_conn = cli_ep
        .connect(srv_addr, &sni_for_host(&hub_id.host))
        .unwrap()
        .await
        .unwrap();
    let (srv_ep, srv_conn) = accept_task.await.unwrap();

    // Exhaust the 1 allowed uni-stream and keep it open so the next `open_uni()` blocks!
    let _exhaust = cli_conn.open_uni().await.unwrap();

    let (pump_data_fd, app_data_fd) = UnixStream::pair().unwrap();
    let (inbound_tx, inbound_rx) = mpsc::channel(8);
    let (ch_cancel_tx, ch_cancel_rx) = watch::channel(false);
    let (_ep_shut_tx, ep_shut_rx) = watch::channel(false);

    let pump_task = tokio::spawn(run_split_channel_data_fd_pump(
        SplitChannelPumpParams {
            channel_id: 7,
            capability: "stage.media/v1".into(),
            max_bandwidth_bps: None,
            max_msg_bytes: None,
        },
        pump_data_fd,
        cli_conn.clone(),
        inbound_rx,
        ch_cancel_rx,
        ep_shut_rx,
    ));

    // Keep `app_keepalive` open until AFTER `ch_cancel_tx.send(true)` + `pump_task.await`
    // so `pump_data_fd` never sees EOF before cancellation fires!
    let app_keepalive = app_data_fd.into_std().unwrap();
    app_keepalive.set_nonblocking(false).unwrap();
    app_keepalive.set_read_timeout(Some(TEST_TIMEOUT)).unwrap();
    app_keepalive.set_write_timeout(Some(TEST_TIMEOUT)).unwrap();

    // Send `StreamNew` followed immediately by an outbound `Datagram` barrier:
    // FIFO processing in `pump_task` guarantees `StreamNew` has already been parsed
    // and `open_uni_fut` is parked on exhausted credit once `srv_conn` receives the datagram!
    let mut app_wr = app_keepalive.try_clone().unwrap();
    tokio::task::spawn_blocking(move || {
        write_data_frame(&mut app_wr, &DataFrame::StreamNew(b"blocked-gop".to_vec())).unwrap();
        write_data_frame(
            &mut app_wr,
            &DataFrame::Datagram(b"after-stream-new".to_vec()),
        )
        .unwrap();
    })
    .await
    .unwrap();

    let dgram = tokio::time::timeout(TEST_TIMEOUT, srv_conn.read_datagram())
        .await
        .expect("outbound datagram barrier timed out (pump frozen on open_uni!)")
        .unwrap();
    let mut expected_wire = 7u16.to_le_bytes().to_vec();
    expected_wire.extend_from_slice(b"after-stream-new");
    assert_eq!(dgram.as_ref(), expected_wire.as_slice());

    // Prove inbound pumping is ALSO not frozen while `open_uni_fut` is parked:
    // skip any piggybacked `PathTelemetry` frames emitted from the outbound datagram.
    inbound_tx
        .send(ChannelInboundEvent::Datagram(b"pump-not-frozen".to_vec()))
        .await
        .unwrap();
    let mut app_rd = app_keepalive.try_clone().unwrap();
    let got = tokio::task::spawn_blocking(move || {
        loop {
            match read_data_frame(&mut app_rd).unwrap() {
                DataFrame::PathTelemetry(_) => continue,
                other => return other,
            }
        }
    })
    .await
    .unwrap();
    assert_eq!(got, DataFrame::Datagram(b"pump-not-frozen".to_vec()));

    // Pump must STILL be alive (holding `ch_cancel_rx`) until we cancel it explicitly!
    assert!(
        !pump_task.is_finished(),
        "pump exited early before cancellation!"
    );
    ch_cancel_tx.send(true).unwrap();
    tokio::time::timeout(TEST_TIMEOUT, pump_task)
        .await
        .expect("data_fd pump deadlocked on blocked conn.open_uni()!")
        .unwrap();

    drop(app_keepalive);
    cli_ep.close(quinn::VarInt::from_u32(0), b"done");
    srv_ep.close(quinn::VarInt::from_u32(0), b"done");
}

#[tokio::test]
async fn data_sock_channels_do_not_starve_stream_sock_service_caps() {
    use crate::contract::STREAM_ERR_TOO_MANY;
    use crate::dp::data_sock::{DataSockServer, data_socket_path};
    use crate::dp::ipc::recv_one_fd_blocking;

    let (hub_dir, hub_id) = make_identity("hub");
    let (ws_dir, ws_id) = make_identity("workstation");

    // Tight service cap (`max_streams_per_caller = 2`) vs 4 data.sock channels!
    let mut hub_cfg = DpConfig::hub("127.0.0.1:0".parse().unwrap());
    hub_cfg.max_streams_per_caller = 2;
    hub_cfg.max_streams_per_host = 4;
    hub_cfg.max_channels_per_caller = 4;
    hub_cfg.max_channels_per_host = 8;

    let hub_ep = DpEndpoint::bind(&hub_id, trust_of(&[&ws_id]), hub_cfg).unwrap();
    let hub_addr = hub_ep.local_addr().unwrap().to_string();
    let leaf_ep = DpEndpoint::bind(&ws_id, trust_of(&[&hub_id]), DpConfig::leaf()).unwrap();
    leaf_ep.set_peer_addr("hub", &hub_addr);

    // Keep service target streams open until caller closes.
    hub_ep.set_resolver(Some(target_resolver_fn(|_caller, _svc| async move {
        let (srv_bridge, srv_app) = UnixStream::pair().unwrap();
        tokio::spawn(async move {
            let _ = read_to_eof_tokio_unix(&srv_app).await;
        });
        Ok(ResolvedTarget {
            stream: srv_bridge,
            on_close: None,
        })
    })));

    let hub_sock = data_socket_path(hub_dir.path());
    let leaf_sock = data_socket_path(ws_dir.path());
    let hub_srv = DataSockServer::bind(&hub_sock, hub_ep.clone()).unwrap();
    let leaf_srv = DataSockServer::bind(&leaf_sock, leaf_ep.clone()).unwrap();

    // Register capability listener on hub accepting 4 channels.
    let hs = hub_sock.clone();
    let mut listen_sock = tokio::task::spawn_blocking(move || {
        let mut s = StdUnixStream::connect(&hs).unwrap();
        s.set_read_timeout(Some(TEST_TIMEOUT)).unwrap();
        s.write_all(
            br#"{"op":"listen","capability":"stage.caps/v1","modes":["reliable_stream"],"paired_control":false,"max_channels":4,"ack_fds":true}"#,
        )
        .unwrap();
        s.write_all(b"\n").unwrap();
        let mut line = Vec::new();
        let mut b = [0u8; 1];
        loop {
            s.read_exact(&mut b).unwrap();
            if b[0] == b'\n' {
                break;
            }
            line.push(b[0]);
        }
        let v: serde_json::Value = serde_json::from_slice(&line).unwrap();
        assert_eq!(v["ok"], true, "{v}");
        s
    })
    .await
    .unwrap();

    // Open 3 concurrent `data.sock` channels (> max_streams_per_caller = 2!).
    let mut open_channels = Vec::new();
    let mut accepted_channels = Vec::new();
    for _ in 0..3 {
        let ls = leaf_sock.clone();
        let cli_fut = tokio::task::spawn_blocking(move || {
            let mut s = StdUnixStream::connect(&ls).unwrap();
            s.set_read_timeout(Some(TEST_TIMEOUT)).unwrap();
            s.write_all(
                br#"{"op":"open","host":"hub","capability":"stage.caps/v1","mode":"reliable_stream","paired_control":false}"#,
            )
            .unwrap();
            s.write_all(b"\n").unwrap();
            let mut line = Vec::new();
            let mut b = [0u8; 1];
            loop {
                s.read_exact(&mut b).unwrap();
                if b[0] == b'\n' {
                    break;
                }
                line.push(b[0]);
            }
            let v: serde_json::Value = serde_json::from_slice(&line).unwrap();
            assert_eq!(v["ok"], true, "{v}");
            s
        });
        let srv_fut = tokio::task::spawn_blocking(move || {
            let mut buf = [0u8; 4096];
            let (_n, fd) = recv_one_fd_blocking(&listen_sock, &mut buf).unwrap();
            (&listen_sock).write_all(b"\n").unwrap(); // `ack_fds`
            (listen_sock, fd)
        });
        let cli_fd = cli_fut.await.unwrap();
        let (ls_back, srv_fd) = srv_fut.await.unwrap();
        listen_sock = ls_back;
        open_channels.push(cli_fd);
        accepted_channels.push(srv_fd);
    }

    // With 3 data.sock channels active, opening 2 `termd/*` service streams MUST succeed!
    let s1 = leaf_ep
        .open_bi_stream("hub", "termd/agents", Some(&hub_addr), None)
        .await
        .expect("1st termd stream must NOT be blocked by data.sock channels");
    let s2 = leaf_ep
        .open_bi_stream("hub", "termd/agents", Some(&hub_addr), None)
        .await
        .expect("2nd termd stream must NOT be blocked by data.sock channels");

    // 3rd `termd/*` stream hits `max_streams_per_caller = 2` -> `too_many`!
    match leaf_ep
        .open_bi_stream("hub", "termd/agents", Some(&hub_addr), None)
        .await
    {
        Err(DpOpenError::RemoteRejected(reply)) => {
            assert_eq!(reply.code, STREAM_ERR_TOO_MANY, "{reply:?}");
        }
        Ok(_) => panic!("3rd termd stream should be rejected by max_streams_per_caller"),
        Err(other) => panic!("expected RemoteRejected(too_many), got {other:?}"),
    }

    drop(s1);
    drop(s2);
    drop(open_channels);
    drop(accepted_channels);
    drop(listen_sock);

    hub_srv.shutdown().await;
    leaf_srv.shutdown().await;
    leaf_ep.shutdown().await;
    hub_ep.shutdown().await;
}

#[tokio::test]
async fn unused_nudged_connection_closes_after_connect_timeout() {
    let (_d1, hub_id) = make_identity("hub");
    let (_d2, ws_id) = make_identity("workstation");

    let mut hub_cfg = DpConfig::hub("127.0.0.1:0".parse().unwrap());
    hub_cfg.connect_timeout = Duration::from_millis(150);
    let mut leaf_cfg = DpConfig::leaf();
    leaf_cfg.connect_timeout = Duration::from_millis(150);

    let hub_ep = DpEndpoint::bind(&hub_id, trust_of(&[&ws_id]), hub_cfg).unwrap();
    let hub_addr = hub_ep.local_addr().unwrap().to_string();
    let leaf_ep = DpEndpoint::bind(&ws_id, trust_of(&[&hub_id]), leaf_cfg).unwrap();

    // Leaf dials hub proactively (as on `dp_nudge`), setting `awaiting_first_stream = true`,
    // and hub NEVER opens a stream. Supervision MUST close both sides after `connect_timeout`!
    leaf_ep.dial_peer("hub", &hub_addr).await.unwrap();
    assert_eq!(leaf_ep.stats().active_connections, 1);

    tokio::time::timeout(TEST_TIMEOUT, leaf_ep.wait_all_connections_closed())
        .await
        .expect("leaf unused nudged conn must close after connect_timeout");
    tokio::time::timeout(TEST_TIMEOUT, hub_ep.wait_all_connections_closed())
        .await
        .expect("hub unused accepted conn must close after connect_timeout");

    leaf_ep.shutdown().await;
    hub_ep.shutdown().await;
}

#[tokio::test]
async fn split_channel_stream_reset_zero_cancels_outbound_while_inbound_active() {
    use crate::dp::channel::{
        ChannelInboundEvent, SplitChannelPumpParams, run_split_channel_data_fd_pump,
    };
    use crate::dp::data_frame::{DataFrame, read_data_frame, write_data_frame};

    let (_d1, hub_id) = make_identity("hub");
    let (_d2, ws_id) = make_identity("workstation");
    let (cli_ep, srv_ep, cli_conn, srv_conn) = setup_raw_quic_pair(&ws_id, &hub_id).await;

    let (pump_data_fd, app_data_fd) = UnixStream::pair().unwrap();
    let (inbound_tx, inbound_rx) = mpsc::channel(8);
    let (ch_cancel_tx, ch_cancel_rx) = watch::channel(false);
    let (_ep_shut_tx, ep_shut_rx) = watch::channel(false);

    let pump_task = tokio::spawn(run_split_channel_data_fd_pump(
        SplitChannelPumpParams {
            channel_id: 9,
            capability: "stage.bidir/v1".into(),
            max_bandwidth_bps: None,
            max_msg_bytes: None,
        },
        pump_data_fd,
        cli_conn.clone(),
        inbound_rx,
        ch_cancel_rx,
        ep_shut_rx,
    ));

    // 1. Start an active inbound uni-stream (server -> client) and keep it open.
    let mut srv_uni_send = srv_conn.open_uni().await.unwrap();
    let mut in_hdr = Vec::new();
    in_hdr.extend_from_slice(&9u16.to_le_bytes());
    in_hdr.extend_from_slice(&4u32.to_le_bytes());
    in_hdr.extend_from_slice(b"PING");
    srv_uni_send.write_all(&in_hdr).await.unwrap();
    let mut cli_uni_recv = cli_conn.accept_uni().await.unwrap();
    let mut ch_id_bytes = [0u8; 2];
    cli_uni_recv.read_exact(&mut ch_id_bytes).await.unwrap();
    inbound_tx
        .send(ChannelInboundEvent::UniStream {
            uni_id: 1,
            recv: cli_uni_recv,
        })
        .await
        .unwrap();

    let app_std = app_data_fd.into_std().unwrap();
    app_std.set_nonblocking(false).unwrap();
    app_std.set_read_timeout(Some(TEST_TIMEOUT)).unwrap();
    app_std.set_write_timeout(Some(TEST_TIMEOUT)).unwrap();
    let mut app_rd = app_std.try_clone().unwrap();

    // Wait until inbound `StreamNew("PING")` is read -> inbound uni-stream is confirmed active!
    let app_rd = tokio::task::spawn_blocking(move || {
        loop {
            match read_data_frame(&mut app_rd).unwrap() {
                DataFrame::PathTelemetry(_) => continue,
                DataFrame::StreamNew(b) => {
                    assert_eq!(b, b"PING");
                    return app_rd;
                }
                other => panic!("unexpected frame: {other:?}"),
            }
        }
    })
    .await
    .unwrap();

    // 2. Start an active outbound uni-stream (client -> server) simultaneously.
    let mut app_wr = app_std.try_clone().unwrap();
    tokio::task::spawn_blocking(move || {
        write_data_frame(&mut app_wr, &DataFrame::StreamNew(b"OUT1".to_vec())).unwrap();
    })
    .await
    .unwrap();
    let mut srv_uni_recv = tokio::time::timeout(TEST_TIMEOUT, srv_conn.accept_uni())
        .await
        .unwrap()
        .unwrap();
    let mut out_prefix = [0u8; 2 + 4 + 4];
    srv_uni_recv.read_exact(&mut out_prefix).await.unwrap();
    assert_eq!(&out_prefix[6..], b"OUT1");

    // 3. Send StreamReset { stream_id: 0, error_code: 0x0099 } while BOTH inbound and
    //    outbound uni-streams are active -> BOTH must be cancelled (outbound NOT blocked!).
    let mut app_wr2 = app_std;
    tokio::task::spawn_blocking(move || {
        write_data_frame(
            &mut app_wr2,
            &DataFrame::StreamReset {
                direction: ResetDirection::Both,
                error_code: 0x0099,
            },
        )
        .unwrap();
    })
    .await
    .unwrap();

    // Server must observe RESET(0x0099) on the client's outbound uni-stream!
    let mut tail = [0u8; 16];
    let err = tokio::time::timeout(TEST_TIMEOUT, srv_uni_recv.read(&mut tail))
        .await
        .expect("outbound uni-stream reset timed out")
        .expect_err("expected Reset(0x0099) on outbound uni-stream");
    assert_eq!(
        err,
        quinn::ReadError::Reset(quinn::VarInt::from_u32(0x0099))
    );

    // Server must ALSO observe STOP_SENDING(0x0099) on its inbound uni-stream!
    let stopped = tokio::time::timeout(TEST_TIMEOUT, srv_uni_send.stopped())
        .await
        .expect("inbound uni-stream stop_sending timed out")
        .unwrap();
    assert_eq!(stopped, Some(quinn::VarInt::from_u32(0x0099)));

    ch_cancel_tx.send(true).unwrap();
    let _ = tokio::time::timeout(TEST_TIMEOUT, pump_task).await.unwrap();
    drop(app_rd);
    cli_ep.close(quinn::VarInt::from_u32(0), b"done");
    srv_ep.close(quinn::VarInt::from_u32(0), b"done");
}

#[tokio::test]
async fn concurrent_data_sock_listen_collision_returns_json_error_reply() {
    use crate::dp::data_sock::{DataSockServer, data_socket_path};

    let (hub_dir, hub_id) = make_identity("hub");
    let hub_ep = DpEndpoint::bind(
        &hub_id,
        PeerTrustTable::new(),
        DpConfig::hub("127.0.0.1:0".parse().unwrap()),
    )
    .unwrap();
    let hub_sock = data_socket_path(hub_dir.path());
    let hub_srv = DataSockServer::bind(&hub_sock, hub_ep.clone()).unwrap();

    // Barrier synchronizes 4 concurrent listeners racing to claim the exact same capability!
    let barrier = Arc::new(std::sync::Barrier::new(4));
    let mut handles = Vec::new();
    for _ in 0..4 {
        let p = hub_sock.clone();
        let b = Arc::clone(&barrier);
        handles.push(tokio::task::spawn_blocking(move || {
            let mut s = StdUnixStream::connect(&p).unwrap();
            s.set_read_timeout(Some(TEST_TIMEOUT)).unwrap();
            b.wait();
            s.write_all(
                br#"{"op":"listen","capability":"stage.race/v1","modes":["reliable_stream"],"paired_control":false}"#,
            )
            .unwrap();
            s.write_all(b"\n").unwrap();
            let mut line = Vec::new();
            let mut byte = [0u8; 1];
            loop {
                match s.read(&mut byte) {
                    Ok(0) => panic!("listen socket dropped silently without JSON reply!"),
                    Ok(_) if byte[0] == b'\n' => break,
                    Ok(_) => line.push(byte[0]),
                    Err(e) => panic!("read listen reply error: {e}"),
                }
            }
            let reply: serde_json::Value = serde_json::from_slice(&line).unwrap();
            (reply, s)
        }));
    }

    let mut wins = 0usize;
    let mut refusals = 0usize;
    let mut kept = Vec::new();
    for h in handles {
        let (reply, sock) = tokio::time::timeout(TEST_TIMEOUT, h)
            .await
            .unwrap()
            .unwrap();
        if reply["ok"] == true {
            wins += 1;
            kept.push(sock);
        } else {
            assert_eq!(reply["ok"], false, "{reply}");
            assert_eq!(reply["code"], STREAM_ERR_REFUSED, "{reply}");
            refusals += 1;
        }
    }
    assert_eq!(wins, 1, "exactly one listener should win");
    assert_eq!(
        refusals, 3,
        "every losing listener must get JSON refused reply"
    );
    drop(kept);

    hub_srv.shutdown().await;
    hub_ep.shutdown().await;
}

// ---------------------------------------------------------------------------
// Opus review fixes: I1, M3, I3, I5, I6, I13, I14, I15, I16, M1, M5
// ---------------------------------------------------------------------------

#[tokio::test]
async fn i1_target_bridge_post_fin_non_client_closed_stop_sending_exits_cleanly() {
    for stop_code in [0u32, ERR_BRIDGE_ERROR, ERR_SHUTDOWN] {
        let (_d1, srv_id) = make_identity("hub");
        let (_d2, cli_id) = make_identity("workstation");
        let (cli_ep, srv_ep, cli_conn, srv_conn) = setup_raw_quic_pair(&cli_id, &srv_id).await;

        // Establish stream with 1 byte + caller SHUT_WR (`finish`) BEFORE `accept_bi`
        // (quinn streams are lazy until the first frame is sent), while Target's
        // local service (`termd_app`) stays completely open (`!local_rd_eof`).
        let (mut c_send, mut c_recv) = cli_conn.open_bi().await.unwrap();
        c_send.write_all(b"HI").await.unwrap();
        c_send.finish().unwrap();
        let (s_send, s_recv) = tokio::time::timeout(TEST_TIMEOUT, srv_conn.accept_bi())
            .await
            .unwrap()
            .unwrap();

        let (termd_app, termd_bridge) = UnixStream::pair().unwrap();
        // `cancel = None` so any missing exit arm would panic `select!` or hang!
        let target_task = tokio::spawn(async move {
            bridge_stream(
                BridgeRole::Target,
                termd_bridge,
                s_send,
                s_recv,
                Vec::new(),
                Vec::new(),
                None,
            )
            .await
        });

        // Confirm Target delivered `"HI"` + `SHUT_WR` (`remote_fin && local_wr_closed`).
        assert_eq!(read_to_eof_tokio_unix(&termd_app).await, b"HI");

        // Now caller sends non-1 `STOP_SENDING` (0, 2, or 4) while `termd_app` stays open.
        if stop_code == 0 {
            drop(c_recv);
        } else {
            let _ = c_recv.stop(quinn::VarInt::from_u32(stop_code));
        }

        let outcome = tokio::time::timeout(TEST_TIMEOUT, target_task)
            .await
            .unwrap_or_else(|_| panic!("target bridge parked forever on stop({stop_code})"))
            .unwrap();
        assert_eq!(
            outcome.reason,
            BridgeExitReason::RemoteReset,
            "stop_code={stop_code}"
        );

        drop(termd_app);
        drop(c_send);
        cli_ep.close(quinn::VarInt::from_u32(0), b"done");
        srv_ep.close(quinn::VarInt::from_u32(0), b"done");
    }
}

#[tokio::test]
async fn m3_caller_row4_full_close_resets_without_preceding_fin() {
    let (_d1, srv_id) = make_identity("hub");
    let (_d2, cli_id) = make_identity("workstation");
    let (cli_ep, srv_ep, cli_conn, srv_conn) = setup_raw_quic_pair(&cli_id, &srv_id).await;

    let (mut c_send, c_recv) = cli_conn.open_bi().await.unwrap();
    c_send.write_all(b"HI").await.unwrap();
    let (s_send, s_recv) = tokio::time::timeout(TEST_TIMEOUT, srv_conn.accept_bi())
        .await
        .unwrap()
        .unwrap();

    let (viewer_app, viewer_bridge) = UnixStream::pair().unwrap();
    let (termd_app, termd_bridge) = UnixStream::pair().unwrap();

    let caller_task = tokio::spawn(async move {
        bridge_stream(
            BridgeRole::Caller,
            viewer_bridge,
            c_send,
            c_recv,
            Vec::new(),
            Vec::new(),
            None,
        )
        .await
    });
    let target_task = tokio::spawn(async move {
        bridge_stream(
            BridgeRole::Target,
            termd_bridge,
            s_send,
            s_recv,
            Vec::new(),
            Vec::new(),
            None,
        )
        .await
    });

    // Establish stream so Target is actively reading from QUIC (`"HI"` + `"PING"`).
    write_all_tokio_unix(&viewer_app, b"PING").await;
    let mut got = [0u8; 6];
    let mut got_off = 0usize;
    while got_off < 6 {
        termd_app.readable().await.unwrap();
        match termd_app.try_read(&mut got[got_off..]) {
            Ok(n) => got_off += n,
            Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => continue,
            Err(e) => panic!("{e}"),
        }
    }
    assert_eq!(&got, b"HIPING");

    // Viewer does a FULL close (not SHUT_WR) while Target has NOT sent FIN.
    drop(viewer_app);

    let (caller_out, target_out) = tokio::time::timeout(TEST_TIMEOUT, async {
        tokio::join!(caller_task, target_task)
    })
    .await
    .unwrap();
    let caller_out = caller_out.unwrap();
    let target_out = target_out.unwrap();
    assert_eq!(caller_out.reason, BridgeExitReason::ClientClosed);
    // Because Row 4 calls `reset()` directly without `finish()`, Target MUST observe
    // `RemoteReset` (not graceful `Eof`!).
    assert_eq!(target_out.reason, BridgeExitReason::RemoteReset);

    drop(termd_app);
    cli_ep.close(quinn::VarInt::from_u32(0), b"done");
    srv_ep.close(quinn::VarInt::from_u32(0), b"done");
}

#[tokio::test]
async fn i3_private_accept_loop_emfile_pauses_without_spinning() {
    use crate::dp::ipc::run_private_accept_loop_with_hooks;

    let (shut_tx, shut_rx) = watch::channel(false);
    let accept_calls = Arc::new(AtomicUsize::new(0));
    let drain_calls = Arc::new(AtomicUsize::new(0));
    let active_guard_slot = Arc::new(std::sync::Mutex::new(None));
    let guard_ready = Arc::new(tokio::sync::Notify::new());
    let emfile_hit = Arc::new(tokio::sync::Notify::new());

    let accept_calls_cl = Arc::clone(&accept_calls);
    let drain_calls_cl = Arc::clone(&drain_calls);
    let guard_slot_cl = Arc::clone(&active_guard_slot);
    let guard_ready_cl = Arc::clone(&guard_ready);
    let emfile_hit_cl = Arc::clone(&emfile_hit);

    let _dir = TempDir::new().unwrap();
    let dummy_sock_path = _dir.path().join("s.sock");
    let std_l = std::os::unix::net::UnixListener::bind(&dummy_sock_path).unwrap();
    std_l.set_nonblocking(true).unwrap();
    let tokio_l = tokio::net::UnixListener::from_std(std_l).unwrap();
    let c1 = std::os::unix::net::UnixStream::connect(&dummy_sock_path).unwrap();
    let (_, sample_addr) = tokio_l.accept().await.unwrap();
    drop(c1);
    drop(tokio_l);

    let loop_task = tokio::spawn(async move {
        run_private_accept_loop_with_hooks(
            "test.sock",
            shut_rx,
            move || {
                let n = accept_calls_cl.fetch_add(1, Ordering::SeqCst);
                let addr = sample_addr.clone();
                let hit = Arc::clone(&emfile_hit_cl);
                async move {
                    if n == 0 {
                        Ok(((), addr))
                    } else {
                        hit.notify_one();
                        Err(std::io::Error::from_raw_os_error(libc::EMFILE))
                    }
                }
            },
            move || {
                drain_calls_cl.fetch_add(1, Ordering::SeqCst);
                true
            },
            || None, // No reserve FD available: must pause on active conn / backoff, NEVER spin.
            Duration::from_secs(30),
            move |_, guard| {
                *guard_slot_cl.lock().unwrap() = Some(guard);
                guard_ready_cl.notify_one();
            },
        )
        .await;
    });

    // Wait for conn #0 to be accepted and conn #1 to hit EMFILE.
    tokio::time::timeout(TEST_TIMEOUT, guard_ready.notified())
        .await
        .unwrap();
    tokio::time::timeout(TEST_TIMEOUT, emfile_hit.notified())
        .await
        .unwrap();
    tokio::task::yield_now().await;
    tokio::task::yield_now().await;

    // Loop MUST be paused waiting for active conn drop (NOT busy-spinning!).
    assert_eq!(
        accept_calls.load(Ordering::SeqCst),
        2,
        "accept loop busy-spun under EMFILE!"
    );

    // Dropping the active connection wakes the loop immediately for one retry,
    // which hits EMFILE again with active==0 and pauses on backoff (still no spin).
    let woke = emfile_hit.notified();
    tokio::pin!(woke);
    woke.as_mut().enable();
    active_guard_slot.lock().unwrap().take();
    tokio::time::timeout(TEST_TIMEOUT, woke).await.unwrap();
    tokio::task::yield_now().await;
    assert_eq!(
        accept_calls.load(Ordering::SeqCst),
        3,
        "accept loop must resume once on conn close and then pause"
    );

    // Shutdown wakes and terminates cleanly even while paused in EMFILE backoff.
    let _ = shut_tx.send(true);
    tokio::time::timeout(TEST_TIMEOUT, loop_task)
        .await
        .expect("accept loop failed to shut down during EMFILE pause")
        .unwrap();
    assert_eq!(drain_calls.load(Ordering::SeqCst), 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn i5_concurrent_target_resolves_and_preamble_timeout_preserves_udp_health() {
    let (hub_dir, hub_id) = make_identity("hub");
    let (_d2, ws_id) = make_identity("workstation");

    let mut hub_cfg = DpConfig::hub("127.0.0.1:0".parse().unwrap());
    hub_cfg.resolve_timeout = Duration::from_secs(5);
    let hub_ep = DpEndpoint::bind(&hub_id, trust_of(&[&ws_id]), hub_cfg).unwrap();
    let hub_addr = hub_ep.local_addr().unwrap().to_string();

    let mut ws_cfg = DpConfig::leaf();
    ws_cfg.connect_timeout = Duration::from_millis(200);
    let ws_ep = DpEndpoint::bind(&ws_id, trust_of(&[&hub_id]), ws_cfg).unwrap();

    // Part A: Run real `DpIpcServer` + `DpIpcClient::run_target_resolver_loop` where
    // `termd/slow` blocks on a Condvar while `termd/fast` resolves immediately.
    let dp_sock = dp_socket_path(hub_dir.path());
    let ipc_srv = DpIpcServer::bind(&dp_sock, hub_ep.clone()).unwrap();

    let slow_started = Arc::new((std::sync::Mutex::new(false), std::sync::Condvar::new()));
    let slow_release = Arc::new((std::sync::Mutex::new(false), std::sync::Condvar::new()));
    struct ConcurrentTestResolver {
        slow_started: Arc<(std::sync::Mutex<bool>, std::sync::Condvar)>,
        slow_release: Arc<(std::sync::Mutex<bool>, std::sync::Condvar)>,
    }
    impl ServiceResolver for ConcurrentTestResolver {
        fn connect(
            &self,
            _caller: &str,
            service: &str,
        ) -> Result<ResolvedService, StreamDialError> {
            if service == "termd/slow" {
                {
                    let mut started = self.slow_started.0.lock().unwrap();
                    *started = true;
                    self.slow_started.1.notify_all();
                }
                let mut rel = self.slow_release.0.lock().unwrap();
                while !*rel {
                    rel = self.slow_release.1.wait(rel).unwrap();
                }
            }
            let (a, mut b) = StdUnixStream::pair().unwrap();
            let tag = service.as_bytes().to_vec();
            std::thread::spawn(move || {
                let _ = b.write_all(&tag);
            });
            Ok(ResolvedService {
                stream: a,
                on_close: None,
            })
        }
    }

    let stop = Arc::new(AtomicBool::new(false));
    let reg_sock = DpIpcClient::connect_target_resolver(&dp_sock).unwrap();
    let res_arc: Arc<dyn ServiceResolver> = Arc::new(ConcurrentTestResolver {
        slow_started: Arc::clone(&slow_started),
        slow_release: Arc::clone(&slow_release),
    });
    let stop_cl = Arc::clone(&stop);
    let res_thread = std::thread::spawn(move || {
        let _ = DpIpcClient::run_target_resolver_loop(reg_sock, res_arc, stop_cl);
    });

    // Fire `termd/slow` first so its resolver thread is blocked in `connect()`.
    let ws_ep_slow = ws_ep.clone();
    let hub_addr_slow = hub_addr.clone();
    let slow_task = tokio::spawn(async move {
        ws_ep_slow
            .open_bi_stream("hub", "termd/slow", Some(&hub_addr_slow), None)
            .await
    });

    // Wait until `termd/slow` is definitely inside `connect()`.
    let started_cl = Arc::clone(&slow_started);
    tokio::task::spawn_blocking(move || {
        let mut g = started_cl.0.lock().unwrap();
        while !*g {
            g = started_cl.1.wait(g).unwrap();
        }
    })
    .await
    .unwrap();

    // Now dial `termd/fast` concurrently: MUST succeed immediately without waiting
    // on `termd/slow`!
    let fast_opened = ws_ep
        .open_bi_stream("hub", "termd/fast", Some(&hub_addr), None)
        .await
        .expect("termd/fast must NOT be blocked behind termd/slow");
    let (v_app, v_bridge) = UnixStream::pair().unwrap();
    let bridge = tokio::spawn(async move {
        let _g = fast_opened.guard;
        bridge_stream(
            BridgeRole::Caller,
            v_bridge,
            fast_opened.send,
            fast_opened.recv,
            Vec::new(),
            fast_opened.initial_from_peer,
            None,
        )
        .await
    });
    assert_eq!(read_to_eof_tokio_unix(&v_app).await, b"termd/fast");
    drop(v_app);
    let _ = bridge.await;

    // Part B: Meanwhile `termd/slow` timed out its 200ms preamble on caller -> MUST
    // return RemoteRejected(timeout) WITHOUT flagging `hub` as `udp_failed`!
    let slow_res = tokio::time::timeout(TEST_TIMEOUT, slow_task)
        .await
        .unwrap()
        .unwrap();
    match slow_res {
        Err(DpOpenError::RemoteRejected(reply)) => {
            assert_eq!(reply.code, STREAM_ERR_TIMEOUT, "{reply:?}");
        }
        Ok(_) => panic!("expected preamble timeout on blocked termd/slow"),
        Err(other) => panic!("expected RemoteRejected(timeout), got {other:?}"),
    }
    assert!(
        ws_ep.is_udp_failed("hub").is_none(),
        "preamble timeout on healthy QUIC peer MUST NOT flag udp_failed!"
    );
    assert_eq!(ws_ep.stats().fallback_zenoh_total, 0);

    // Release slow resolver thread cleanly and tear down.
    {
        let mut rel = slow_release.0.lock().unwrap();
        *rel = true;
        slow_release.1.notify_all();
    }
    stop.store(true, Ordering::SeqCst);
    ipc_srv.shutdown().await;
    tokio::time::timeout(
        TEST_TIMEOUT,
        tokio::task::spawn_blocking(move || {
            let _ = res_thread.join();
        }),
    )
    .await
    .unwrap()
    .unwrap();
    ws_ep.shutdown().await;
    hub_ep.shutdown().await;
}

#[tokio::test]
async fn i6_dial_peer_force_fresh_evicts_stale_conn_and_wakes_hub_waiter() {
    let (_d1, hub_id) = make_identity("hub");
    let (_d2, ws_id) = make_identity("workstation");

    let mut hub_cfg = DpConfig::hub("127.0.0.1:0".parse().unwrap());
    hub_cfg.connect_timeout = Duration::from_secs(2);
    let hub_ep = DpEndpoint::bind(&hub_id, trust_of(&[&ws_id]), hub_cfg).unwrap();
    let hub_addr = hub_ep.local_addr().unwrap().to_string();

    let mut ws_cfg = DpConfig::leaf();
    ws_cfg.connect_timeout = Duration::from_secs(2);
    let ws_ep = DpEndpoint::bind(&ws_id, trust_of(&[&hub_id]), ws_cfg).unwrap();
    ws_ep.set_resolver(Some(target_resolver_fn(|caller, _svc| async move {
        assert_eq!(caller, "hub");
        let (a, b) = UnixStream::pair().unwrap();
        tokio::spawn(async move {
            write_all_tokio_unix(&b, b"FRESH_OK").await;
        });
        Ok(ResolvedTarget {
            stream: a,
            on_close: None,
        })
    })));

    // 1. Leaf establishes an initial connection to hub and wait until hub has
    //    accepted and installed it before simulating silent hub close.
    ws_ep.dial_peer("hub", &hub_addr).await.unwrap();
    assert_eq!(ws_ep.stats().active_connections, 1);
    let wait_hub = tokio::time::timeout(TEST_TIMEOUT, async {
        while hub_ep.stats().active_connections == 0 {
            tokio::task::yield_now().await;
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await;
    assert!(wait_hub.is_ok(), "hub never accepted initial conn");

    // 2. Simulate silent hub idle-close (hub evicts/closes its conn via wake reset;
    //    even while leaf still holds the old PeerConn in `peers`, `dial_peer` on
    //    nudge MUST dial fresh rather than returning `Reused`!).
    hub_ep.on_probe_event(PROBE_REASON_WAKE);
    assert_eq!(hub_ep.stats().active_connections, 0);

    let nudged = Arc::new(AtomicUsize::new(0));
    let nudged_cl = Arc::clone(&nudged);
    let ws_for_nudge = ws_ep.clone();
    let hub_addr_cl = hub_addr.clone();
    hub_ep.set_nudge_sender(Some(nudge_sender_fn(move |leaf_host| {
        let nudged_cl = Arc::clone(&nudged_cl);
        let ws_for_nudge = ws_for_nudge.clone();
        let hub_addr_cl = hub_addr_cl.clone();
        async move {
            assert_eq!(leaf_host, "workstation");
            nudged_cl.fetch_add(1, Ordering::SeqCst);
            ws_for_nudge.dial_peer("hub", &hub_addr_cl).await
        }
    })));

    let opened = hub_ep
        .open_bi_stream("workstation", "termd/agents", None, None)
        .await
        .expect("hub open after nudge with stale leaf conn must succeed");
    assert_eq!(nudged.load(Ordering::SeqCst), 1);
    let (v_app, v_bridge) = UnixStream::pair().unwrap();
    let bridge = tokio::spawn(async move {
        let _g = opened.guard;
        bridge_stream(
            BridgeRole::Caller,
            v_bridge,
            opened.send,
            opened.recv,
            Vec::new(),
            opened.initial_from_peer,
            None,
        )
        .await
    });
    assert_eq!(read_to_eof_tokio_unix(&v_app).await, b"FRESH_OK");
    drop(v_app);
    let _ = bridge.await;
    assert_eq!(hub_ep.stats().fallback_zenoh_total, 0);

    ws_ep.shutdown().await;
    hub_ep.shutdown().await;
}

#[test]
fn i14_outbox_outbound_reset_preserves_queued_inbound_stream_frames() {
    use std::io::Cursor;

    let mut outbox = DataFrameOutbox::new();
    let in_new = DataFrame::StreamNew(b"inbound-gop-1".to_vec());
    let in_append = DataFrame::StreamAppend(b"inbound-p-frame".to_vec());
    let out_reset = DataFrame::StreamReset {
        direction: ResetDirection::Outbound,
        error_code: 0x0042,
    };
    let in_reset = DataFrame::StreamReset {
        direction: ResetDirection::Inbound,
        error_code: ERR_SUPERSEDED,
    };

    // Push inbound StreamNew (sits in `active` at offset 0) + StreamAppend (in `pending_stream`).
    outbox.push(&in_new).unwrap();
    outbox.push(&in_append).unwrap();
    // Outbound-only reset (peer STOP_SENDING on our outbound uni) MUST NOT evict either!
    outbox.push(&out_reset).unwrap();
    assert_eq!(
        outbox.evicted_count(),
        0,
        "RESET_OUTBOUND must never evict inbound stream frames"
    );

    let mut wire = Vec::new();
    assert!(outbox.flush(&mut wire).unwrap());
    let mut cur = Cursor::new(wire);
    assert_eq!(read_data_frame(&mut cur).unwrap(), in_new);
    assert_eq!(read_data_frame(&mut cur).unwrap(), out_reset);
    assert_eq!(read_data_frame(&mut cur).unwrap(), in_append);

    // Inbound reset + outbound reset queued together must BOTH be preserved (neither clobbers!).
    let mut outbox2 = DataFrameOutbox::new();
    outbox2.push(&in_new).unwrap();
    outbox2.push(&in_reset).unwrap();
    outbox2.push(&out_reset).unwrap();
    let mut wire2 = Vec::new();
    assert!(outbox2.flush(&mut wire2).unwrap());
    let mut cur2 = Cursor::new(wire2);
    assert_eq!(read_data_frame(&mut cur2).unwrap(), in_reset);
    assert_eq!(read_data_frame(&mut cur2).unwrap(), out_reset);
}

#[test]
fn i15_and_i16_datagram_cap_clamping_and_send_window_stall_visibility() {
    // `I15`: every channel gets a mandatory TokenBucket, and u64::MAX clamps to HARD_MAX.
    assert_eq!(
        effective_datagram_max_bps("stage.media/v1", None),
        DEFAULT_DATAGRAM_MAX_BPS
    );
    assert_eq!(
        effective_datagram_max_bps("adhoc/demo/v1", None),
        DEFAULT_ADHOC_DATAGRAM_MAX_BPS
    );
    assert_eq!(
        effective_datagram_max_bps("stage.media/v1", Some(u64::MAX)),
        HARD_MAX_DATAGRAM_BPS
    );
    assert_eq!(
        effective_datagram_max_bps("stage.media/v1", Some(500_000)),
        500_000
    );

    // `I16`: bounded send_window defaults (512 KiB desktop, 256 KiB edge — well below quinn's 10 MiB).
    assert_eq!(DESKTOP_SEND_WINDOW, 512 * 1024);
    assert_eq!(EDGE_SEND_WINDOW, 256 * 1024);
    let mut cfg = DpConfig::leaf();
    assert!(cfg.build_transport_config().is_ok());
    cfg.edge_profile = true;
    assert!(cfg.build_transport_config().is_ok());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn m1_oversized_channel_reply_meta_rejected_before_fd_delivery() {
    use crate::dp::data_sock::{DataSockServer, data_socket_path};

    let (hub_dir, hub_id) = make_identity("hub");
    let (leaf_dir, leaf_id) = make_identity("workstation");

    let hub_ep = DpEndpoint::bind(
        &hub_id,
        trust_of(&[&leaf_id]),
        DpConfig::hub("127.0.0.1:0".parse().unwrap()),
    )
    .unwrap();
    let hub_udp = hub_ep.local_addr().unwrap().to_string();

    let leaf_ep = DpEndpoint::bind(&leaf_id, trust_of(&[&hub_id]), DpConfig::leaf()).unwrap();
    leaf_ep.set_peer_addr("hub", &hub_udp);

    let hub_sock = data_socket_path(hub_dir.path());
    let leaf_sock = data_socket_path(leaf_dir.path());
    let hub_srv = DataSockServer::bind(&hub_sock, hub_ep.clone()).unwrap();
    let leaf_srv = DataSockServer::bind(&leaf_sock, leaf_ep.clone()).unwrap();

    // Register a listener whose `meta` fits in the <= 4096 B listen request, but
    // pushes the final OK channel reply (which adds channel_id/mode/paired_control/
    // max_datagram_payload) over MAX_PREAMBLE_LINE (4096 B)!
    let mut listen_sock = StdUnixStream::connect(&hub_sock).unwrap();
    listen_sock.set_read_timeout(Some(TEST_TIMEOUT)).unwrap();
    let exact_meta = "m".repeat(3995);
    let listen_line = format!(
        "{{\"op\":\"listen\",\"capability\":\"s.m\",\"modes\":[\"latest_wins\"],\"paired_control\":true,\"meta\":\"{exact_meta}\"}}\n"
    );
    assert!(
        listen_line.len() <= MAX_PREAMBLE_LINE,
        "listen_line len {}",
        listen_line.len()
    );
    listen_sock.write_all(listen_line.as_bytes()).unwrap();
    let mut ack = [0u8; 256];
    let n = listen_sock.read(&mut ack).unwrap();
    let ack_val: serde_json::Value =
        serde_json::from_slice(ack[..n].split(|&b| b == b'\n').next().unwrap()).unwrap();
    assert_eq!(ack_val["ok"], true, "{ack_val}");

    // Caller dials `s.m` -> target must reject with `bad_request` BEFORE delivering FDs!
    let leaf_p = leaf_sock.clone();
    let reply = tokio::task::spawn_blocking(move || {
        let mut cli = StdUnixStream::connect(&leaf_p).unwrap();
        cli.set_read_timeout(Some(TEST_TIMEOUT)).unwrap();
        cli.write_all(
            b"{\"op\":\"open\",\"host\":\"hub\",\"capability\":\"s.m\",\"mode\":\"latest_wins\",\"paired_control\":true}\n",
        )
        .unwrap();
        let mut buf = [0u8; 4096];
        let n = cli.read(&mut buf).unwrap();
        serde_json::from_slice::<serde_json::Value>(
            buf[..n].split(|&b| b == b'\n').next().unwrap(),
        )
        .unwrap()
    })
    .await
    .unwrap();
    assert_eq!(reply["ok"], false, "{reply}");
    assert_eq!(reply["code"], STREAM_ERR_BAD_REQUEST, "{reply}");

    // Verify listener received ZERO FDs (non-blocking read returns WouldBlock).
    listen_sock.set_nonblocking(true).unwrap();
    let mut peek = [0u8; 64];
    assert_eq!(
        listen_sock.read(&mut peek).unwrap_err().kind(),
        std::io::ErrorKind::WouldBlock,
        "oversized reply MUST NOT deliver FDs to listener before failing!"
    );

    drop(listen_sock);
    leaf_srv.shutdown().await;
    hub_srv.shutdown().await;
    leaf_ep.shutdown().await;
    hub_ep.shutdown().await;
}

#[tokio::test]
async fn m5_oversized_stream_new_cancels_prior_outbound_uni_and_inbound_protocol_err_emits_reset() {
    let (_d1, srv_id) = make_identity("hub");
    let (_d2, cli_id) = make_identity("workstation");
    let (cli_ep, srv_ep, cli_conn, srv_conn) = setup_raw_quic_pair(&cli_id, &srv_id).await;

    let (pump_unix, mut app_std) = {
        let (a, b) = StdUnixStream::pair().unwrap();
        a.set_nonblocking(true).unwrap();
        (UnixStream::from_std(a).unwrap(), b)
    };
    let (inbound_tx, inbound_rx) = tokio::sync::mpsc::channel(16);
    let (ch_cancel_tx, ch_cancel_rx) = watch::channel(false);
    let (_ep_shut_tx, ep_shut_rx) = watch::channel(false);

    let pump_task = tokio::spawn(run_split_channel_data_fd_pump(
        SplitChannelPumpParams {
            channel_id: 1,
            capability: "stage.media/v1".to_string(),
            max_bandwidth_bps: None,
            max_msg_bytes: Some(16),
        },
        pump_unix,
        cli_conn.clone(),
        inbound_rx,
        ch_cancel_rx,
        ep_shut_rx,
    ));

    app_std.set_read_timeout(Some(TEST_TIMEOUT)).unwrap();
    app_std.set_write_timeout(Some(TEST_TIMEOUT)).unwrap();

    // 1. Open valid outbound uni-stream (`"OK1"` <= 16 B).
    write_data_frame(&mut app_std, &DataFrame::StreamNew(b"OK1".to_vec())).unwrap();
    let mut srv_uni_recv = tokio::time::timeout(TEST_TIMEOUT, srv_conn.accept_uni())
        .await
        .unwrap()
        .unwrap();
    let mut hdr = [0u8; 2 + 4 + 3];
    srv_uni_recv.read_exact(&mut hdr).await.unwrap();
    assert_eq!(&hdr[6..], b"OK1");

    // 2. Send oversized `StreamNew` (32 B > max_msg_bytes=16): MUST reset prior
    //    outbound uni-stream and emit `StreamReset(RESET_OUTBOUND, ERR_BRIDGE_ERROR)`.
    write_data_frame(&mut app_std, &DataFrame::StreamNew(vec![0xAA; 32])).unwrap();
    let mut tail = [0u8; 8];
    let err = tokio::time::timeout(TEST_TIMEOUT, srv_uni_recv.read(&mut tail))
        .await
        .unwrap()
        .expect_err("prior outbound uni must be reset on oversized StreamNew");
    assert_eq!(
        err,
        quinn::ReadError::Reset(quinn::VarInt::from_u32(ERR_SUPERSEDED))
    );

    let got_out_rst = tokio::task::spawn_blocking({
        let mut rd = app_std.try_clone().unwrap();
        move || loop {
            match read_data_frame(&mut rd).unwrap() {
                DataFrame::PathTelemetry(_) => continue,
                other => return other,
            }
        }
    })
    .await
    .unwrap();
    assert_eq!(
        got_out_rst,
        DataFrame::StreamReset {
            direction: ResetDirection::Outbound,
            error_code: ERR_BRIDGE_ERROR,
        }
    );

    // 3. Inject an inbound uni-stream that closes mid-length (ProtocolError) ->
    //    app MUST receive `StreamReset(RESET_INBOUND, ERR_BRIDGE_ERROR)`.
    let mut srv_bad_uni = srv_conn.open_uni().await.unwrap();
    srv_bad_uni.write_all(&[0x01, 0x02]).await.unwrap(); // truncated 4-byte length prefix
    srv_bad_uni.finish().unwrap();
    let cli_bad_recv = cli_conn.accept_uni().await.unwrap();
    inbound_tx
        .send(crate::dp::channel::ChannelInboundEvent::UniStream {
            uni_id: 1,
            recv: cli_bad_recv,
        })
        .await
        .unwrap();

    // Clone `app_std` (as in step 2) so the app end of `data_fd` stays open
    // until after explicit cancellation; moving the sole handle into
    // `spawn_blocking` drops it on the blocking thread as soon as the frame is
    // read, racing EOF-driven pump exit against `ch_cancel_tx.send(true)`.
    let got_in_rst = tokio::task::spawn_blocking({
        let mut rd = app_std.try_clone().unwrap();
        move || loop {
            match read_data_frame(&mut rd).unwrap() {
                DataFrame::PathTelemetry(_) => continue,
                other => return other,
            }
        }
    })
    .await
    .unwrap();
    assert_eq!(
        got_in_rst,
        DataFrame::StreamReset {
            direction: ResetDirection::Inbound,
            error_code: ERR_BRIDGE_ERROR,
        }
    );

    ch_cancel_tx.send(true).unwrap();
    let _ = tokio::time::timeout(TEST_TIMEOUT, pump_task).await.unwrap();
    drop(app_std);
    cli_ep.close(quinn::VarInt::from_u32(0), b"done");
    srv_ep.close(quinn::VarInt::from_u32(0), b"done");
}

// ---------------------------------------------------------------------------
// 8. Phase 2 Stage 2A + P2-1 + P2-2 Transport Fixes Verification
// ---------------------------------------------------------------------------

#[test]
fn p2_2_telemetry_tracker_factored_metrics_and_congested_semantics() {
    use std::time::Instant;

    use crate::dp::channel::TelemetryTracker;
    use crate::dp::data_frame::{
        FactoredPathMetrics, TELEMETRY_FLAG_CONGESTED, TELEMETRY_LEGACY_FLAGS_MASK,
    };

    let t0 = Instant::now();
    let mut tracker = TelemetryTracker::new();

    // 1. Opening a channel on an already-active QUIC connection with historical losses/CC
    //    must establish a clean baseline without falsely alarming CONGESTED on frame 0.
    let first = tracker
        .maybe_build(6_000, 128_000, 5_000, 42, 7, 1_200, 0, false, false, t0)
        .expect("initial snapshot emits");
    assert_eq!(first.flags & TELEMETRY_LEGACY_FLAGS_MASK, 0);
    assert!(!first.is_congested());
    assert_eq!(
        first.factored_metrics(),
        Some(FactoredPathMetrics {
            queue_delay_ms: 0,
            loss_permille: 0,
            cc_events_delta: 0,
        })
    );

    // 2. Queuing delay buildup (6 ms -> 24 ms) with 0 packet loss reports real queue_delay_ms = 18
    //    without falsely setting CONGESTED.
    let q_ev = tracker
        .maybe_build(
            24_000,
            128_000,
            5_100,
            42,
            7,
            1_200,
            0,
            false,
            false,
            t0 + Duration::from_millis(100),
        )
        .expect("routine 100ms snapshot emits");
    assert!(!q_ev.is_congested());
    assert_eq!(
        q_ev.factored_metrics(),
        Some(FactoredPathMetrics {
            queue_delay_ms: 18,
            loss_permille: 0,
            cc_events_delta: 0,
        })
    );

    // 3. Isolated single wireless packet drop (`delta_lost == 1`, `delta_cc == 0`) MUST NOT
    //    spuriously fire immediate CONGESTED — even on a small sub-100ms `delta_sent = 20` window
    //    where `1 / 20 = 50 permille >= 15`!
    assert!(
        tracker
            .maybe_build(
                8_000,
                128_000,
                5_120,
                43,
                7,
                1_200,
                0,
                false,
                false,
                t0 + Duration::from_millis(116),
            )
            .is_none(),
        "single isolated drop on small delta_sent must not fire immediate CONGESTED"
    );
    let minor_loss = tracker
        .maybe_build(
            8_000,
            128_000,
            5_300,
            43,
            7,
            1_200,
            0,
            false,
            false,
            t0 + Duration::from_millis(200),
        )
        .expect("routine emit after isolated single loss");
    assert!(!minor_loss.is_congested());
    assert_eq!(
        minor_loss.factored_metrics(),
        Some(FactoredPathMetrics {
            queue_delay_ms: 2,
            loss_permille: 5,
            cc_events_delta: 0,
        })
    );

    // 4. Elevated interval loss (2 / 100 = 20 permille >= 15 with delta_lost >= 2) fires immediately
    //    with CONGESTED.
    let elev_loss = tracker
        .maybe_build(
            16_000,
            96_000,
            5_400,
            45,
            7,
            1_200,
            0,
            false,
            false,
            t0 + Duration::from_millis(220),
        )
        .expect("elevated loss emits immediately");
    assert_ne!(elev_loss.flags & TELEMETRY_FLAG_CONGESTED, 0);
    assert_eq!(
        elev_loss.factored_metrics(),
        Some(FactoredPathMetrics {
            queue_delay_ms: 10,
            loss_permille: 20,
            cc_events_delta: 0,
        })
    );

    // 5. Real CC event delta fires immediately and packs cc_events_delta cleanly.
    let cc_ev = tracker
        .maybe_build(
            12_000,
            64_000,
            5_500,
            45,
            10,
            1_200,
            0,
            false,
            false,
            t0 + Duration::from_millis(230),
        )
        .expect("CC event emits immediately");
    assert!(cc_ev.is_congested());
    assert_eq!(
        cc_ev.factored_metrics(),
        Some(FactoredPathMetrics {
            queue_delay_ms: 6,
            loss_permille: 0,
            cc_events_delta: 3,
        })
    );

    // 6. Zero delta_sent division-by-zero safety: never panics and yields loss_permille == 0.
    let zero_sent = tracker
        .maybe_build(
            6_000,
            64_000,
            5_500,
            45,
            10,
            1_200,
            0,
            false,
            true,
            t0 + Duration::from_millis(240),
        )
        .expect("forced emit");
    assert!(!zero_sent.is_congested());
    assert_eq!(zero_sent.loss_permille(), Some(0));

    // 7. Rolling 10s min_rtt window adapts cleanly after a permanent route shift (> 20 s).
    let adapted = tracker
        .maybe_build(
            25_000,
            64_000,
            6_000,
            45,
            10,
            1_200,
            0,
            false,
            false,
            t0 + Duration::from_secs(25),
        )
        .expect("post-route-shift routine emit");
    assert_eq!(
        adapted.queue_delay_ms(),
        Some(0),
        "rolling min_rtt window must adapt after > 2 * MIN_RTT_WINDOW"
    );
}

#[test]
fn p2_1_policy_resolution_and_outbound_queue_fixes_evicted_or_true_bug() {
    use std::time::Instant;

    use crate::dp::channel::{
        MAX_PENDING_DATAGRAMS, OutboundDatagramQueue, datagram_policy_for_capability,
        is_sequential_rt_capability, telemetry_enabled_for_policy,
    };
    use crate::dp::config::DEFAULT_DATAGRAM_SEND_BUFFER;
    use crate::dp::data_frame::{
        DEFAULT_RT_DATAGRAM_FIFO_CAP, DEFAULT_RT_DATAGRAM_MAX_AGE, DatagramQueuePolicy,
    };

    // Capability -> policy + telemetry gating.
    assert!(is_sequential_rt_capability("stage.desk.rt/v1"));
    assert!(!is_sequential_rt_capability("stage.desk.screen/v1"));
    assert!(!is_sequential_rt_capability("stage.scene/v1"));
    assert!(!is_sequential_rt_capability("adhoc/a/b/v1"));

    let rt_policy = datagram_policy_for_capability("stage.desk.rt/v1");
    assert_eq!(
        rt_policy,
        DatagramQueuePolicy::BoundedFifo {
            cap: DEFAULT_RT_DATAGRAM_FIFO_CAP,
            max_age: DEFAULT_RT_DATAGRAM_MAX_AGE,
        }
    );
    assert!(!telemetry_enabled_for_policy(rt_policy));

    for cap in ["stage.scene/v1", "stage.desk.screen/v1", "adhoc/a/b/v1"] {
        let p = datagram_policy_for_capability(cap);
        assert_eq!(p, DatagramQueuePolicy::LatestWins);
        assert!(telemetry_enabled_for_policy(p));
    }

    // Compact 8 KiB QUIC datagram send buffer (down from 24 KiB = 607 ms of audio).
    assert_eq!(DEFAULT_DATAGRAM_SEND_BUFFER, 8 * 1024);

    // Counterfactual check for the `evicted || true` bug: non-evicting queue pushes MUST return
    // `false` so callers do not falsely flag `extra_congested`.
    let t0 = Instant::now();
    let mut lw_q = OutboundDatagramQueue::for_policy(DatagramQueuePolicy::LatestWins);
    for i in 0..MAX_PENDING_DATAGRAMS {
        assert!(
            !lw_q.push_at(vec![i as u8; 16], t0),
            "non-evicting push #{i} must not claim eviction"
        );
    }
    assert_eq!(lw_q.evicted_count(), 0);
    assert!(
        lw_q.push_at(vec![99u8; 16], t0),
        "push at capacity must evict oldest and return true"
    );
    assert_eq!(lw_q.evicted_count(), 1);
    assert_eq!(lw_q.front(), Some(&[1u8; 16][..]));

    // BoundedFifo outbound queue expires stale frames > max_age cleanly.
    let mut rt_q = OutboundDatagramQueue::for_policy(rt_policy);
    assert!(!rt_q.push_at(vec![1u8; 64], t0));
    assert!(!rt_q.push_at(vec![2u8; 64], t0 + Duration::from_millis(5)));
    assert_eq!(rt_q.expire_stale(t0 + Duration::from_millis(20)), 0);
    assert_eq!(rt_q.len(), 2);
    // At t0 + 27 ms, frame #1 (age 27ms > 25ms) expires while frame #2 (age 22ms) stays.
    assert_eq!(rt_q.expire_stale(t0 + Duration::from_millis(27)), 1);
    assert_eq!(rt_q.len(), 1);
    assert_eq!(rt_q.front(), Some(&[2u8; 64][..]));
    // Pushing at t0 + 35 ms expires frame #2 (age 30ms > 25ms) and returns true.
    assert!(rt_q.push_at(vec![3u8; 64], t0 + Duration::from_millis(35)));
    assert_eq!(rt_q.len(), 1);
    assert_eq!(rt_q.front(), Some(&[3u8; 64][..]));
}

#[tokio::test]
async fn stage_2a_bound_dp_udp_sockets_enlarge_rcvbuf_and_sndbuf() {
    use crate::dp::config::{DESKTOP_UDP_SOCKET_BUFFER, EDGE_UDP_SOCKET_BUFFER};

    // Baseline unconfigured UDP socket on this OS so the test verifies real enlargement.
    let baseline_sock = UdpSocket::bind("127.0.0.1:0").expect("bind baseline udp");
    let read_opt = |sock: &UdpSocket, opt: libc::c_int| -> usize {
        let mut val: libc::c_int = 0;
        let mut len = std::mem::size_of::<libc::c_int>() as libc::socklen_t;
        // SAFETY: valid open socket fd and valid out-params.
        let rc = unsafe {
            libc::getsockopt(
                sock.as_raw_fd(),
                libc::SOL_SOCKET,
                opt,
                (&raw mut val).cast(),
                &raw mut len,
            )
        };
        assert_eq!(rc, 0);
        val as usize
    };
    let base_rcv = read_opt(&baseline_sock, libc::SO_RCVBUF);
    let base_snd = read_opt(&baseline_sock, libc::SO_SNDBUF);
    drop(baseline_sock);

    let (_d1, hub_id) = make_identity("hub");
    let (_d2, leaf_id) = make_identity("workstation");

    let hub_cfg = DpConfig::hub("127.0.0.1:0".parse().unwrap());
    assert_eq!(hub_cfg.udp_socket_buffer_bytes(), DESKTOP_UDP_SOCKET_BUFFER);
    let hub_ep = DpEndpoint::bind(&hub_id, trust_of(&[&leaf_id]), hub_cfg).expect("bind hub");

    let leaf_cfg = DpConfig::leaf();
    assert_eq!(
        leaf_cfg.udp_socket_buffer_bytes(),
        DESKTOP_UDP_SOCKET_BUFFER
    );
    let leaf_ep = DpEndpoint::bind(&leaf_id, trust_of(&[&hub_id]), leaf_cfg).expect("bind leaf");

    let mut edge_cfg = DpConfig::leaf();
    edge_cfg.edge_profile = true;
    assert_eq!(edge_cfg.udp_socket_buffer_bytes(), EDGE_UDP_SOCKET_BUFFER);
    let edge_ep = DpEndpoint::bind(&leaf_id, trust_of(&[&hub_id]), edge_cfg).expect("bind edge");

    #[cfg(target_os = "linux")]
    let (want_rcv_min, want_snd_min) = {
        let read_sysctl = |path: &str| -> Option<usize> {
            std::fs::read_to_string(path).ok()?.trim().parse().ok()
        };
        let rmem_max = read_sysctl("/proc/sys/net/core/rmem_max")
            .unwrap_or(DESKTOP_UDP_SOCKET_BUFFER)
            .min(DESKTOP_UDP_SOCKET_BUFFER);
        let wmem_max = read_sysctl("/proc/sys/net/core/wmem_max")
            .unwrap_or(DESKTOP_UDP_SOCKET_BUFFER)
            .min(DESKTOP_UDP_SOCKET_BUFFER);
        // Linux doubles SO_RCVBUF/SO_SNDBUF in getsockopt.
        (rmem_max * 2, wmem_max * 2)
    };
    #[cfg(not(target_os = "linux"))]
    let (want_rcv_min, want_snd_min) = (512 * 1024, 512 * 1024);

    for (label, ep) in [("hub", &hub_ep), ("leaf", &leaf_ep)] {
        let (rcv, snd) = ep.udp_socket_buffers();
        let rcv = rcv.expect("SO_RCVBUF readback");
        let snd = snd.expect("SO_SNDBUF readback");
        assert!(
            rcv >= base_rcv && rcv >= want_rcv_min,
            "{label} SO_RCVBUF ({rcv}) should reach target floor ({want_rcv_min}, baseline {base_rcv})"
        );
        assert!(
            snd >= base_snd && snd >= want_snd_min,
            "{label} SO_SNDBUF ({snd}) should reach target floor ({want_snd_min}, baseline {base_snd})"
        );
    }

    // Rebinding a leaf socket on network change must also configure enlarged buffers.
    assert!(leaf_ep.rebind_on_network_change().unwrap());
    let (rebound_rcv, rebound_snd) = leaf_ep.udp_socket_buffers();
    assert!(rebound_rcv.unwrap() >= want_rcv_min);
    assert!(rebound_snd.unwrap() >= want_snd_min);

    // Edge profile socket succeeds cleanly without startup failure.
    let (edge_rcv, edge_snd) = edge_ep.udp_socket_buffers();
    assert!(edge_rcv.is_some());
    assert!(edge_snd.is_some());

    edge_ep.shutdown().await;
    leaf_ep.shutdown().await;
    hub_ep.shutdown().await;
}

#[tokio::test]
async fn p2_1_quic_loopback_rt_channel_preserves_32_datagrams_emits_zero_telemetry_and_cancels_under_backpressure()
 {
    use crate::dp::channel::{
        ChannelInboundEvent, SplitChannelPumpParams, run_split_channel_data_fd_pump,
    };

    let (_d1, hub_id) = make_identity("hub");
    let (_d2, ws_id) = make_identity("workstation");
    let (cli_ep, srv_ep, cli_conn, srv_conn) = setup_raw_quic_pair(&ws_id, &hub_id).await;

    // --- Part A: `stage.desk.rt/v1` preserves all 32 sequential datagrams & emits 0 PathTelemetry ---
    let (pump_fd, app_fd) = UnixStream::pair().unwrap();
    let (inbound_tx, inbound_rx) = mpsc::channel(64);
    let (ch_cancel_tx, ch_cancel_rx) = watch::channel(false);
    let (_ep_shut_tx, ep_shut_rx) = watch::channel(false);

    let pump_task = tokio::spawn(run_split_channel_data_fd_pump(
        SplitChannelPumpParams {
            channel_id: 11,
            capability: "stage.desk.rt/v1".into(),
            max_bandwidth_bps: None,
            max_msg_bytes: None,
        },
        pump_fd,
        cli_conn.clone(),
        inbound_rx,
        ch_cancel_rx,
        ep_shut_rx,
    ));

    let app_std = app_fd.into_std().unwrap();
    app_std.set_nonblocking(false).unwrap();
    app_std.set_read_timeout(Some(TEST_TIMEOUT)).unwrap();
    app_std.set_write_timeout(Some(TEST_TIMEOUT)).unwrap();

    // Send 32 sequential ~67 B audio-sized outbound datagrams through `data_fd -> QUIC`.
    let mut app_wr = app_std.try_clone().unwrap();
    let out_writer = tokio::task::spawn_blocking(move || {
        for seq in 0..32u8 {
            let mut pkt = vec![seq; 67];
            pkt[0] = seq;
            write_data_frame(&mut app_wr, &DataFrame::Datagram(pkt)).unwrap();
        }
    });

    let mut received_out = Vec::with_capacity(32);
    for _ in 0..32 {
        let dgram = tokio::time::timeout(TEST_TIMEOUT, srv_conn.read_datagram())
            .await
            .expect("outbound RT datagram timed out")
            .expect("read_datagram");
        assert!(dgram.len() == 2 + 67);
        assert_eq!(u16::from_le_bytes([dgram[0], dgram[1]]), 11);
        received_out.push(dgram[2]);
    }
    out_writer.await.unwrap();
    let want_seq: Vec<u8> = (0..32u8).collect();
    assert_eq!(received_out, want_seq);

    // Inject 32 sequential inbound datagrams back-to-back into `inbound_tx`.
    for seq in 0..32u8 {
        inbound_tx
            .send(ChannelInboundEvent::Datagram(vec![seq; 67]))
            .await
            .unwrap();
    }

    // Read all 32 inbound frames from `app_std` and assert ZERO unsolicited PathTelemetry frames!
    let app_std = tokio::task::spawn_blocking(move || {
        let mut rd = app_std;
        for seq in 0..32u8 {
            match read_data_frame(&mut rd).expect("read inbound RT datagram") {
                DataFrame::Datagram(p) => {
                    assert_eq!(p.len(), 67);
                    assert_eq!(p[0], seq);
                }
                DataFrame::PathTelemetry(t) => {
                    panic!(
                        "stage.desk.rt/v1 must emit 0 unsolicited PathTelemetry frames, got: {t:?}"
                    );
                }
                other => panic!("unexpected RT frame: {other:?}"),
            }
        }
        rd
    })
    .await
    .unwrap();

    // --- Part B: Fill kernel `data_fd` to `WouldBlock` + fill BoundedFifo -> cancel cleanly ---
    // Push large frames without reading `app_std` until the local Unix socket buffer hits WouldBlock
    // and the BoundedFifo fills; cancellation must still terminate `pump_task` with zero deadlock.
    let mut queued_full = false;
    for seq in 0..512u32 {
        let payload = vec![(seq & 0xFF) as u8; 4096];
        if inbound_tx
            .try_send(ChannelInboundEvent::Datagram(payload))
            .is_err()
        {
            queued_full = true;
            break;
        }
        // Yield periodically so the pump drains up to data_fd WouldBlock + BoundedFifo(32).
        if seq % 16 == 15 {
            tokio::task::yield_now().await;
        }
    }
    assert!(
        queued_full,
        "expected backpressure on inbound_tx once data_fd is WouldBlock and BoundedFifo is full"
    );

    ch_cancel_tx.send(true).unwrap();
    tokio::time::timeout(TEST_TIMEOUT, pump_task)
        .await
        .expect("RT pump deadlocked on cancel while BoundedFifo + data_fd were full!")
        .unwrap();
    drop(app_std);

    // --- Part C: Contrast with `stage.scene/v1` (`LatestWins`), which DOES emit factored PathTelemetry ---
    let (scene_pump_fd, scene_app_fd) = UnixStream::pair().unwrap();
    let (scene_in_tx, scene_in_rx) = mpsc::channel(16);
    let (scene_cancel_tx, scene_cancel_rx) = watch::channel(false);
    let (_scene_shut_tx, scene_shut_rx) = watch::channel(false);

    let scene_pump = tokio::spawn(run_split_channel_data_fd_pump(
        SplitChannelPumpParams {
            channel_id: 13,
            capability: "stage.scene/v1".into(),
            max_bandwidth_bps: None,
            max_msg_bytes: None,
        },
        scene_pump_fd,
        cli_conn.clone(),
        scene_in_rx,
        scene_cancel_rx,
        scene_shut_rx,
    ));

    let scene_std = scene_app_fd.into_std().unwrap();
    scene_std.set_nonblocking(false).unwrap();
    scene_std.set_read_timeout(Some(TEST_TIMEOUT)).unwrap();
    scene_std.set_write_timeout(Some(TEST_TIMEOUT)).unwrap();

    scene_in_tx
        .send(ChannelInboundEvent::Datagram(b"scene-state-1".to_vec()))
        .await
        .unwrap();

    let (scene_std, saw_dgram, saw_telem) = tokio::task::spawn_blocking(move || {
        let mut rd = scene_std;
        let mut saw_dgram = false;
        let mut saw_telem = None;
        for _ in 0..4 {
            match read_data_frame(&mut rd).expect("read scene frame") {
                DataFrame::Datagram(p) => {
                    assert_eq!(p, b"scene-state-1");
                    saw_dgram = true;
                }
                DataFrame::PathTelemetry(t) => {
                    saw_telem = Some(t);
                }
                other => panic!("unexpected scene frame: {other:?}"),
            }
            if saw_dgram && saw_telem.is_some() {
                break;
            }
        }
        (rd, saw_dgram, saw_telem)
    })
    .await
    .unwrap();

    assert!(saw_dgram, "scene:// channel must deliver datagram");
    let telem = saw_telem.expect("scene:// (LatestWins) must still emit M5 PathTelemetry");
    assert!(
        telem.has_factored_metrics(),
        "emitted PathTelemetry must pack P2-2 factored metrics"
    );
    assert!(
        !telem.is_congested(),
        "healthy scene:// datagram must not falsely flag CONGESTED"
    );

    scene_cancel_tx.send(true).unwrap();
    tokio::time::timeout(TEST_TIMEOUT, scene_pump)
        .await
        .expect("scene pump cancel")
        .unwrap();
    drop(scene_std);
    cli_ep.close(quinn::VarInt::from_u32(0), b"done");
    srv_ep.close(quinn::VarInt::from_u32(0), b"done");
}

// ---------------------------------------------------------------------------
// Live peer-trust reload (`DpEndpoint::reload_peers`)
// ---------------------------------------------------------------------------

/// Hub-side target that first writes the verified caller's name as one line,
/// then echoes every byte back until EOF.
fn caller_echo_resolver() -> Arc<dyn crate::dp::endpoint::TargetResolver> {
    target_resolver_fn(|caller, _svc| async move {
        use tokio::io::AsyncWriteExt;
        let (a, b) = UnixStream::pair().unwrap();
        tokio::spawn(async move {
            let (mut r, mut w) = b.into_split();
            if w.write_all(format!("{caller}\n").as_bytes()).await.is_ok() {
                let _ = tokio::io::copy(&mut r, &mut w).await;
            }
        });
        Ok(ResolvedTarget {
            stream: a,
            on_close: None,
        })
    })
}

fn bind_echo_hub(hub_id: &Identity, trusted: &[&Identity]) -> DpEndpoint {
    let hub_ep = DpEndpoint::bind(
        hub_id,
        trust_of(trusted),
        DpConfig::hub("127.0.0.1:0".parse().unwrap()),
    )
    .expect("bind hub");
    hub_ep.set_resolver(Some(caller_echo_resolver()));
    hub_ep
}

/// Opens a leaf -> hub echo stream and returns the viewer end plus the caller
/// name the hub verified for it.
async fn open_echo(leaf: &DpEndpoint, hub_addr: &str) -> (UnixStream, String) {
    let (viewer, sock) = UnixStream::pair().unwrap();
    let outcome = tokio::time::timeout(
        TEST_TIMEOUT,
        leaf.dial_and_bridge(
            DpDialParams::new("hub", "termd/echo")
                .with_peer_addr(hub_addr)
                .with_write_ok_reply(false),
            sock,
        ),
    )
    .await
    .expect("leaf->hub dial timeout");
    assert_eq!(outcome, DpDialOutcome::Connected);
    let caller = tokio::time::timeout(TEST_TIMEOUT, read_line_tokio_unix(&viewer))
        .await
        .expect("caller line timeout");
    (viewer, caller)
}

async fn assert_echo(viewer: &UnixStream, msg: &str) {
    write_all_tokio_unix(viewer, format!("{msg}\n").as_bytes()).await;
    let got = tokio::time::timeout(TEST_TIMEOUT, read_line_tokio_unix(viewer))
        .await
        .expect("echo timeout");
    assert_eq!(got, msg);
}

/// Asserts a leaf -> hub open is refused at the QUIC layer (the hub no longer
/// trusts the leaf's certificate). The leaf's UDP-failed mark is cleared first,
/// as the Zenoh link-up does in production, so the dial is really attempted.
async fn assert_dial_refused(leaf: &DpEndpoint, hub_addr: &str) {
    leaf.on_peer_link_up("hub");
    let (_viewer, sock) = UnixStream::pair().unwrap();
    let outcome = tokio::time::timeout(
        TEST_TIMEOUT,
        leaf.dial_and_bridge(
            DpDialParams::new("hub", "termd/echo")
                .with_peer_addr(hub_addr)
                .with_write_ok_reply(false),
            sock,
        ),
    )
    .await
    .expect("refused dial timeout");
    assert!(
        matches!(outcome, DpDialOutcome::FallbackZenoh { .. }),
        "an untrusted leaf must not get a data plane stream, got {outcome:?}"
    );
}

#[tokio::test]
async fn reload_peers_live_add_trusts_new_peer_without_rebinding() {
    let (_dh, hub_id) = make_identity("hub");
    let (_da, a_id) = make_identity("ws-a");
    let (_db, b_id) = make_identity("ws-b");

    let hub_ep = bind_echo_hub(&hub_id, &[&a_id]);
    let hub_sock = hub_ep.local_addr().unwrap();

    // A leaf learns its hub live: it trusts only bundles with a url, and its
    // dial address comes from the bundle url on the data plane port.
    let leaf_b =
        DpEndpoint::bind(&b_id, PeerTrustTable::new(), DpConfig::leaf()).expect("bind leaf b");
    assert!(leaf_b.peer_addr_for("hub").is_none());
    let hub_bundle = hub_id.public_bundle("tls://127.0.0.1:7422");
    let r = leaf_b
        .reload_peers(&[hub_bundle, a_id.public_bundle("")], hub_sock.port())
        .expect("leaf reload");
    assert_eq!(
        r,
        DpReload {
            trusted: vec!["hub".to_string()],
            closed: 0
        }
    );
    let hub_addr = leaf_b.peer_addr_for("hub").expect("hub dial addr");
    assert_eq!(hub_addr, format!("127.0.0.1:{}", hub_sock.port()));

    // The hub doesn't trust ws-b yet.
    assert_dial_refused(&leaf_b, &hub_addr).await;

    // Live add on the hub: the same endpoint (same socket) admits ws-b.
    let r = hub_ep
        .reload_peers(
            &[a_id.public_bundle(""), b_id.public_bundle("")],
            DEFAULT_DP_PORT,
        )
        .expect("hub reload");
    assert_eq!(r.trusted, vec!["ws-a".to_string(), "ws-b".to_string()]);
    assert_eq!(r.closed, 0);
    assert_eq!(hub_ep.local_addr().unwrap(), hub_sock);

    leaf_b.on_peer_link_up("hub");
    let (viewer, caller) = open_echo(&leaf_b, &hub_addr).await;
    assert_eq!(caller, "ws-b");
    assert_echo(&viewer, "hello after live add").await;

    drop(viewer);
    leaf_b.shutdown().await;
    hub_ep.shutdown().await;
}

#[tokio::test]
async fn reload_peers_untrust_aborts_stream_refuses_reconnect_and_spares_others() {
    let (_dh, hub_id) = make_identity("hub");
    let (_da, a_id) = make_identity("ws-a");
    let (_dc, c_id) = make_identity("ws-c");

    let hub_ep = bind_echo_hub(&hub_id, &[&a_id, &c_id]);
    let hub_addr = hub_ep.local_addr().unwrap().to_string();
    let leaf_a = DpEndpoint::bind(&a_id, trust_of(&[&hub_id]), DpConfig::leaf()).unwrap();
    let leaf_c = DpEndpoint::bind(&c_id, trust_of(&[&hub_id]), DpConfig::leaf()).unwrap();

    let (viewer_a, caller_a) = open_echo(&leaf_a, &hub_addr).await;
    let (viewer_c, caller_c) = open_echo(&leaf_c, &hub_addr).await;
    assert_eq!((caller_a.as_str(), caller_c.as_str()), ("ws-a", "ws-c"));
    assert_echo(&viewer_a, "a-before").await;
    assert_echo(&viewer_c, "c-before").await;
    assert_eq!(hub_ep.stats().active_connections, 2);

    // A bad bundle set is refused whole: nothing changes, nothing closes.
    let mut bad = c_id.public_bundle("");
    bad.cert_sha = "not-hex".to_string();
    assert!(
        hub_ep
            .reload_peers(&[a_id.public_bundle(""), bad.clone()], DEFAULT_DP_PORT)
            .is_err()
    );
    assert!(hub_ep.check_peers(&[bad]).is_err());
    let mut dup = c_id.public_bundle("");
    dup.cert_sha = a_id.cert_sha.clone();
    assert!(
        hub_ep.check_peers(&[a_id.public_bundle(""), dup]).is_err(),
        "two hosts sharing one key must be refused"
    );
    assert_eq!(hub_ep.trust_table().hosts(), vec!["ws-a", "ws-c"]);
    assert_echo(&viewer_a, "a-after-bad-reload").await;

    // Untrust ws-a live.
    let opened_before = hub_ep.stats().streams_opened_total;
    let r = hub_ep
        .reload_peers(&[c_id.public_bundle("")], DEFAULT_DP_PORT)
        .expect("hub reload");
    assert_eq!(
        r,
        DpReload {
            trusted: vec!["ws-c".to_string()],
            closed: 1
        }
    );

    // ws-a's in-flight stream is aborted...
    tokio::time::timeout(TEST_TIMEOUT, read_to_eof_tokio_unix(&viewer_a))
        .await
        .expect("revoked peer's stream must end");
    // ...ws-c's connection and stream carry on untouched.
    assert_echo(&viewer_c, "c-after-untrust").await;
    assert_eq!(hub_ep.stats().active_connections, 1);
    assert_eq!(hub_ep.stats().streams_opened_total, opened_before);

    // And ws-a can't come back.
    assert_dial_refused(&leaf_a, &hub_addr).await;
    assert_echo(&viewer_c, "c-after-refused-reconnect").await;

    drop(viewer_a);
    drop(viewer_c);
    leaf_a.shutdown().await;
    leaf_c.shutdown().await;
    hub_ep.shutdown().await;
}

/// A revoked client must not get back in by resuming a TLS session: the
/// server keeps no session cache and issues no tickets, so a reconnect after
/// the trust change runs a full handshake, whose client-certificate check
/// refuses it. The QUIC handshake itself must fail, not only the admission
/// close that follows a completed one.
#[tokio::test]
async fn revoked_client_cannot_resume_a_tls_session() {
    let (_dh, hub_id) = make_identity("hub");
    let (_da, a_id) = make_identity("ws-a");

    let srv_trust = trust_of(&[&a_id]);
    let srv_cfg = DpConfig::hub("127.0.0.1:0".parse().unwrap())
        .build_server_config(&hub_id, srv_trust.clone())
        .expect("server config");
    let srv_ep = quinn::Endpoint::server(srv_cfg, "127.0.0.1:0".parse().unwrap()).unwrap();
    let srv_addr = srv_ep.local_addr().unwrap();
    // One client endpoint, one client config: whatever tickets the first
    // connection delivered are in its resumption store for the second. The
    // attacker brings its own client, one that keeps and offers tickets (the
    // crate's own has resumption off, which would hide a server that still
    // issues them).
    let mut cli_ep = quinn::Endpoint::client("127.0.0.1:0".parse().unwrap()).unwrap();
    let mut keeps_tickets =
        crate::dp::tls::build_client_tls_config(&a_id, trust_of(&[&hub_id])).unwrap();
    keeps_tickets.resumption = rustls::client::Resumption::in_memory_sessions(256);
    cli_ep.set_default_client_config(quinn::ClientConfig::new(Arc::new(
        quinn::crypto::rustls::QuicClientConfig::try_from(keeps_tickets).unwrap(),
    )));

    // A real exchange, so post-handshake records (session tickets, if any
    // were sent) have reached the client before it reconnects.
    let srv_side = async {
        let conn = srv_ep
            .accept()
            .await
            .unwrap()
            .await
            .expect("server handshake");
        let (mut send, mut recv) = conn.accept_bi().await.unwrap();
        let got = recv.read_to_end(64).await.unwrap();
        send.write_all(&got).await.unwrap();
        send.finish().unwrap();
        conn
    };
    let cli_side = async {
        let conn = cli_ep
            .connect(srv_addr, &sni_for_host(&hub_id.host))
            .unwrap()
            .await
            .expect("client handshake");
        let (mut send, mut recv) = conn.open_bi().await.unwrap();
        send.write_all(b"ping").await.unwrap();
        send.finish().unwrap();
        assert_eq!(recv.read_to_end(64).await.unwrap(), b"ping");
        conn
    };
    let (srv_conn, cli_conn) =
        tokio::time::timeout(TEST_TIMEOUT, async { tokio::join!(srv_side, cli_side) })
            .await
            .expect("first exchange timeout");
    cli_conn.close(0u32.into(), b"done");
    srv_conn.close(0u32.into(), b"done");

    // Revoke ws-a on the server, then reconnect from the same client endpoint.
    srv_trust.replace_peers(&[]).unwrap();
    let srv_again = async {
        match srv_ep.accept().await {
            Some(incoming) => incoming.await.map(|_| ()),
            None => panic!("server endpoint closed"),
        }
    };
    // In TLS 1.3 the client's side of the handshake is done once it sends
    // its certificate, before the server checks it, so the client may see
    // the connection come up and then be closed with the server's TLS alert.
    // What it must never see is an established session that ends any other
    // way (a resumed session would end with the server's application close).
    let cli_again = async {
        let err = match cli_ep
            .connect(srv_addr, &sni_for_host(&hub_id.host))
            .unwrap()
            .await
        {
            Err(e) => e,
            Ok(conn) => conn.closed().await,
        };
        match &err {
            quinn::ConnectionError::ConnectionClosed(c) => {
                let code = u64::from(c.error_code);
                (0x100..=0x1ff).contains(&code)
            }
            _ => false,
        }
        .then_some(())
        .ok_or(err)
    };
    let (srv_res, cli_res) =
        tokio::time::timeout(TEST_TIMEOUT, async { tokio::join!(srv_again, cli_again) })
            .await
            .expect("reconnect timeout");
    assert!(
        srv_res.is_err(),
        "the server must refuse the revoked client's handshake (resumed session?)"
    );
    if let Err(e) = cli_res {
        panic!("the revoked client's handshake must end in a TLS alert, got {e:?}");
    }

    cli_ep.close(0u32.into(), b"");
    srv_ep.close(0u32.into(), b"");
}

#[tokio::test]
async fn reload_peers_untrust_releases_pending_hub_to_leaf_waiter() {
    let (_dh, hub_id) = make_identity("hub");
    let (_da, a_id) = make_identity("ws-a");

    // A connect timeout far past TEST_TIMEOUT: the open below can only return
    // in time because the reload dropped its inbound waiter.
    let mut cfg = DpConfig::hub("127.0.0.1:0".parse().unwrap());
    cfg.connect_timeout = Duration::from_secs(600);
    let hub_ep = DpEndpoint::bind(&hub_id, trust_of(&[&a_id]), cfg).unwrap();

    // The nudge reaches nobody: the leaf never dials back.
    let (nudged_tx, mut nudged_rx) = mpsc::unbounded_channel::<String>();
    hub_ep.set_nudge_sender(Some(nudge_sender_fn(move |leaf| {
        let tx = nudged_tx.clone();
        async move {
            tx.send(leaf).map_err(|e| anyhow::anyhow!("{e}"))?;
            Ok(())
        }
    })));

    let hub_for_open = hub_ep.clone();
    let open = tokio::spawn(async move {
        let (_viewer, sock) = UnixStream::pair().unwrap();
        hub_for_open
            .dial_and_bridge(
                DpDialParams::new("ws-a", "termd/leaf-ns").with_write_ok_reply(false),
                sock,
            )
            .await
    });
    // The waiter is registered before the nudge goes out.
    let nudged = tokio::time::timeout(TEST_TIMEOUT, nudged_rx.recv())
        .await
        .expect("nudge timeout");
    assert_eq!(nudged.as_deref(), Some("ws-a"));

    let r = hub_ep.reload_peers(&[], DEFAULT_DP_PORT).expect("reload");
    assert_eq!(r, DpReload::default());

    let outcome = tokio::time::timeout(TEST_TIMEOUT, open)
        .await
        .expect("reload must release the pending waiter")
        .unwrap();
    match outcome {
        DpDialOutcome::RemoteRejected(reply) => {
            assert_eq!(
                reply.code,
                crate::contract::STREAM_ERR_NO_HOST,
                "reply: {reply:?}"
            );
        }
        other => panic!("expected RemoteRejected(no_host) on untrust, got {other:?}"),
    }
    let st = hub_ep.stats();
    assert!(
        st.udp_failed_peers.is_empty(),
        "revoked peer must not pollute udp_failed_peers: {st:?}"
    );
    assert_eq!(
        st.fallback_zenoh_total, 0,
        "revoked peer must not trigger Zenoh fallback: {st:?}"
    );
    hub_ep.shutdown().await;
}

/// A UDP-failed mark made against a peer's old key or address says nothing
/// about the fixed one: a reload that changes either drops the mark, and one
/// that changes neither keeps it.
#[tokio::test]
async fn reload_peers_drops_udp_failed_marks_of_changed_peers_only() {
    let (_dh, hub_id) = make_identity("hub");
    let (_dh2, hub_rekeyed) = make_identity("hub");
    let (_dr, relay_id) = make_identity("relay");
    let (_dl, leaf_id) = make_identity("ws");

    // Nothing answers here, so every dial fails and marks its host.
    let blackhole = UdpSocket::bind("127.0.0.1:0").expect("bind blackhole udp");
    let port = blackhole.local_addr().unwrap().port();
    let mut cfg = DpConfig::leaf();
    cfg.connect_timeout = Duration::from_millis(120);
    let leaf = DpEndpoint::bind(&leaf_id, PeerTrustTable::new(), cfg).unwrap();

    let mark = |host: &'static str| {
        let leaf = leaf.clone();
        async move {
            let addr = leaf.peer_addr_for(host).expect("dial addr");
            let (_viewer, sock) = UnixStream::pair().unwrap();
            let outcome = leaf
                .dial_and_bridge(
                    DpDialParams::new(host, "termd/agents").with_peer_addr(&addr),
                    sock,
                )
                .await;
            assert!(matches!(outcome, DpDialOutcome::FallbackZenoh { .. }));
            assert!(leaf.is_udp_failed(host).is_some(), "{host} must be marked");
        }
    };
    let marked = |host: &str| leaf.is_udp_failed(host).is_some();

    let relay = relay_id.public_bundle("tls://127.0.0.2:7422");
    let hub = hub_id.public_bundle("tls://127.0.0.1:7422");
    leaf.reload_peers(&[hub.clone(), relay.clone()], port)
        .unwrap();
    mark("hub").await;
    mark("relay").await;

    // Same set again: both marks stay.
    leaf.reload_peers(&[hub, relay.clone()], port).unwrap();
    assert!(marked("hub") && marked("relay"));

    // The hub's url changes: its mark goes, the relay's stays.
    let hub_moved = hub_id.public_bundle("tls://127.0.0.3:7422");
    leaf.reload_peers(&[hub_moved, relay.clone()], port)
        .unwrap();
    assert!(!marked("hub"), "a moved hub's stale mark must be dropped");
    assert!(marked("relay"));

    // The hub is re-keyed at the same url: its fresh mark goes too.
    mark("hub").await;
    let hub_new_key = hub_rekeyed.public_bundle("tls://127.0.0.3:7422");
    leaf.reload_peers(&[hub_new_key, relay], port).unwrap();
    assert!(
        !marked("hub"),
        "a re-keyed hub's stale mark must be dropped"
    );
    assert!(marked("relay"));

    drop(blackhole);
    leaf.shutdown().await;
}

/// An open that resolved its host before a revocation reaches the waiter step
/// after it: it must be refused there, not park a waiter or nudge the revoked
/// leaf. (The revocation here bypasses `reload_peers`, so no drain can rescue
/// a waiter; with a 600 s connect timeout only the in-lock check returns in
/// time.)
#[tokio::test]
async fn hub_to_leaf_open_refuses_host_revoked_after_resolution() {
    let (_dh, hub_id) = make_identity("hub");
    let (_da, a_id) = make_identity("ws-a");

    let mut cfg = DpConfig::hub("127.0.0.1:0".parse().unwrap());
    cfg.connect_timeout = Duration::from_secs(600);
    let hub_ep = DpEndpoint::bind(&hub_id, trust_of(&[&a_id]), cfg).unwrap();
    let (nudged_tx, mut nudged_rx) = mpsc::unbounded_channel::<String>();
    hub_ep.set_nudge_sender(Some(nudge_sender_fn(move |leaf| {
        let tx = nudged_tx.clone();
        async move {
            tx.send(leaf).map_err(|e| anyhow::anyhow!("{e}"))?;
            Ok(())
        }
    })));

    // The caller resolved "ws-a" while it was trusted; then it was revoked.
    assert_eq!(
        hub_ep.trust_table().canonical_host("ws-a").as_deref(),
        Some("ws-a")
    );
    assert!(hub_ep.trust_table().remove_peer("ws-a").is_some());

    let err = tokio::time::timeout(TEST_TIMEOUT, hub_ep.acquire_for_test("ws-a", None))
        .await
        .expect("an open for a revoked host must fail at once, not wait for a dial-back")
        .unwrap_err();
    assert!(err.contains("no longer a trusted"), "err: {err}");
    assert!(
        nudged_rx.try_recv().is_err(),
        "a revoked leaf must not be nudged"
    );
    hub_ep.shutdown().await;
}

#[tokio::test]
async fn reload_peers_rename_with_same_key_closes_stale_host_conn() {
    let (_dh, hub_id) = make_identity("hub");
    let (_da, a_id) = make_identity("ws");

    let hub_ep = bind_echo_hub(&hub_id, &[&a_id]);
    let hub_addr = hub_ep.local_addr().unwrap().to_string();
    let leaf = DpEndpoint::bind(&a_id, trust_of(&[&hub_id]), DpConfig::leaf()).unwrap();

    let (viewer, caller) = open_echo(&leaf, &hub_addr).await;
    assert_eq!(caller, "ws");
    assert_echo(&viewer, "as-ws").await;

    // `agent bus trust --renames`: same key, new name.
    let mut renamed = a_id.public_bundle("");
    renamed.host = "ws-renamed".to_string();
    let r = hub_ep
        .reload_peers(&[renamed], DEFAULT_DP_PORT)
        .expect("hub reload");
    assert_eq!(
        r,
        DpReload {
            trusted: vec!["ws-renamed".to_string()],
            closed: 1
        }
    );

    // The connection admitted as "ws" is closed even though the key is still trusted...
    tokio::time::timeout(TEST_TIMEOUT, read_to_eof_tokio_unix(&viewer))
        .await
        .expect("stale host's stream must end");
    // ...and the same key now reaches the hub under its new name.
    leaf.on_peer_link_up("hub");
    let (viewer2, caller2) = open_echo(&leaf, &hub_addr).await;
    assert_eq!(caller2, "ws-renamed");
    assert_echo(&viewer2, "as-ws-renamed").await;

    drop(viewer);
    drop(viewer2);
    leaf.shutdown().await;
    hub_ep.shutdown().await;
}

#[tokio::test]
async fn reload_peers_untrust_closes_superseded_conn_still_carrying_a_stream() {
    let (_dh, hub_id) = make_identity("hub");
    let (_da, a_id) = make_identity("ws-a");

    let hub_ep = bind_echo_hub(&hub_id, &[&a_id]);
    let hub_addr = hub_ep.local_addr().unwrap().to_string();
    let leaf = DpEndpoint::bind(&a_id, trust_of(&[&hub_id]), DpConfig::leaf()).unwrap();

    // Stream 1 rides conn 1.
    let (viewer1, _) = open_echo(&leaf, &hub_addr).await;
    // A fresh dial (as on a hub nudge) supersedes conn 1 on both ends; conn 1
    // stays open while it carries stream 1.
    tokio::time::timeout(TEST_TIMEOUT, leaf.dial_peer("hub", &hub_addr))
        .await
        .expect("fresh dial timeout")
        .expect("fresh dial");
    // Stream 2 rides conn 2: once it echoes, the hub has installed conn 2.
    let (viewer2, _) = open_echo(&leaf, &hub_addr).await;
    assert_echo(&viewer2, "on-conn-2").await;
    assert_echo(&viewer1, "still-on-conn-1").await;
    assert_eq!(hub_ep.stats().active_connections, 1);

    let r = hub_ep.reload_peers(&[], DEFAULT_DP_PORT).expect("reload");
    assert_eq!(r.closed, 2, "the superseded conn must be revoked too");
    for viewer in [&viewer1, &viewer2] {
        tokio::time::timeout(TEST_TIMEOUT, read_to_eof_tokio_unix(viewer))
            .await
            .expect("revoked peer's streams must end");
    }

    drop(viewer1);
    drop(viewer2);
    leaf.shutdown().await;
    hub_ep.shutdown().await;
}

#[tokio::test]
async fn reload_peers_closes_live_outbound_conn_when_hub_url_changes() {
    let (_dh, hub_id) = make_identity("hub");
    let (_dl, leaf_id) = make_identity("ws");

    // Two hubs sharing the same identity (key + host) at two distinct addresses.
    let hub1 = bind_echo_hub(&hub_id, &[&leaf_id]);
    let hub2 = bind_echo_hub(&hub_id, &[&leaf_id]);
    let addr1 = hub1.local_addr().unwrap();
    let addr2 = hub2.local_addr().unwrap();

    let leaf = DpEndpoint::bind(&leaf_id, PeerTrustTable::new(), DpConfig::leaf()).unwrap();
    let b1 = hub_id.public_bundle(&format!("tls://127.0.0.1:{}", addr1.port()));
    let b2 = hub_id.public_bundle(&format!("tls://127.0.0.1:{}", addr2.port()));

    leaf.reload_peers(&[b1], addr1.port()).expect("load hub1");
    let (viewer1, caller1) = open_echo(&leaf, &leaf.peer_addr_for("hub").unwrap()).await;
    assert_eq!(caller1, "ws");
    assert_echo(&viewer1, "on-hub-1").await;
    assert_eq!(hub1.stats().active_connections, 1);
    assert_eq!(hub2.stats().active_connections, 0);

    // Move "hub" to addr2 (same key, same host, new dial address): live outbound
    // connection to hub1 must be evicted and closed so the next open hits hub2.
    let r = leaf.reload_peers(&[b2], addr2.port()).expect("move hub2");
    assert_eq!(
        r.closed, 1,
        "live outbound conn to old address must close: {r:?}"
    );
    tokio::time::timeout(TEST_TIMEOUT, read_to_eof_tokio_unix(&viewer1))
        .await
        .expect("stream on old hub1 conn must close");

    let (viewer2, caller2) = open_echo(&leaf, &leaf.peer_addr_for("hub").unwrap()).await;
    assert_eq!(caller2, "ws");
    assert_echo(&viewer2, "on-hub-2").await;
    assert_eq!(hub2.stats().active_connections, 1);

    drop(viewer1);
    drop(viewer2);
    leaf.shutdown().await;
    hub1.shutdown().await;
    hub2.shutdown().await;
}

#[tokio::test]
async fn reload_peers_outbound_revocation_mid_open_rejects_without_udp_failed() {
    let (_dh, hub_id) = make_identity("hub");
    let (_dl, leaf_id) = make_identity("ws");

    // Hub accepts QUIC, then stalls the target resolver so the leaf's stream open
    // is mid-flight when the leaf revokes "hub".
    let (entered_tx, mut entered_rx) = mpsc::unbounded_channel::<()>();
    let release = Arc::new(tokio::sync::Notify::new());
    let release_bg = Arc::clone(&release);

    let hub_ep = DpEndpoint::bind(
        &hub_id,
        trust_of(&[&leaf_id]),
        DpConfig::hub("127.0.0.1:0".parse().unwrap()),
    )
    .unwrap();
    hub_ep.set_resolver(Some(target_resolver_fn(move |_caller, _svc| {
        let entered_tx = entered_tx.clone();
        let release_bg = Arc::clone(&release_bg);
        async move {
            let _ = entered_tx.send(());
            release_bg.notified().await;
            Err(crate::stream::StreamDialError::new(
                crate::stream::StreamErrorCode::NotReady,
                "released",
            ))
        }
    })));
    let hub_addr = hub_ep.local_addr().unwrap();

    let leaf = DpEndpoint::bind(&leaf_id, PeerTrustTable::new(), DpConfig::leaf()).unwrap();
    let hub_bundle = hub_id.public_bundle(&format!("tls://127.0.0.1:{}", hub_addr.port()));
    leaf.reload_peers(&[hub_bundle], hub_addr.port()).unwrap();

    // Establish the live outbound connection first so open_bi_stream enters
    // open_stream_on_peer directly and gets ConnectionLost when reload_peers
    // revokes "hub".
    let addr = leaf.peer_addr_for("hub").unwrap();
    leaf.dial_peer("hub", &addr).await.unwrap();

    let leaf_open = leaf.clone();
    let addr_open = addr.clone();
    let open = tokio::spawn(async move {
        let (_viewer, sock) = UnixStream::pair().unwrap();
        leaf_open
            .dial_and_bridge(
                DpDialParams::new("hub", "termd/agents")
                    .with_peer_addr(&addr_open)
                    .with_write_ok_reply(false),
                sock,
            )
            .await
    });
    tokio::time::timeout(TEST_TIMEOUT, entered_rx.recv())
        .await
        .expect("resolver entered timeout")
        .expect("resolver channel");

    // Revoke "hub" on the leaf while the open is in flight on attempt 0.
    let r = leaf.reload_peers(&[], hub_addr.port()).unwrap();
    assert_eq!(r.closed, 1);

    let outcome = tokio::time::timeout(TEST_TIMEOUT, open)
        .await
        .expect("mid-open revocation must fail fast without retrying")
        .unwrap();
    match outcome {
        DpDialOutcome::RemoteRejected(reply) => {
            assert_eq!(
                reply.code,
                crate::contract::STREAM_ERR_NO_HOST,
                "reply: {reply:?}"
            );
        }
        other => panic!("expected RemoteRejected(no_host), got {other:?}"),
    }
    let st = leaf.stats();
    assert!(
        st.udp_failed_peers.is_empty(),
        "mid-open revocation must not pollute udp_failed_peers: {st:?}"
    );
    assert_eq!(st.fallback_zenoh_total, 0);

    // Outbound acquire_or_connect directly after revocation also refuses immediately.
    let err = leaf.acquire_for_test("hub", Some(&addr)).await.unwrap_err();
    assert!(err.contains("no longer a trusted"), "{err}");

    release.notify_waiters();
    leaf.shutdown().await;
    hub_ep.shutdown().await;
}

/// Making a host one-way closes what it has open here and refuses it anything more, while
/// this host still opens streams to it, over the very connection it dialed.
#[tokio::test]
async fn one_way_host_is_reached_but_opens_nothing_here() {
    let (_dh, hub_id) = make_identity("hub");
    let (_dw, web_id) = make_identity("web");
    let (_dp, phone_id) = make_identity("phone");
    let hub_ep = bind_echo_hub(&hub_id, &[&web_id, &phone_id]);
    let hub_addr = hub_ep.local_addr().unwrap().to_string();
    let web = DpEndpoint::bind(&web_id, trust_of(&[&hub_id]), DpConfig::leaf()).unwrap();
    let phone = DpEndpoint::bind(&phone_id, trust_of(&[&hub_id]), DpConfig::leaf()).unwrap();
    web.set_resolver(Some(caller_echo_resolver()));
    web.set_peer_addr("hub", &hub_addr);
    // The hub never dials: it asks web to, as over `rmux/web/rpc/dp_nudge/hub`.
    let (nudged, addr) = (web.clone(), hub_addr.clone());
    hub_ep.set_nudge_sender(Some(nudge_sender_fn(move |leaf| {
        let (nudged, addr) = (nudged.clone(), addr.clone());
        async move {
            assert_eq!(leaf, "web");
            nudged.dial_peer("hub", &addr).await?;
            Ok(())
        }
    })));

    // An ordinary host so far, with a stream open here.
    let (web_viewer, _) = open_echo(&web, &hub_addr).await;
    let (phone_viewer, _) = open_echo(&phone, &hub_addr).await;
    assert_echo(&web_viewer, "before").await;

    let mut web_bundle = web_id.public_bundle("");
    web_bundle.one_way = true;
    let peers = [web_bundle, phone_id.public_bundle("")];
    // As at startup too.
    let from_disk = PeerTrustTable::from_peers(&peers).unwrap();
    assert!(from_disk.is_one_way("WEB") && !from_disk.is_one_way("phone"));
    let r = hub_ep.reload_peers(&peers, DEFAULT_DP_PORT).unwrap();
    assert_eq!(r.closed, 1, "only web's connection closes: {r:?}");
    let rest = tokio::time::timeout(TEST_TIMEOUT, read_to_eof_tokio_unix(&web_viewer));
    assert_eq!(rest.await.expect("web's stream stayed open"), b"");
    assert_echo(&phone_viewer, "phone is untouched").await;

    // It may link again, and opens nothing: no stream, and no channel, even to a listener
    // (there is none, which would be `not_found`).
    web.on_peer_link_up("hub");
    web.dial_peer("hub", &hub_addr).await.expect("web links");
    let (_viewer, sock) = UnixStream::pair().unwrap();
    let dial = DpDialParams::new("hub", "termd/echo")
        .with_peer_addr(&hub_addr)
        .with_write_ok_reply(false);
    let outcome = tokio::time::timeout(TEST_TIMEOUT, web.dial_and_bridge(dial, sock)).await;
    match outcome.expect("refused dial timeout") {
        DpDialOutcome::RemoteRejected(r) => {
            assert_eq!(r.code, STREAM_ERR_REFUSED);
            assert!(r.message.contains("one-way"), "{r:?}");
        }
        other => panic!("a one-way host opened a stream: {other:?}"),
    }
    let req: crate::dp::DpChannelOpenReq = serde_json::from_value(serde_json::json!({
        "capability": "adhoc/tester/any/v1", "mode": "reliable_stream",
    }))
    .unwrap();
    let (_app, sock) = UnixStream::pair().unwrap();
    let open = web.open_data_channel_and_bridge("hub", req, sock, Vec::new());
    let (code, msg, _) = tokio::time::timeout(TEST_TIMEOUT, open)
        .await
        .expect("refused channel timeout")
        .expect_err("a one-way host opened a channel");
    assert_eq!(code, STREAM_ERR_REFUSED);
    assert!(msg.contains("one-way"), "{msg}");

    // The other way still works.
    let (viewer, sock) = UnixStream::pair().unwrap();
    let dial = DpDialParams::new("web", "termd/echo").with_write_ok_reply(false);
    let outcome = tokio::time::timeout(TEST_TIMEOUT, hub_ep.dial_and_bridge(dial, sock)).await;
    assert_eq!(outcome.expect("hub->web dial"), DpDialOutcome::Connected);
    let caller = tokio::time::timeout(TEST_TIMEOUT, read_line_tokio_unix(&viewer)).await;
    assert_eq!(caller.expect("caller line"), "hub");
    assert_echo(&viewer, "from the hub").await;

    drop((viewer, phone_viewer));
    web.shutdown().await;
    phone.shutdown().await;
    hub_ep.shutdown().await;
}
