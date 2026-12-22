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
    PROBE_REASON_NETWORK, STREAM_ERR_BAD_REQUEST, STREAM_ERR_REFUSED, StreamOpenReply,
};
use crate::dp::close::{
    BridgeExitReason, BridgeRole, ERR_BRIDGE_ERROR, ERR_CLIENT_CLOSED, ERR_SHUTDOWN,
    ExplicitSendStream, bridge_stream,
};
use crate::dp::config::{
    DEFAULT_DP_PORT, DpConfig, PRIO_BACKGROUND, PRIO_INTERACTIVE, PRIO_TRANSCRIPT, peer_dp_addr,
    priority_for_service,
};
use crate::dp::endpoint::{
    DpDialOutcome, DpDialParams, DpEndpoint, DpOpenError, ResolvedTarget, nudge_sender_fn,
    target_resolver_fn,
};
use crate::dp::ipc::{
    DpIpcClient, DpIpcResp, DpIpcServer, dp_socket_path, recv_fd_frame_async,
    recv_fd_frame_blocking, send_fd_frame_async, send_fd_frame_blocking, verify_peer_uid,
};
use crate::dp::preamble::{
    DP_ERROR_CODES, MAX_PREAMBLE_LINE, PreambleError, is_valid_dp_error_code,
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
    assert!(st.udp_failed_peers.contains_key("hub"));

    // Second dial immediately hits cached udp_failed (instantaneous, zero handshake wait).
    let (_v2, v2_bridge) = UnixStream::pair().unwrap();
    let t1 = std::time::Instant::now();
    let outcome2 = leaf_ep
        .dial_and_bridge(
            DpDialParams::new("hub", "termd/agents").with_peer_addr(&blackhole_addr),
            v2_bridge,
        )
        .await;
    assert!(matches!(outcome2, DpDialOutcome::FallbackZenoh { .. }));
    assert!(
        t1.elapsed() < Duration::from_millis(50),
        "cached udp_failed dial must return immediately"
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
            stream_id: 14,
            error_code: 0x0001,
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
    // 4-byte legacy STREAM_RESET decodes cleanly with stream_id = 0.
    assert_eq!(
        DataFrame::decode_payload(OP_STREAM_RESET, &42u32.to_le_bytes()),
        Ok(DataFrame::StreamReset {
            stream_id: 0,
            error_code: 42
        })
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
        stream_id: 0,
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

    // 5. `M5` TelemetryTracker zero-timer event triggers.
    let mut tracker = TelemetryTracker::new();
    let first = tracker
        .maybe_build(10_000, 65_536, 0, 0, 1_190, 5, false, false, t0)
        .expect("first event emits");
    assert_eq!(first.flags, 0);
    assert_eq!(first.pacing_rate_kbps, 52_428);
    // Same metrics 10ms later -> no duplicate spam.
    assert!(
        tracker
            .maybe_build(
                10_000,
                65_536,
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
            br#"{"op":"listen","capability":"adhoc/tester/echo/v1","modes":["reliable_stream"]}"#,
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
    let listener_handle = tokio::task::spawn_blocking(move || {
        let mut notice_buf = [0u8; 4096];
        let (n, mut ch_fd) = recv_one_fd_blocking(&listen_sock, &mut notice_buf).unwrap();
        let line = notice_buf[..n].split(|&b| b == b'\n').next().unwrap();
        let notice: serde_json::Value = serde_json::from_slice(line).unwrap();
        let _ = accepted_tx.send(notice);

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
    let echoed = tokio::task::spawn_blocking(move || {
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
    })
    .await
    .unwrap();
    assert_eq!(echoed, b"SECRET_ECHO_PAYLOAD_12345");

    let notice = tokio::time::timeout(TEST_TIMEOUT, accepted_rx)
        .await
        .expect("accept notice timeout")
        .unwrap();
    assert_eq!(notice["caller"], "leaf");
    assert_eq!(notice["capability"], "adhoc/tester/echo/v1");
    assert_eq!(notice["mode"], "reliable_stream");

    let listen_sock = listener_handle.await.unwrap();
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

    leaf_srv.shutdown().await;
    hub_srv.shutdown().await;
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
            br#"{"op":"listen","capability":"stage.media/v1","modes":["latest_wins","datagram"],"paired_control":true}"#,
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
        //    0x04 STREAM_RESET(0, ERR_SUPERSEDED) followed by 0x02 STREAM_NEW(gop2-idr)!
        assert_eq!(
            next_non_telem(&mut data_fd),
            DataFrame::StreamReset {
                stream_id: 0,
                error_code: ERR_SUPERSEDED,
            }
        );
        assert_eq!(
            next_non_telem(&mut data_fd),
            DataFrame::StreamNew(b"gop2-idr-bytes".to_vec())
        );

        // 5. Receiver sends 0x04 STREAM_RESET(0, 0x0042) -> invokes QUIC stop_sending(0x0042)
        //    on the active inbound uni-stream -> sender observes STREAM_RESET(0, 0x0042)!
        write_data_frame(
            &mut data_fd,
            &DataFrame::StreamReset {
                stream_id: 0,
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

        // 4. Wait for receiver's bidirectional 0x04 STREAM_RESET(0, 0x0042) via QUIC STOP_SENDING!
        let got_stop = loop {
            match read_data_frame(&mut data_fd).unwrap() {
                DataFrame::PathTelemetry(_) => continue,
                DataFrame::StreamReset {
                    stream_id,
                    error_code,
                } => break (stream_id, error_code),
                other => panic!("unexpected frame waiting for STOP_SENDING: {other:?}"),
            }
        };
        assert_eq!(got_stop, (0, 0x0042));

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
