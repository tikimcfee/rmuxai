//! Fleet Data Plane (`rmux-dp/1`) end-to-end hermetic integration tests:
//! UDP-blocked fallback & probe clearing, `data.sock` ad-hoc/split channels &
//! audit, shared Zenoh+QUIC stream caps, and DP startup-failure isolation.

use std::io::{BufReader, Read, Write};
use std::net::Shutdown;
use std::os::fd::AsRawFd;
use std::os::unix::net::UnixStream;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use agent_bus::dp::{DEFAULT_DP_PORT, DpDialParams, DpIpcClient, DpIpcResp, dp_socket_path};
use agent_bus::{
    DaemonConfig, ResolvedService, ServiceResolver, SharedStreamCaps, StreamDialError,
    StreamErrorCode, connect_local, init_identity, installed_busd, subject_alive, trust_peer,
};

use super::test_support::{
    FnResolver, TEST_TIMEOUT, dial_stream_sock, make_connector, read_json_line, short_tempdir,
    wait_watch_event,
};
use super::{
    DEFAULT_STREAM_OPEN_TIMEOUT, StreamDpConfig, StreamServer, StreamServerConfig,
    new_channel_audit_handler, stream_socket_path,
};

#[test]
fn dp_e2e_udp_blocked_bounded_fallback_stats_status_and_event_clear() {
    let Some(busd) = installed_busd() else {
        return;
    };
    let hub_dir = short_tempdir();
    let leaf_dir = short_tempdir();
    let hub_id = init_identity(hub_dir.path(), "hub").unwrap();
    let leaf_id = init_identity(leaf_dir.path(), "leaf").unwrap();
    trust_peer(hub_dir.path(), leaf_id.public_bundle("")).unwrap();

    let hub_d = agent_bus::start_daemon_with_dp(
        DaemonConfig {
            dir: hub_dir.path().to_path_buf(),
            host: "hub".into(),
            leaf_listen: "127.0.0.1:0".into(),
            remote_ops: None,
            busd_path: Some(busd.clone()),
        },
        agent_bus::DaemonDpConfig {
            dp_listen: Some("127.0.0.1:0".into()),
            ..Default::default()
        },
    )
    .unwrap();

    // Bind a silent blackhole UDP socket that never replies (simulating a DROP firewall).
    let _blackhole = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
    let blackhole_port = _blackhole.local_addr().unwrap().port();

    trust_peer(
        leaf_dir.path(),
        hub_id.public_bundle(&format!("tls://{}", hub_d.leaf_addr())),
    )
    .unwrap();
    let leaf_d = agent_bus::start_daemon_with_dp(
        DaemonConfig {
            dir: leaf_dir.path().to_path_buf(),
            host: "leaf".into(),
            leaf_listen: String::new(),
            remote_ops: None,
            busd_path: Some(busd),
        },
        agent_bus::DaemonDpConfig {
            dp_port: Some(blackhole_port),
            dp_connect_timeout_ms: Some(250),
            ..Default::default()
        },
    )
    .unwrap();

    let echo_resolver: Arc<dyn ServiceResolver> = Arc::new(FnResolver(Box::new(|_c, svc| {
        if svc != "echo" {
            return Err(StreamDialError::new(
                StreamErrorCode::NotFound,
                format!("unknown service {svc}"),
            ));
        }
        let (bus_end, mut svc_end) = UnixStream::pair().unwrap();
        std::thread::spawn(move || {
            let mut b = [0u8; 4096];
            while let Ok(n) = svc_end.read(&mut b) {
                if n == 0 || svc_end.write_all(&b[..n]).is_err() {
                    break;
                }
            }
        });
        Ok(ResolvedService {
            stream: bus_end,
            on_close: None,
        })
    })));

    let hub_sock = stream_socket_path(hub_dir.path());
    let leaf_sock = stream_socket_path(leaf_dir.path());
    let mut hub_srv = StreamServer::start_with_dp(
        &hub_sock,
        None,
        StreamServerConfig {
            own_host: "hub".into(),
            bus_dir: hub_dir.path().to_path_buf(),
            connect: make_connector(hub_dir.path().to_path_buf(), "hub".into()),
            serve_target: true,
            resolver: Some(echo_resolver),
            open_timeout: DEFAULT_STREAM_OPEN_TIMEOUT,
        },
        StreamDpConfig {
            enabled: true,
            is_hub: true,
            dp_port: DEFAULT_DP_PORT,
            ..Default::default()
        },
    )
    .unwrap();
    let hub_alive_conn = connect_local(hub_dir.path(), "hub").unwrap();
    let _hub_alive = hub_alive_conn.declare_alive(&subject_alive("hub")).unwrap();

    let mut leaf_srv = StreamServer::start_with_dp(
        &leaf_sock,
        None,
        StreamServerConfig {
            own_host: "leaf".into(),
            bus_dir: leaf_dir.path().to_path_buf(),
            connect: make_connector(leaf_dir.path().to_path_buf(), "leaf".into()),
            serve_target: false,
            resolver: None,
            open_timeout: DEFAULT_STREAM_OPEN_TIMEOUT,
        },
        StreamDpConfig {
            enabled: true,
            is_hub: false,
            dp_port: blackhole_port,
            ..Default::default()
        },
    )
    .unwrap();

    let mut watch_sock = UnixStream::connect(&leaf_sock).unwrap();
    watch_sock.write_all(b"{\"op\":\"watch_links\"}\n").unwrap();
    let mut watch_r = BufReader::new(watch_sock);
    let _ = wait_watch_event(
        &mut watch_r,
        |v| v["ev"] == "link" && v["host"] == "hub" && v["up"] == true,
        "hub link up before fallback",
    );
    assert!(
        leaf_srv
            .status_handle()
            .tracker()
            .wait_host_serves_dp("hub", true, TEST_TIMEOUT),
        "leaf never observed hub serves/dp"
    );

    // Dial 1: UDP blackhole hits bounded 250ms timeout -> transparent Zenoh fallback (`B3`, `J8`).
    let t0 = std::time::Instant::now();
    {
        let mut s = dial_stream_sock(&leaf_sock, "hub", "echo");
        s.write_all(b"fallback-1").unwrap();
        s.shutdown(Shutdown::Write).unwrap();
        let mut got = Vec::new();
        s.read_to_end(&mut got).unwrap();
        assert_eq!(got, b"fallback-1");
    }
    assert!(
        t0.elapsed() < Duration::from_secs(5),
        "UDP fallback exceeded bounded timeout: {:?}",
        t0.elapsed()
    );

    let st1 = DpIpcClient::status(&dp_socket_path(leaf_dir.path())).unwrap();
    assert_eq!(st1.fallback_zenoh_total, 1, "{st1:?}");
    assert!(
        st1.udp_failed_peers.contains_key("hub"),
        "expected hub in udp_failed_peers: {st1:?}"
    );

    // Dial 2: cached `udp_failed` avoids a second UDP timeout and increments fallback counter.
    {
        let mut s = dial_stream_sock(&leaf_sock, "hub", "echo");
        s.write_all(b"fallback-2").unwrap();
        s.shutdown(Shutdown::Write).unwrap();
        let mut got = Vec::new();
        s.read_to_end(&mut got).unwrap();
        assert_eq!(got, b"fallback-2");
    }

    let st2 = DpIpcClient::status(&dp_socket_path(leaf_dir.path())).unwrap();
    assert_eq!(st2.fallback_zenoh_total, 2, "{st2:?}");
    assert!(st2.udp_failed_peers.contains_key("hub"), "{st2:?}");

    // Verify `agent bus status` (human + `--json`) surfaces fallback count & udp_failed_peers.
    {
        let mut status_env = super::super::testenv::TestEnv::new();
        status_env.change_cfg(|c| c.host = "leaf".into());
        status_env
            .ctx
            .set_termd(Arc::new(super::super::testenv::NoTerm));
        status_env.ctx.set_caller_chain(|| Ok(Vec::new()));
        let leaf_bus_dir = leaf_dir.path().to_path_buf();
        status_env
            .ctx
            .set_bus_connect(move || connect_local(&leaf_bus_dir, "leaf"));
        let leaf_status_conn = connect_local(leaf_dir.path(), "leaf").unwrap();
        let dp_sock_for_status = dp_socket_path(leaf_dir.path());
        let _status_sub = leaf_status_conn
            .serve(&agent_bus::subject_local("leaf", "bus"), move |m| {
                let dp = DpIpcClient::status(&dp_sock_for_status)
                    .map(crate::cli::bus::BusDataPlaneStatus::from_stats)
                    .unwrap_or_default();
                let info = crate::cli::bus::BusInfo {
                    host: "leaf".into(),
                    client_url: "unixsock-stream/bus.sock".into(),
                    remote_ops: agent_bus::DEFAULT_REMOTE_OPS
                        .iter()
                        .map(|s| (*s).to_string())
                        .collect(),
                    data_plane: dp,
                    ..Default::default()
                };
                let _ = m.respond(serde_json::to_vec(&info).unwrap());
            })
            .unwrap();
        leaf_status_conn.flush().unwrap();

        crate::cli::bus::bus_status(&status_env.ctx, false).unwrap();
        let text_out = status_env.take_out();
        assert!(
            text_out.contains("  data plane: enabled (outbound-only;")
                && text_out.contains("fallbacks: 2")
                && text_out.contains("udp_failed: hub ("),
            "human bus status missing fallback/udp_failed:\n{text_out}"
        );

        crate::cli::bus::bus_status(&status_env.ctx, true).unwrap();
        let json_out: serde_json::Value = serde_json::from_str(&status_env.take_out()).unwrap();
        assert_eq!(json_out["data_plane"]["enabled"], serde_json::json!(true));
        assert_eq!(
            json_out["data_plane"]["listening"],
            serde_json::json!(false)
        );
        assert_eq!(
            json_out["data_plane"]["fallback_count"],
            serde_json::json!(2)
        );
        assert!(
            json_out["data_plane"]["udp_failed_peers"]["hub"]
                .as_str()
                .is_some_and(|s| !s.is_empty()),
            "json bus status missing udp_failed_peers.hub: {json_out}"
        );
        drop(_status_sub);
        leaf_status_conn.close();
    }

    // Event-driven probe clears `udp_failed_peers` immediately (`J9`, zero timers).
    {
        let mut s = UnixStream::connect(&leaf_sock).unwrap();
        s.set_read_timeout(Some(TEST_TIMEOUT)).unwrap();
        s.write_all(b"{\"op\":\"probe\",\"reason\":\"network\"}\n")
            .unwrap();
        let mut r = BufReader::new(s);
        let rep = read_json_line(&mut r);
        assert_eq!(rep["ok"], true, "probe reply = {rep}");
    }
    let st_cleared = DpIpcClient::status(&dp_socket_path(leaf_dir.path())).unwrap();
    assert!(
        st_cleared.udp_failed_peers.is_empty(),
        "probe must clear udp_failed_peers strictly on event: {st_cleared:?}"
    );

    drop(watch_r);
    leaf_srv.stop();
    hub_srv.stop();
    drop(_hub_alive);
    hub_alive_conn.close();
    leaf_d.shutdown();
    hub_d.shutdown();
}

#[test]
fn dp_e2e_data_sock_adhoc_allow_hosts_split_and_command_log_audit() {
    use agent_bus::dp::{
        DataFrame, ERR_SUPERSEDED, data_socket_path, read_data_frame, recv_one_fd_blocking,
        recv_split_pair_blocking, write_data_frame,
    };

    let Some(busd) = installed_busd() else {
        return;
    };

    let hub_env = super::super::testenv::TestEnv::new();
    hub_env
        .ctx
        .set_termd(Arc::new(super::super::testenv::NoTerm));
    let hub_dir = PathBuf::from(hub_env.ctx.cfg().bus_dir());
    std::fs::create_dir_all(&hub_dir).unwrap();
    let leaf_dir = short_tempdir();

    let hub_id = init_identity(&hub_dir, "hub").unwrap();
    let leaf_id = init_identity(leaf_dir.path(), "leaf").unwrap();
    trust_peer(&hub_dir, leaf_id.public_bundle("")).unwrap();

    // Intentionally EXCLUDE `stream` from `--remote-ops` to prove fleet-wide
    // trust on `data.sock` needs ZERO `--remote-ops` ceremony (`§7.1` decision 5)!
    let ops_no_stream: Vec<String> = agent_bus::DEFAULT_REMOTE_OPS
        .iter()
        .filter(|op| **op != agent_bus::OP_STREAM)
        .map(|s| (*s).to_string())
        .collect();

    let hub_d = agent_bus::start_daemon_with_dp(
        DaemonConfig {
            dir: hub_dir.clone(),
            host: "hub".into(),
            leaf_listen: "127.0.0.1:0".into(),
            remote_ops: Some(ops_no_stream),
            busd_path: Some(busd.clone()),
        },
        agent_bus::DaemonDpConfig {
            dp_listen: Some("127.0.0.1:0".into()),
            ..Default::default()
        },
    )
    .unwrap();
    let hub_dp_port = hub_d
        .dp_addr()
        .parse::<std::net::SocketAddr>()
        .unwrap()
        .port();

    trust_peer(
        leaf_dir.path(),
        hub_id.public_bundle(&format!("tls://{}", hub_d.leaf_addr())),
    )
    .unwrap();
    let leaf_d = agent_bus::start_daemon_with_dp(
        DaemonConfig {
            dir: leaf_dir.path().to_path_buf(),
            host: "leaf".into(),
            leaf_listen: String::new(),
            remote_ops: None,
            busd_path: Some(busd),
        },
        agent_bus::DaemonDpConfig {
            dp_port: Some(hub_dp_port),
            ..Default::default()
        },
    )
    .unwrap();

    let hub_store = Arc::clone(hub_env.ctx.store().unwrap());
    let hub_audit = new_channel_audit_handler(
        Arc::clone(&hub_store),
        "hub".into(),
        "test-build".into(),
        None,
    );
    let hub_stream_sock = stream_socket_path(&hub_dir);
    let mut hub_srv = StreamServer::start_with_dp(
        &hub_stream_sock,
        None,
        StreamServerConfig {
            own_host: "hub".into(),
            bus_dir: hub_dir.clone(),
            connect: make_connector(hub_dir.clone(), "hub".into()),
            serve_target: false,
            resolver: None,
            open_timeout: DEFAULT_STREAM_OPEN_TIMEOUT,
        },
        StreamDpConfig {
            enabled: true,
            is_hub: true,
            dp_port: hub_dp_port,
            channel_audit: Some(hub_audit),
            shared_caps: None,
        },
    )
    .unwrap();

    let hub_data_sock = data_socket_path(&hub_dir);
    let leaf_data_sock = data_socket_path(leaf_dir.path());
    assert!(hub_data_sock.exists(), "hub data.sock must be bound");
    assert!(leaf_data_sock.exists(), "leaf data.sock must be bound");

    let read_line_bytewise = |s: &mut UnixStream| -> serde_json::Value {
        let mut out = Vec::new();
        let mut b = [0u8; 1];
        loop {
            let n = s.read(&mut b).unwrap();
            assert!(n > 0, "EOF before newline");
            if b[0] == b'\n' {
                break;
            }
            out.push(b[0]);
        }
        serde_json::from_slice(&out).unwrap()
    };

    // 1. Ephemeral `adhoc/tester/echo/v1` listen + open over real `agent-busd` `data.sock`!
    let mut listen_sock = UnixStream::connect(&hub_data_sock).unwrap();
    listen_sock.set_read_timeout(Some(TEST_TIMEOUT)).unwrap();
    listen_sock
        .write_all(
            b"{\"op\":\"listen\",\"capability\":\"adhoc/tester/echo/v1\",\"modes\":[\"reliable_stream\"],\"ack_fds\":true}\n",
        )
        .unwrap();
    let ack = read_line_bytewise(&mut listen_sock);
    assert_eq!(ack["ok"], true, "{ack}");

    let srv_echo = std::thread::spawn(move || {
        let mut buf = [0u8; 4096];
        let (_n, mut ch_fd) = recv_one_fd_blocking(&listen_sock, &mut buf).unwrap();
        (&listen_sock).write_all(b"\n").unwrap(); // `ack_fds`
        ch_fd.set_read_timeout(Some(TEST_TIMEOUT)).unwrap();
        let mut data = Vec::new();
        ch_fd.read_to_end(&mut data).unwrap();
        ch_fd.write_all(&data).unwrap();
        let _ = ch_fd.shutdown(Shutdown::Write);
        listen_sock
    });

    let secret_payload = b"SUPER_SECRET_DATA_PAYLOAD_NEVER_IN_COMMAND_LOG";
    {
        let mut cli = UnixStream::connect(&leaf_data_sock).unwrap();
        cli.set_read_timeout(Some(TEST_TIMEOUT)).unwrap();
        cli.write_all(
            b"{\"op\":\"open\",\"host\":\"hub\",\"capability\":\"adhoc/tester/echo/v1\",\"mode\":\"reliable_stream\",\"framing\":\"raw\"}\n",
        )
        .unwrap();
        let rep = read_line_bytewise(&mut cli);
        assert_eq!(rep["ok"], true, "{rep}");
        cli.write_all(secret_payload).unwrap();
        cli.shutdown(Shutdown::Write).unwrap();
        let mut got = Vec::new();
        cli.read_to_end(&mut got).unwrap();
        assert_eq!(got, secret_payload);
    }
    let listen_sock = srv_echo.join().unwrap();

    // 2. Listener FD close immediately unregisters capability -> `not_found`.
    drop(listen_sock);
    {
        let mut cli = UnixStream::connect(&leaf_data_sock).unwrap();
        cli.set_read_timeout(Some(TEST_TIMEOUT)).unwrap();
        cli.write_all(
            b"{\"op\":\"open\",\"host\":\"hub\",\"capability\":\"adhoc/tester/echo/v1\",\"mode\":\"reliable_stream\"}\n",
        )
        .unwrap();
        let rep = read_line_bytewise(&mut cli);
        assert_eq!(rep["ok"], false, "{rep}");
        assert_eq!(rep["code"], "not_found", "{rep}");
    }

    // 3. Optional `allow_hosts` refusal over real `agent-busd`.
    let mut restricted_listen = UnixStream::connect(&hub_data_sock).unwrap();
    restricted_listen
        .set_read_timeout(Some(TEST_TIMEOUT))
        .unwrap();
    restricted_listen
        .write_all(
            b"{\"op\":\"listen\",\"capability\":\"adhoc/tester/allow/v1\",\"allow_hosts\":[\"other-host\"]}\n",
        )
        .unwrap();
    assert_eq!(read_line_bytewise(&mut restricted_listen)["ok"], true);
    {
        let mut cli = UnixStream::connect(&leaf_data_sock).unwrap();
        cli.set_read_timeout(Some(TEST_TIMEOUT)).unwrap();
        cli.write_all(
            b"{\"op\":\"open\",\"host\":\"hub\",\"capability\":\"adhoc/tester/allow/v1\"}\n",
        )
        .unwrap();
        let rep = read_line_bytewise(&mut cli);
        assert_eq!(rep["ok"], false, "{rep}");
        assert_eq!(rep["code"], "refused", "{rep}");
    }
    drop(restricted_listen);

    // 4. Split `(ctrl_fd, data_fd)` end-to-end through real `agent-busd` processes.
    let mut split_listen = UnixStream::connect(&hub_data_sock).unwrap();
    split_listen.set_read_timeout(Some(TEST_TIMEOUT)).unwrap();
    split_listen
        .write_all(
            b"{\"op\":\"listen\",\"capability\":\"stage.video/v1\",\"modes\":[\"latest_wins\"],\"paired_control\":true,\"ack_fds\":true}\n",
        )
        .unwrap();
    assert_eq!(read_line_bytewise(&mut split_listen)["ok"], true);

    let srv_split = std::thread::spawn(move || {
        let mut buf = [0u8; 4096];
        let (_n, mut ctrl_fd, mut data_fd) =
            recv_split_pair_blocking(&split_listen, &mut buf).unwrap();
        (&split_listen).write_all(b"\n").unwrap(); // `ack_fds`
        ctrl_fd.set_read_timeout(Some(TEST_TIMEOUT)).unwrap();
        data_fd.set_read_timeout(Some(TEST_TIMEOUT)).unwrap();

        let mut ping = [0u8; 4];
        ctrl_fd.read_exact(&mut ping).unwrap();
        assert_eq!(&ping, b"PING");
        ctrl_fd.write_all(b"PONG").unwrap();

        let mut next_frame = || loop {
            match read_data_frame(&mut data_fd).unwrap() {
                DataFrame::PathTelemetry(_) => continue,
                other => return other,
            }
        };
        assert_eq!(next_frame(), DataFrame::StreamNew(b"frame-1".to_vec()));
        ctrl_fd.write_all(b"GOT1").unwrap();
        assert_eq!(
            next_frame(),
            DataFrame::StreamReset {
                direction: agent_bus::dp::ResetDirection::Inbound,
                error_code: ERR_SUPERSEDED,
            }
        );
        assert_eq!(next_frame(), DataFrame::StreamNew(b"frame-2".to_vec()));
        drop(ctrl_fd);
        drop(data_fd);
        drop(split_listen);
    });

    {
        let mut cli = UnixStream::connect(&leaf_data_sock).unwrap();
        cli.set_read_timeout(Some(TEST_TIMEOUT)).unwrap();
        cli.write_all(
            b"{\"op\":\"open\",\"host\":\"hub\",\"capability\":\"stage.video/v1\",\"mode\":\"latest_wins\",\"paired_control\":true}\n",
        )
        .unwrap();
        let mut reply_buf = [0u8; 4096];
        let (_n, mut ctrl_fd, mut data_fd) =
            recv_split_pair_blocking(&cli, &mut reply_buf).unwrap();
        ctrl_fd.set_read_timeout(Some(TEST_TIMEOUT)).unwrap();
        ctrl_fd.write_all(b"PING").unwrap();
        let mut pong = [0u8; 4];
        ctrl_fd.read_exact(&mut pong).unwrap();
        assert_eq!(&pong, b"PONG");
        write_data_frame(&mut data_fd, &DataFrame::StreamNew(b"frame-1".to_vec())).unwrap();
        let mut got1 = [0u8; 4];
        ctrl_fd.read_exact(&mut got1).unwrap();
        assert_eq!(&got1, b"GOT1");
        write_data_frame(&mut data_fd, &DataFrame::StreamNew(b"frame-2".to_vec())).unwrap();
        srv_split.join().unwrap();
    }

    // 5. Verify SQLite `command_log` recorded metadata-only open & close rows with ZERO payload leak!
    agent_base::await_::until("data.sock command_log rows", || {
        let rows = hub_store
            .list_commands(&agent_store::CommandFilter::default())
            .unwrap_or_default();
        let saw_open = rows.iter().any(|r| {
            r.args.first().map(String::as_str) == Some("data")
                && r.args.get(1).map(String::as_str) == Some("open")
                && r.args.get(2).map(String::as_str) == Some("adhoc/tester/echo/v1")
                && r.args.iter().any(|a| a == "leaf")
        });
        let saw_close = rows.iter().any(|r| {
            r.args.first().map(String::as_str) == Some("data")
                && r.args.get(1).map(String::as_str) == Some("close")
                && r.args.get(2).map(String::as_str) == Some("adhoc/tester/echo/v1")
                && r.args.iter().any(|a| a == "leaf")
        });
        (format!("rows={}", rows.len()), saw_open && saw_close)
    });
    let rows = hub_store
        .list_commands(&agent_store::CommandFilter::default())
        .unwrap();
    assert!(
        !rows.iter().any(|r| {
            r.args
                .iter()
                .any(|a| a.contains("SUPER_SECRET_DATA_PAYLOAD"))
        }),
        "command_log must NEVER contain channel payload bytes: {rows:?}"
    );

    hub_srv.stop();
    leaf_d.shutdown();
    hub_d.shutdown();
}

#[test]
fn dp_e2e_shared_stream_caps_across_zenoh_and_quic() {
    let Some(busd) = installed_busd() else {
        return;
    };
    let hub_dir = short_tempdir();
    let leaf_dir = short_tempdir();
    let hub_id = init_identity(hub_dir.path(), "hub").unwrap();
    let leaf_id = init_identity(leaf_dir.path(), "leaf").unwrap();
    trust_peer(hub_dir.path(), leaf_id.public_bundle("")).unwrap();

    let hub_d = agent_bus::start_daemon_with_dp(
        DaemonConfig {
            dir: hub_dir.path().to_path_buf(),
            host: "hub".into(),
            leaf_listen: "127.0.0.1:0".into(),
            remote_ops: None,
            busd_path: Some(busd.clone()),
        },
        agent_bus::DaemonDpConfig {
            dp_listen: Some("127.0.0.1:0".into()),
            ..Default::default()
        },
    )
    .unwrap();
    let hub_dp_addr = hub_d.dp_addr().to_string();
    let hub_dp_port = hub_dp_addr.parse::<std::net::SocketAddr>().unwrap().port();
    trust_peer(
        leaf_dir.path(),
        hub_id.public_bundle(&format!("tls://{}", hub_d.leaf_addr())),
    )
    .unwrap();
    let leaf_d = agent_bus::start_daemon_with_dp(
        DaemonConfig {
            dir: leaf_dir.path().to_path_buf(),
            host: "leaf".into(),
            leaf_listen: String::new(),
            remote_ops: None,
            busd_path: Some(busd),
        },
        agent_bus::DaemonDpConfig {
            dp_port: Some(hub_dp_port),
            ..Default::default()
        },
    )
    .unwrap();

    // Shared per-caller cap = 2 across BOTH Zenoh (`StreamTarget`) AND QUIC (`dp.sock`) (`I4`).
    let shared_caps = SharedStreamCaps::new(4, 2);
    let hub_res: Arc<dyn ServiceResolver> = Arc::new(FnResolver(Box::new(|_c, _s| {
        let (bus_end, mut svc_end) = UnixStream::pair().unwrap();
        std::thread::spawn(move || {
            let mut b = [0u8; 4096];
            while let Ok(n) = svc_end.read(&mut b) {
                if n == 0 || svc_end.write_all(&b[..n]).is_err() {
                    break;
                }
            }
        });
        Ok(ResolvedService {
            stream: bus_end,
            on_close: None,
        })
    })));
    let hub_sock = stream_socket_path(hub_dir.path());
    let leaf_sock = stream_socket_path(leaf_dir.path());
    let mut hub_srv = StreamServer::start_with_dp(
        &hub_sock,
        None,
        StreamServerConfig {
            own_host: "hub".into(),
            bus_dir: hub_dir.path().to_path_buf(),
            connect: make_connector(hub_dir.path().to_path_buf(), "hub".into()),
            serve_target: true,
            resolver: Some(hub_res),
            open_timeout: DEFAULT_STREAM_OPEN_TIMEOUT,
        },
        StreamDpConfig {
            enabled: true,
            is_hub: true,
            dp_port: hub_dp_port,
            shared_caps: Some(Arc::clone(&shared_caps)),
            ..Default::default()
        },
    )
    .unwrap();
    let hub_alive_conn = connect_local(hub_dir.path(), "hub").unwrap();
    let _hub_alive = hub_alive_conn.declare_alive(&subject_alive("hub")).unwrap();

    let mut leaf_srv = StreamServer::start_with_dp(
        &leaf_sock,
        None,
        StreamServerConfig {
            own_host: "leaf".into(),
            bus_dir: leaf_dir.path().to_path_buf(),
            connect: make_connector(leaf_dir.path().to_path_buf(), "leaf".into()),
            serve_target: false,
            resolver: None,
            open_timeout: DEFAULT_STREAM_OPEN_TIMEOUT,
        },
        StreamDpConfig {
            enabled: true,
            is_hub: false,
            dp_port: hub_dp_port,
            ..Default::default()
        },
    )
    .unwrap();

    assert!(
        leaf_srv
            .status_handle()
            .tracker()
            .wait_host_serves_dp("hub", true, TEST_TIMEOUT)
    );
    assert!(
        leaf_srv
            .status_handle()
            .tracker()
            .wait_host_alive("hub", true, TEST_TIMEOUT)
    );

    // 1. Open stream #1 via Zenoh directly (`LinkTracker::open`) -> consumes slot 1/2.
    let z_tracker = Arc::clone(leaf_srv.status_handle().tracker());
    let (z1_app, z1_bridge) = UnixStream::pair().unwrap();
    let z1_opened = z_tracker
        .open("hub", "termd/agents")
        .expect("Zenoh stream #1 must succeed");
    let z1_pump = std::thread::spawn(move || z1_opened.run_pump(z1_bridge, Vec::new()));
    assert_eq!(shared_caps.counts().0, 1);

    // 2. Open stream #2 via QUIC (`dp.sock`) -> consumes slot 2/2.
    let (q1_app, q1_bridge) = UnixStream::pair().unwrap();
    let q1_resp = DpIpcClient::dial(
        &dp_socket_path(leaf_dir.path()),
        &DpDialParams::new("hub", "termd/agents").with_peer_addr(&hub_dp_addr),
        q1_bridge.as_raw_fd(),
    )
    .unwrap();
    assert!(
        matches!(q1_resp, DpIpcResp::Dial { ok: true, .. }),
        "{q1_resp:?}"
    );
    assert_eq!(shared_caps.counts().0, 2);

    // 3. Stream #3 via QUIC MUST be rejected with `too_many` (no fallback).
    let (_q2_app, q2_bridge) = UnixStream::pair().unwrap();
    let q2_resp = DpIpcClient::dial(
        &dp_socket_path(leaf_dir.path()),
        &DpDialParams::new("hub", "termd/agents").with_peer_addr(&hub_dp_addr),
        q2_bridge.as_raw_fd(),
    )
    .unwrap();
    match q2_resp {
        DpIpcResp::Dial {
            ok,
            code,
            fallback_zenoh,
            ..
        } => {
            assert!(!ok);
            assert!(!fallback_zenoh);
            assert_eq!(code, "too_many");
        }
        other => panic!("expected too_many on QUIC #3, got {other:?}"),
    }

    // 4. Stream #3 via Zenoh MUST ALSO be rejected with `too_many`!
    let z2_err = match z_tracker.open("hub", "termd/agents") {
        Ok(_) => panic!("Zenoh #3 must be rejected with too_many"),
        Err(e) => e,
    };
    assert_eq!(z2_err.code, StreamErrorCode::TooMany);

    // 5. Close Zenoh stream #1 -> slot frees -> QUIC stream #3 now succeeds!
    drop(z1_app);
    let _ = z1_pump.join();
    agent_base::await_::until("shared cap drops to 1 after Zenoh close", || {
        let n = shared_caps.counts().0;
        (format!("count={n}"), n == 1)
    });
    let (q3_app, q3_bridge) = UnixStream::pair().unwrap();
    let q3_resp = DpIpcClient::dial(
        &dp_socket_path(leaf_dir.path()),
        &DpDialParams::new("hub", "termd/agents").with_peer_addr(&hub_dp_addr),
        q3_bridge.as_raw_fd(),
    )
    .unwrap();
    assert!(
        matches!(q3_resp, DpIpcResp::Dial { ok: true, .. }),
        "{q3_resp:?}"
    );
    assert_eq!(shared_caps.counts().0, 2);

    // 6. Close both QUIC streams -> shared cap returns cleanly to 0!
    drop(q1_app);
    drop(q3_app);
    agent_base::await_::until("shared cap returns to 0 after QUIC closes", || {
        let n = shared_caps.counts().0;
        (format!("count={n}"), n == 0)
    });

    leaf_srv.stop();
    hub_srv.stop();
    drop(_hub_alive);
    hub_alive_conn.close();
    leaf_d.shutdown();
    hub_d.shutdown();
}

#[test]
fn dp_e2e_startup_failure_preserves_zenoh_control_plane_and_reports_error() {
    let Some(busd) = installed_busd() else {
        return;
    };
    let hub_dir = short_tempdir();
    let _hub_id = init_identity(hub_dir.path(), "hub").unwrap();

    // Hold a UDP port so `agent-busd`'s QUIC listener bind fails (`I2`).
    let blocker = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
    let blocked_addr = blocker.local_addr().unwrap().to_string();

    let hub_d = agent_bus::start_daemon_with_dp(
        DaemonConfig {
            dir: hub_dir.path().to_path_buf(),
            host: "hub".into(),
            leaf_listen: "127.0.0.1:0".into(),
            remote_ops: None,
            busd_path: Some(busd),
        },
        agent_bus::DaemonDpConfig {
            dp_listen: Some(blocked_addr),
            ..Default::default()
        },
    )
    .expect("DP startup failure must NOT prevent agent-busd from starting Zenoh control plane");

    assert!(
        hub_d.dp_addr().is_empty(),
        "dp_addr must be empty on DP bind failure"
    );
    assert!(
        !hub_d.dp_error().is_empty(),
        "dp_error must record the DP startup failure for `agent bus status`"
    );

    // Zenoh control plane works cleanly even with DP down.
    let conn = connect_local(hub_dir.path(), "hub").expect("Zenoh control plane must work");
    let _alive = conn.declare_alive(&subject_alive("hub")).unwrap();
    conn.flush_timeout(TEST_TIMEOUT).unwrap();

    // Verify `agent bus status` formatting reports `failed (...)`.
    let status = super::super::bus::BusDataPlaneStatus {
        error: hub_d.dp_error().to_string(),
        ..Default::default()
    };
    let rendered = super::super::bus::format_data_plane_status(&status);
    assert!(
        rendered.starts_with("failed ("),
        "unexpected status format: {rendered}"
    );

    drop(_alive);
    conn.close();
    hub_d.shutdown();
    drop(blocker);
}
