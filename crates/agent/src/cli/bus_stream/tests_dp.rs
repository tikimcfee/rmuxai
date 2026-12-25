//! Fleet Data Plane (`rmux-dp/1`) end-to-end hermetic integration tests:
//! leaf -> hub QUIC streams, hub -> leaf `OP_DP_NUDGE` wakeup, and `--remote-ops`
//! refusal parity.

use std::io::{BufReader, Read, Write};
use std::net::Shutdown;
use std::os::fd::AsRawFd;
use std::os::unix::net::UnixStream;
use std::path::PathBuf;
use std::sync::{Arc, Mutex, mpsc};

use agent_bus::dp::{DEFAULT_DP_PORT, DpDialParams, DpIpcClient, DpIpcResp, dp_socket_path};
use agent_bus::{
    DaemonConfig, ResolvedService, ServiceResolver, StreamDialError, StreamErrorCode,
    connect_local, init_identity, installed_busd, subject_alive, trust_peer,
};

use super::test_support::{
    FnResolver, TEST_TIMEOUT, dial_stream_sock, make_connector, read_json_line, short_tempdir,
    wait_watch_event,
};
use super::{
    BusServiceResolver, DEFAULT_STREAM_OPEN_TIMEOUT, StreamDpConfig, StreamServer,
    StreamServerConfig, handle_dp_nudge, stream_socket_path,
};

#[test]
fn dp_e2e_leaf_to_hub_quic_stream_fin_drain_and_audit() {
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
    let hub_dp_addr: std::net::SocketAddr = hub_d
        .dp_addr()
        .parse()
        .expect("hub dp_addr must be bound SocketAddr");
    let hub_dp_port = hub_dp_addr.port();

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

    let opened_audit = Arc::new(Mutex::new(Vec::<String>::new()));
    let opened_audit_cl = Arc::clone(&opened_audit);
    let (closed_tx, closed_rx) = mpsc::sync_channel::<String>(8);

    let resolver: Arc<dyn ServiceResolver> = Arc::new(FnResolver(Box::new(move |caller, svc| {
        opened_audit_cl
            .lock()
            .unwrap()
            .push(format!("open:{caller}:{svc}"));
        let tx = closed_tx.clone();
        let caller_owned = caller.to_string();
        let svc_owned = svc.to_string();
        let on_close: agent_bus::stream::StreamCloseHook = Box::new(move |why, _dur| {
            let _ = tx.send(format!("close:{caller_owned}:{svc_owned}:{why}"));
        });
        match svc {
            "echo" => {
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
                    on_close: Some(on_close),
                })
            }
            "restart_err" => {
                // Mimics termd writing `ERROR restart\n` then closing immediately (`I4`).
                let (bus_end, mut svc_end) = UnixStream::pair().unwrap();
                std::thread::spawn(move || {
                    let _ = svc_end.write_all(b"ERROR restart\n");
                    let _ = svc_end.shutdown(Shutdown::Both);
                });
                Ok(ResolvedService {
                    stream: bus_end,
                    on_close: Some(on_close),
                })
            }
            _ => Err(StreamDialError::new(
                StreamErrorCode::NotFound,
                format!("unknown service {svc}"),
            )),
        }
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
            resolver: Some(resolver),
            open_timeout: DEFAULT_STREAM_OPEN_TIMEOUT,
        },
        StreamDpConfig {
            enabled: true,
            is_hub: true,
            dp_port: hub_dp_port,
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

    // Event-driven readiness: wait for `watch_links` hub up AND hub `serves/dp`.
    let mut watch_sock = UnixStream::connect(&leaf_sock).unwrap();
    watch_sock.write_all(b"{\"op\":\"watch_links\"}\n").unwrap();
    let mut watch_r = BufReader::new(watch_sock);
    let _ = wait_watch_event(
        &mut watch_r,
        |v| v["ev"] == "link" && v["host"] == "hub" && v["up"] == true,
        "hub link up",
    );
    assert!(
        leaf_srv
            .status_handle()
            .tracker()
            .wait_host_serves_dp("hub", true, TEST_TIMEOUT),
        "leaf never observed hub serves/dp"
    );

    // 1. Leaf -> hub bidirectional echo over QUIC Data Plane.
    {
        let mut s = dial_stream_sock(&leaf_sock, "hub", "echo");
        s.write_all(b"hello-over-quic").unwrap();
        s.shutdown(Shutdown::Write).unwrap();
        let mut got = Vec::new();
        s.read_to_end(&mut got).unwrap();
        assert_eq!(got, b"hello-over-quic");
    }
    let close_echo = closed_rx
        .recv_timeout(TEST_TIMEOUT)
        .expect("echo close audit hook");
    assert!(
        close_echo.starts_with("close:leaf:echo:"),
        "close_echo = {close_echo}"
    );

    // 2. `ERROR restart\n` FIN drain (`I4`): target writes error line and closes immediately.
    // Uses `dial_stream_sock` (exact 1-byte header read, zero `BufReader` over-read) so
    // bytes coalesced immediately behind `{"ok":true}\n` are never discarded.
    {
        let mut s = dial_stream_sock(&leaf_sock, "hub", "restart_err");
        let mut drained = Vec::new();
        s.read_to_end(&mut drained).unwrap();
        assert_eq!(
            drained, b"ERROR restart\n",
            "FIN drain must preserve full ERROR restart line before EOF"
        );
    }
    let close_restart = closed_rx
        .recv_timeout(TEST_TIMEOUT)
        .expect("restart_err close audit hook");
    assert!(
        close_restart.starts_with("close:leaf:restart_err:"),
        "close_restart = {close_restart}"
    );

    let opened = opened_audit.lock().unwrap().clone();
    assert_eq!(
        opened,
        vec!["open:leaf:echo", "open:leaf:restart_err"],
        "verified caller must propagate into target audit"
    );

    let leaf_stats = DpIpcClient::status(&dp_socket_path(leaf_dir.path())).unwrap();
    let hub_stats = DpIpcClient::status(&dp_socket_path(hub_dir.path())).unwrap();
    assert!(!leaf_stats.listening);
    assert!(hub_stats.listening);
    assert_eq!(hub_stats.listen_addr, hub_d.dp_addr());
    assert!(leaf_stats.streams_opened_total >= 2, "{leaf_stats:?}");
    assert!(hub_stats.streams_opened_total >= 2, "{hub_stats:?}");
    assert_eq!(leaf_stats.fallback_zenoh_total, 0, "{leaf_stats:?}");
    assert_eq!(hub_stats.fallback_zenoh_total, 0, "{hub_stats:?}");

    drop(watch_r);
    leaf_srv.stop();
    hub_srv.stop();
    drop(_hub_alive);
    hub_alive_conn.close();
    leaf_d.shutdown();
    hub_d.shutdown();
}

#[test]
fn dp_e2e_hub_to_leaf_bidirectional_over_idle_leaf_via_dp_nudge() {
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
    trust_peer(
        leaf_dir.path(),
        hub_id.public_bundle(&format!("tls://{}", hub_d.leaf_addr())),
    )
    .unwrap();
    // Leaf starts with default dp_port (not knowing hub's ephemeral UDP port);
    // hub's bound UDP port is delivered dynamically inside `OP_DP_NUDGE`.
    let leaf_d = agent_bus::start_daemon_with_dp(
        DaemonConfig {
            dir: leaf_dir.path().to_path_buf(),
            host: "leaf".into(),
            leaf_listen: String::new(),
            remote_ops: None,
            busd_path: Some(busd),
        },
        agent_bus::DaemonDpConfig::default(),
    )
    .unwrap();

    // Wire leaf's `OP_DP_NUDGE` RPC handler using `agent_service::new_rpc_handler_with`
    // and the real `handle_dp_nudge`.
    let leaf_env = super::super::testenv::TestEnv::new();
    leaf_env
        .ctx
        .set_termd(Arc::new(super::super::testenv::NoTerm));
    let leaf_bus_dir_nudge = leaf_dir.path().to_path_buf();
    let leaf_rpc_handler = Arc::new(agent_service::new_rpc_handler_with(
        Arc::clone(leaf_env.service()),
        agent_service::RpcExtras {
            dp_nudge: Some(Box::new(move |rpc_ctx, req| {
                let Some(caller) = rpc_ctx.caller() else {
                    anyhow::bail!("dp_nudge requires a bus-verified caller");
                };
                handle_dp_nudge(
                    &leaf_bus_dir_nudge,
                    "leaf",
                    true,
                    DEFAULT_DP_PORT,
                    &caller.host,
                    req,
                )
            })),
            ..Default::default()
        },
    ));
    let leaf_rpc_conn = connect_local(leaf_dir.path(), "leaf").unwrap();
    let leaf_rpc = agent_bus::serve_rpc(
        &leaf_rpc_conn,
        "leaf",
        leaf_rpc_handler,
        &[agent_bus::OP_DP_NUDGE],
    )
    .unwrap();
    let _leaf_alive = leaf_rpc_conn.declare_alive(&subject_alive("leaf")).unwrap();
    let hub_alive_conn = connect_local(hub_dir.path(), "hub").unwrap();
    let _hub_alive = hub_alive_conn.declare_alive(&subject_alive("hub")).unwrap();

    let leaf_resolver: Arc<dyn ServiceResolver> = Arc::new(FnResolver(Box::new(|caller, svc| {
        if caller != "hub" || svc != "echo" {
            return Err(StreamDialError::new(
                StreamErrorCode::Refused,
                format!("unexpected caller={caller} svc={svc}"),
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

    let mut leaf_srv = StreamServer::start_with_dp(
        &leaf_sock,
        None,
        StreamServerConfig {
            own_host: "leaf".into(),
            bus_dir: leaf_dir.path().to_path_buf(),
            connect: make_connector(leaf_dir.path().to_path_buf(), "leaf".into()),
            serve_target: true,
            resolver: Some(leaf_resolver),
            open_timeout: DEFAULT_STREAM_OPEN_TIMEOUT,
        },
        StreamDpConfig {
            enabled: true,
            is_hub: false,
            dp_port: DEFAULT_DP_PORT,
            ..Default::default()
        },
    )
    .unwrap();

    let mut hub_srv = StreamServer::start_with_dp(
        &hub_sock,
        None,
        StreamServerConfig {
            own_host: "hub".into(),
            bus_dir: hub_dir.path().to_path_buf(),
            connect: make_connector(hub_dir.path().to_path_buf(), "hub".into()),
            serve_target: false,
            resolver: None,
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

    let mut watch_sock = UnixStream::connect(&hub_sock).unwrap();
    watch_sock.write_all(b"{\"op\":\"watch_links\"}\n").unwrap();
    let mut watch_r = BufReader::new(watch_sock);
    let _ = wait_watch_event(
        &mut watch_r,
        |v| v["ev"] == "link" && v["host"] == "leaf" && v["up"] == true,
        "leaf link up on hub",
    );
    assert!(
        hub_srv
            .status_handle()
            .tracker()
            .wait_host_serves_dp("leaf", true, TEST_TIMEOUT),
        "hub never observed leaf serves/dp"
    );

    // Confirm both endpoints start completely idle (zero open QUIC connections).
    assert_eq!(
        DpIpcClient::status(&dp_socket_path(hub_dir.path()))
            .unwrap()
            .active_connections,
        0
    );
    assert_eq!(
        DpIpcClient::status(&dp_socket_path(leaf_dir.path()))
            .unwrap()
            .active_connections,
        0
    );

    // Hub dials idle leaf over `stream.sock`: triggers Zenoh `OP_DP_NUDGE` ->
    // leaf dials hub -> event-driven inbound await completes -> QUIC echo flows!
    {
        let mut s = dial_stream_sock(&hub_sock, "leaf", "echo");
        s.write_all(b"hub-to-leaf-via-nudge").unwrap();
        s.shutdown(Shutdown::Write).unwrap();
        let mut got = Vec::new();
        s.read_to_end(&mut got).unwrap();
        assert_eq!(got, b"hub-to-leaf-via-nudge");
    }

    let hub_stats = DpIpcClient::status(&dp_socket_path(hub_dir.path())).unwrap();
    let leaf_stats = DpIpcClient::status(&dp_socket_path(leaf_dir.path())).unwrap();
    assert!(hub_stats.streams_opened_total >= 1, "{hub_stats:?}");
    assert!(leaf_stats.streams_opened_total >= 1, "{leaf_stats:?}");
    assert_eq!(hub_stats.fallback_zenoh_total, 0, "{hub_stats:?}");
    assert_eq!(leaf_stats.fallback_zenoh_total, 0, "{leaf_stats:?}");

    drop(watch_r);
    hub_srv.stop();
    leaf_srv.stop();
    leaf_rpc.stop();
    drop(_leaf_alive);
    drop(_hub_alive);
    leaf_rpc_conn.close();
    hub_alive_conn.close();
    leaf_d.shutdown();
    hub_d.shutdown();
}

#[test]
fn dp_e2e_remote_ops_excluding_stream_and_transcript_refuses_quic_open() {
    let Some(busd) = installed_busd() else {
        return;
    };

    // Part 1: `--remote-ops` excluding `stream` -> `serve_target: false` refuses QUIC open (`I3`).
    {
        let hub_dir = short_tempdir();
        let leaf_dir = short_tempdir();
        let hub_id = init_identity(hub_dir.path(), "hub").unwrap();
        let leaf_id = init_identity(leaf_dir.path(), "leaf").unwrap();
        trust_peer(hub_dir.path(), leaf_id.public_bundle("")).unwrap();

        let ops_no_stream: Vec<String> = agent_bus::DEFAULT_REMOTE_OPS
            .iter()
            .filter(|op| **op != agent_bus::OP_STREAM)
            .map(|s| (*s).to_string())
            .collect();
        let hub_serves_stream = super::super::bus::remote_ops_serves_stream(&ops_no_stream);
        assert!(
            !hub_serves_stream,
            "ops_no_stream must derive serve_target == false"
        );
        let hub_d = agent_bus::start_daemon_with_dp(
            DaemonConfig {
                dir: hub_dir.path().to_path_buf(),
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
                busd_path: Some(busd.clone()),
            },
            agent_bus::DaemonDpConfig {
                dp_port: Some(hub_dp_port),
                ..Default::default()
            },
        )
        .unwrap();

        // Pass a REAL accepting resolver alongside `serve_target` derived from
        // `--remote-ops` (`T1`): if `cfg.serve_target &&` were removed from
        // `DpBridge::start`, this resolver would be registered and the QUIC
        // dial below would succeed instead of being refused!
        let real_resolver: Arc<dyn ServiceResolver> = Arc::new(FnResolver(Box::new(|_c, _s| {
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
                serve_target: hub_serves_stream,
                resolver: Some(real_resolver),
                open_timeout: DEFAULT_STREAM_OPEN_TIMEOUT,
            },
            StreamDpConfig {
                enabled: true,
                is_hub: true,
                dp_port: hub_dp_port,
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
                .wait_host_serves_dp("hub", true, TEST_TIMEOUT),
            "leaf never observed hub serves/dp"
        );

        // Via `stream.sock`: refused up front as `not_ready` because hub does not declare `serves/stream`.
        {
            let mut s = UnixStream::connect(&leaf_sock).unwrap();
            s.set_read_timeout(Some(TEST_TIMEOUT)).unwrap();
            s.write_all(b"{\"op\":\"dial\",\"host\":\"hub\",\"service\":\"termd/agents\"}\n")
                .unwrap();
            let mut r = BufReader::new(s);
            let rep = read_json_line(&mut r);
            assert_eq!(rep["ok"], false, "{rep}");
            assert_eq!(rep["code"], "not_ready", "{rep}");
        }

        // Direct QUIC dial (bypassing `serves/stream` gate): hub MUST refuse at QUIC layer
        // with `code: "refused", fallback_zenoh: false` (`I3`).
        let (_v_app, v_bridge) = UnixStream::pair().unwrap();
        let resp = DpIpcClient::dial(
            &dp_socket_path(leaf_dir.path()),
            &DpDialParams::new("hub", "termd/agents").with_peer_addr(&hub_dp_addr),
            v_bridge.as_raw_fd(),
        )
        .unwrap();
        match resp {
            DpIpcResp::Dial {
                ok,
                code,
                fallback_zenoh,
                ..
            } => {
                assert!(!ok);
                assert!(
                    !fallback_zenoh,
                    "remote refusal must NOT fall back to Zenoh"
                );
                assert_eq!(code, "refused");
            }
            other => panic!("unexpected dp.sock reply: {other:?}"),
        }
        let st = DpIpcClient::status(&dp_socket_path(leaf_dir.path())).unwrap();
        assert_eq!(st.fallback_zenoh_total, 0, "{st:?}");

        leaf_srv.stop();
        hub_srv.stop();
        drop(_hub_alive);
        hub_alive_conn.close();
        leaf_d.shutdown();
        hub_d.shutdown();
    }

    // Part 2: Real `BusServiceResolver` enforces `serve_remote_transcript: false` and
    // `serve_non_agent_namespaces: false` identically over QUIC without Zenoh fallback.
    {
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

        let hub_d = agent_bus::start_daemon_with_dp(
            DaemonConfig {
                dir: hub_dir.clone(),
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

        let resolver: Arc<dyn ServiceResolver> = Arc::new(
            BusServiceResolver::new("hub".into(), false, Arc::clone(hub_env.service()))
                .with_serve_remote_transcript(false),
        );
        let hub_sock = stream_socket_path(&hub_dir);
        let leaf_sock = stream_socket_path(leaf_dir.path());
        let mut hub_srv = StreamServer::start_with_dp(
            &hub_sock,
            None,
            StreamServerConfig {
                own_host: "hub".into(),
                bus_dir: hub_dir.clone(),
                connect: make_connector(hub_dir.clone(), "hub".into()),
                serve_target: true,
                resolver: Some(resolver),
                open_timeout: DEFAULT_STREAM_OPEN_TIMEOUT,
            },
            StreamDpConfig {
                enabled: true,
                is_hub: true,
                dp_port: hub_dp_port,
                ..Default::default()
            },
        )
        .unwrap();
        let hub_alive_conn = connect_local(&hub_dir, "hub").unwrap();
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

        let mut watch_sock = UnixStream::connect(&leaf_sock).unwrap();
        watch_sock.write_all(b"{\"op\":\"watch_links\"}\n").unwrap();
        let mut watch_r = BufReader::new(watch_sock);
        let _ = wait_watch_event(
            &mut watch_r,
            |v| v["ev"] == "link" && v["host"] == "hub" && v["up"] == true,
            "hub link up for resolver gate",
        );
        assert!(
            leaf_srv
                .status_handle()
                .tracker()
                .wait_host_serves_dp("hub", true, TEST_TIMEOUT)
        );

        // 2a. `transcript/helper` denied when `OP_TRANSCRIPT` is disabled -> `not_ready`, 0 fallback.
        {
            let mut s = UnixStream::connect(&leaf_sock).unwrap();
            s.set_read_timeout(Some(TEST_TIMEOUT)).unwrap();
            s.write_all(b"{\"op\":\"dial\",\"host\":\"hub\",\"service\":\"transcript/helper\"}\n")
                .unwrap();
            let mut r = BufReader::new(s);
            let rep = read_json_line(&mut r);
            assert_eq!(rep["ok"], false, "{rep}");
            assert_eq!(rep["code"], "not_ready", "{rep}");
        }

        // 2b. `termd/default` denied when `--non-agent-namespaces off` -> `refused`, 0 fallback.
        {
            let mut s = UnixStream::connect(&leaf_sock).unwrap();
            s.set_read_timeout(Some(TEST_TIMEOUT)).unwrap();
            s.write_all(b"{\"op\":\"dial\",\"host\":\"hub\",\"service\":\"termd/default\"}\n")
                .unwrap();
            let mut r = BufReader::new(s);
            let rep = read_json_line(&mut r);
            assert_eq!(rep["ok"], false, "{rep}");
            assert_eq!(rep["code"], "refused", "{rep}");
        }

        let st = DpIpcClient::status(&dp_socket_path(leaf_dir.path())).unwrap();
        assert_eq!(st.fallback_zenoh_total, 0, "{st:?}");

        drop(watch_r);
        leaf_srv.stop();
        hub_srv.stop();
        drop(_hub_alive);
        hub_alive_conn.close();
        leaf_d.shutdown();
        hub_d.shutdown();
    }
}
