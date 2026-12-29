//! Unit and end-to-end tests for `BusServiceResolver` allowlisting and real
//! `g3d-termd` streaming over `stream.sock` (single-hop and two-hop).

use std::io::{BufReader, Write};
use std::os::unix::fs::PermissionsExt;
use std::os::unix::net::UnixStream;
use std::sync::Arc;

use agent_bus::{
    DaemonConfig, ServiceResolver, StreamErrorCode, connect_local, init_identity, installed_busd,
    start_daemon, subject_alive, trust_peer,
};
use agent_store::{Store, Time};

use super::test_support::{
    TEST_TIMEOUT, dial_stream_sock, make_connector, short_tempdir, wait_watch_event,
};
use super::{
    BusServiceResolver, DEFAULT_STREAM_OPEN_TIMEOUT, StreamServer, StreamServerConfig,
    stream_socket_path,
};

#[test]
fn termd_resolver_allowlist_namespaces_unsafe_dir_and_audit() {
    let guard = agent_termd::testing::setup();
    let db_dir = short_tempdir();
    let missing_bin = db_dir.path().join("no-such-g3d-termd");
    let cfg = agent_base::config::Config {
        termd_namespace: "agents".into(),
        termd_binary: missing_bin.to_string_lossy().into_owned(),
        database_path: db_dir
            .path()
            .join("rmuxai.db")
            .to_string_lossy()
            .into_owned(),
        log_dir: db_dir.path().join("logs").to_string_lossy().into_owned(),
        state_dir: db_dir.path().join("state").to_string_lossy().into_owned(),
        session_prefix: "agent-".into(),
        host: "hub".into(),
        ..Default::default()
    };
    cfg.ensure_dirs().unwrap();
    let store = Arc::new(Store::open(&cfg.database_path).unwrap());
    let termd = Arc::new(
        agent_termd::Client::new(agent_termd::Options {
            namespace: "agents".into(),
            ..Default::default()
        })
        .unwrap(),
    );
    let svc = Arc::new(agent_service::AgentService::new(
        cfg,
        Arc::clone(&store),
        termd,
        Arc::new(agent_backend::new_registry()),
        "test-build",
    ));
    let resolver_off = BusServiceResolver::new("hub".into(), false, Arc::clone(&svc));
    let resolver_on = BusServiceResolver::new("hub".into(), true, Arc::clone(&svc));

    // Non-termd services return not_found.
    for bad in ["", "echo", "ssh", "termd", "../bus.sock", "TERMD/agents"] {
        let err = resolver_on.connect("leaf", bad).err().unwrap();
        assert_eq!(
            err.code,
            StreamErrorCode::NotFound,
            "service={bad:?}: {err}"
        );
    }

    // Invalid namespace names (including `.`, `..`, leading `-`, `/`, spaces, >64 chars) return refused.
    let long_ns = format!("termd/{}", "a".repeat(65));
    for bad in [
        "termd/",
        "termd/.",
        "termd/..",
        "termd/-dash",
        "termd/--daemon",
        "termd/a/b",
        "termd/bad name",
        "termd/bad:ns",
        long_ns.as_str(),
    ] {
        let err = resolver_on.connect("leaf", bad).err().unwrap();
        assert_eq!(err.code, StreamErrorCode::Refused, "service={bad:?}: {err}");
    }

    // `--non-agent-namespaces off` refuses non-agent namespaces while allowing agents.
    for ns in ["termd/rs-stage", "termd/default", "termd/wall"] {
        let err = resolver_off.connect("leaf", ns).err().unwrap();
        assert_eq!(err.code, StreamErrorCode::Refused, "service={ns:?}: {err}");
        assert!(
            err.message.contains("--non-agent-namespaces"),
            "expected flag hint in {err}"
        );
    }
    let err = resolver_off.connect("leaf", "termd/agents").err().unwrap();
    assert_eq!(
        err.code,
        StreamErrorCode::NotFound,
        "unstarted agents namespace must return not_found when g3d-termd cannot start, got {err}"
    );
    let db_dir_str = db_dir.path().to_string_lossy();
    assert!(
        !err.message.contains(db_dir_str.as_ref()) && !err.message.contains("no-such-g3d-termd"),
        "start-failure error must not leak local binary paths: {err}"
    );

    // A non-default validated namespace is allowed iff a stored agent lives
    // in it; deleting that agent immediately returns to refused.
    let err = resolver_off.connect("leaf", "termd/team-a").err().unwrap();
    assert_eq!(err.code, StreamErrorCode::Refused, "{err}");
    store
        .create_agent(&agent_store::Agent {
            name: "w".into(),
            session_name: "agent-w".into(),
            backend: "shell".into(),
            namespace: "team-a".into(),
            created_at: Time::now(),
            ..Default::default()
        })
        .unwrap();
    let err = resolver_off.connect("leaf", "termd/team-a").err().unwrap();
    assert_eq!(
        err.code,
        StreamErrorCode::NotFound,
        "stored agent namespace must be allowed (unstarted -> not_found), got {err}"
    );
    store.delete_agent("w").unwrap();
    let err = resolver_off.connect("leaf", "termd/team-a").err().unwrap();
    assert_eq!(
        err.code,
        StreamErrorCode::Refused,
        "deleted agent namespace must immediately return refused, got {err}"
    );

    // Unsafe socket directory (mode 0755) must be refused without leaking
    // local socket paths to the remote caller.
    std::fs::set_permissions(guard.dir(), std::fs::Permissions::from_mode(0o755)).unwrap();
    let err = resolver_on.connect("leaf", "termd/agents").err().unwrap();
    std::fs::set_permissions(guard.dir(), std::fs::Permissions::from_mode(0o700)).unwrap();
    assert_eq!(
        err.code,
        StreamErrorCode::Refused,
        "0755 socket dir must be refused, got {err}"
    );
    let dir_str = guard.dir().to_string_lossy();
    assert!(
        !err.message.contains(dir_str.as_ref()) && !err.message.contains("termd.sock"),
        "resolver error must not leak local socket path: {err}"
    );
}

#[test]
fn stream_sock_e2e_real_g3d_termd_and_command_log() {
    crate::require_termd!();
    let Some(busd) = installed_busd() else {
        return;
    };
    let env = crate::cli::testenv::TestEnv::with_termd();
    let termd = env.termd_ops();
    let ns = termd.namespace().to_string();
    let session = "bs-e2e-term";
    termd
        .create_session(session, &std::collections::HashMap::new())
        .unwrap();

    let hub_dir = short_tempdir();
    let leaf_dir = short_tempdir();
    let hub_id = init_identity(hub_dir.path(), "hub").unwrap();
    let leaf_id = init_identity(leaf_dir.path(), "leaf").unwrap();
    trust_peer(hub_dir.path(), leaf_id.public_bundle("")).unwrap();
    let hub_d = start_daemon(DaemonConfig {
        dir: hub_dir.path().to_path_buf(),
        host: "hub".into(),
        leaf_listen: "127.0.0.1:0".into(),
        remote_ops: None,
        busd_path: Some(busd.clone()),
    })
    .unwrap();
    trust_peer(
        leaf_dir.path(),
        hub_id.public_bundle(&format!("tls://{}", hub_d.leaf_addr())),
    )
    .unwrap();
    let leaf_d = start_daemon(DaemonConfig {
        dir: leaf_dir.path().to_path_buf(),
        host: "leaf".into(),
        leaf_listen: String::new(),
        remote_ops: None,
        busd_path: Some(busd),
    })
    .unwrap();

    let store = Arc::clone(env.ctx.store().unwrap());
    let resolver: Arc<dyn ServiceResolver> = Arc::new(
        BusServiceResolver::new("hub".into(), true, Arc::clone(env.service()))
            .with_build_id("test-build".into()),
    );
    let hub_sock = stream_socket_path(hub_dir.path());
    let leaf_sock = stream_socket_path(leaf_dir.path());
    let mut hub_srv = StreamServer::start_with_lock(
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
    )
    .unwrap();
    let hub_conn = connect_local(hub_dir.path(), "hub").unwrap();
    let _hub_alive = hub_conn.declare_alive(&subject_alive("hub")).unwrap();
    hub_conn.flush().unwrap();

    let mut leaf_srv = StreamServer::start_with_lock(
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
    )
    .unwrap();

    // Wait via watch_links until leaf sees hub up.
    let mut watch_sock = UnixStream::connect(&leaf_sock).unwrap();
    watch_sock.write_all(b"{\"op\":\"watch_links\"}\n").unwrap();
    let mut watch_r = BufReader::new(watch_sock);
    wait_watch_event(
        &mut watch_r,
        |v| v["ev"] == "link" && v["host"] == "hub" && v["up"] == true,
        "hub link up",
    );

    let service = format!("termd/{ns}");
    let stream_sock = dial_stream_sock(&leaf_sock, "hub", &service);

    // Speak real g3d-termd wire protocol directly over stream.sock!
    let mut client = g3d::Client::handshake(stream_sock, "bus-stream-e2e").expect("g3d handshake");
    assert!(client.welcome.proto[0] >= 1);

    let hub_counts = hub_srv.counts();
    assert_eq!(hub_counts.incoming, 1);
    assert_eq!(hub_counts.by_caller.get("leaf").copied(), Some(1));
    let leaf_counts = leaf_srv.counts();
    assert_eq!(leaf_counts.outgoing, 1);
    assert_eq!(leaf_counts.by_host.get("hub").copied(), Some(1));

    let list: g3d_wire::ListReply = client.request(g3d_wire::Op::List).expect("g3d Op::List");
    assert!(
        list.terminals.iter().any(|t| t.id == session),
        "expected {session} in {:?}",
        list.terminals
    );

    let sub: g3d_wire::SubscribeReply = client
        .request(g3d_wire::Op::Subscribe(g3d_wire::Subscribe {
            id: session.into(),
            mode: g3d_wire::Mode::Raw,
            role: g3d_wire::Role::Attach,
            cols: None,
            rows: None,
            if_vacant: None,
            transient: None,
            lease: None,
            flow: Some(g3d_wire::Flow::Lossy),
            history_rows: Some(100),
            viewport: None,
            state_events: None,
            suspended: None,
            last_created_at: None,
            pace_hz: None,
        }))
        .expect("g3d Op::Subscribe");

    let marker = "BUS_STREAM_TERMD_E2E_SECRET_42";
    client
        .input(sub.handle, format!("echo {marker}\n").as_bytes())
        .expect("g3d input");

    let deadline = std::time::Instant::now() + TEST_TIMEOUT;
    let mut seen = Vec::new();
    loop {
        assert!(
            std::time::Instant::now() < deadline,
            "timed out waiting for PTY output {marker}; got: {:?}",
            String::from_utf8_lossy(&seen)
        );
        let f = client.read_frame().expect("reading g3d frame");
        if matches!(
            f.ty,
            g3d_wire::frame::ty::OUTPUT | g3d_wire::frame::ty::REPAINT
        ) && f.stream == sub.handle
        {
            seen.extend_from_slice(&f.payload);
            if seen.windows(marker.len()).any(|w| w == marker.as_bytes()) {
                break;
            }
        }
    }

    drop(client);
    // Wait for hub's close audit row to land (after pump tears down on client close).
    agent_base::await_::until("stream close command_log row", || {
        let rows = store
            .list_commands(&agent_store::CommandFilter::default())
            .unwrap_or_default();
        let has_close = rows.iter().any(|r| {
            r.args.len() >= 5
                && r.args[0] == "stream"
                && r.args[1] == "close"
                && r.args[2] == service
                && r.args[3] == "--from"
                && r.args[4] == "leaf"
        });
        (format!("rows={}", rows.len()), has_close)
    });

    let rows = store
        .list_commands(&agent_store::CommandFilter::default())
        .unwrap();
    assert!(
        rows.iter().any(|r| {
            r.host == "hub"
                && r.build == "test-build"
                && r.args == ["stream", "open", service.as_str(), "--from", "leaf"]
        }),
        "missing stream open audit row in {rows:?}"
    );
    assert!(
        rows.iter()
            .all(|r| !r.args.iter().any(|a| a.contains(marker))),
        "stream payload leaked into command_log: {rows:?}"
    );

    let _ = termd.kill_session(session);
    drop(watch_r);
    leaf_srv.stop();
    hub_srv.stop();
    hub_conn.close();
    leaf_d.shutdown();
    hub_d.shutdown();
}

/// Two-hop (`leaf-a -> hub -> leaf-b`) real `g3d-termd` open over
/// `stream.sock` repeated 20 times: as soon as `{"ok":true}\n` arrives,
/// `leaf-a` writes `HELLO` via `g3d::Client::handshake` and must always
/// receive `WELCOME` with zero lost first frame or `seq` gap.
#[test]
fn stream_sock_two_hop_real_g3d_termd_20_runs() {
    crate::require_termd!();
    let Some(busd) = installed_busd() else {
        return;
    };
    let env = crate::cli::testenv::TestEnv::with_termd();
    let termd = env.termd_ops();
    let ns = termd.namespace().to_string();
    let session = "bs-twohop-term";
    termd
        .create_session(session, &std::collections::HashMap::new())
        .unwrap();

    let hub_dir = short_tempdir();
    let leaf_a_dir = short_tempdir();
    let leaf_b_dir = short_tempdir();
    let hub_id = init_identity(hub_dir.path(), "hub").unwrap();
    let leaf_a_id = init_identity(leaf_a_dir.path(), "leaf-a").unwrap();
    let leaf_b_id = init_identity(leaf_b_dir.path(), "leaf-b").unwrap();
    trust_peer(hub_dir.path(), leaf_a_id.public_bundle("")).unwrap();
    trust_peer(hub_dir.path(), leaf_b_id.public_bundle("")).unwrap();

    let hub_d = start_daemon(DaemonConfig {
        dir: hub_dir.path().to_path_buf(),
        host: "hub".into(),
        leaf_listen: "127.0.0.1:0".into(),
        remote_ops: None,
        busd_path: Some(busd.clone()),
    })
    .unwrap();
    let hub_url = format!("tls://{}", hub_d.leaf_addr());
    trust_peer(leaf_a_dir.path(), hub_id.public_bundle(&hub_url)).unwrap();
    trust_peer(leaf_b_dir.path(), hub_id.public_bundle(&hub_url)).unwrap();

    let leaf_a_d = start_daemon(DaemonConfig {
        dir: leaf_a_dir.path().to_path_buf(),
        host: "leaf-a".into(),
        leaf_listen: String::new(),
        remote_ops: None,
        busd_path: Some(busd.clone()),
    })
    .unwrap();
    let leaf_b_d = start_daemon(DaemonConfig {
        dir: leaf_b_dir.path().to_path_buf(),
        host: "leaf-b".into(),
        leaf_listen: String::new(),
        remote_ops: None,
        busd_path: Some(busd),
    })
    .unwrap();

    let resolver: Arc<dyn ServiceResolver> = Arc::new(
        BusServiceResolver::new("leaf-b".into(), true, Arc::clone(env.service()))
            .with_build_id("test-build".into()),
    );
    let leaf_a_sock = stream_socket_path(leaf_a_dir.path());
    let leaf_b_sock = stream_socket_path(leaf_b_dir.path());

    let mut leaf_b_srv = StreamServer::start_with_lock(
        &leaf_b_sock,
        None,
        StreamServerConfig {
            own_host: "leaf-b".into(),
            bus_dir: leaf_b_dir.path().to_path_buf(),
            connect: make_connector(leaf_b_dir.path().to_path_buf(), "leaf-b".into()),
            serve_target: true,
            resolver: Some(resolver),
            open_timeout: DEFAULT_STREAM_OPEN_TIMEOUT,
        },
    )
    .unwrap();
    let leaf_b_conn = connect_local(leaf_b_dir.path(), "leaf-b").unwrap();
    let _leaf_b_alive = leaf_b_conn.declare_alive(&subject_alive("leaf-b")).unwrap();
    leaf_b_conn.flush().unwrap();

    let mut leaf_a_srv = StreamServer::start_with_lock(
        &leaf_a_sock,
        None,
        StreamServerConfig {
            own_host: "leaf-a".into(),
            bus_dir: leaf_a_dir.path().to_path_buf(),
            connect: make_connector(leaf_a_dir.path().to_path_buf(), "leaf-a".into()),
            serve_target: false,
            resolver: None,
            open_timeout: DEFAULT_STREAM_OPEN_TIMEOUT,
        },
    )
    .unwrap();

    let mut watch_sock = UnixStream::connect(&leaf_a_sock).unwrap();
    watch_sock.write_all(b"{\"op\":\"watch_links\"}\n").unwrap();
    let mut watch_r = BufReader::new(watch_sock);
    wait_watch_event(
        &mut watch_r,
        |v| v["ev"] == "link" && v["host"] == "leaf-b" && v["up"] == true,
        "leaf-a sees leaf-b up via hub",
    );

    let service = format!("termd/{ns}");
    for run in 0..20 {
        let sock = dial_stream_sock(&leaf_a_sock, "leaf-b", &service);
        let mut client = g3d::Client::handshake(sock, &format!("two-hop-{run}"))
            .unwrap_or_else(|e| panic!("run {run}: HELLO -> WELCOME failed: {e}"));
        let list: g3d_wire::ListReply = client
            .request(g3d_wire::Op::List)
            .unwrap_or_else(|e| panic!("run {run}: Op::List failed: {e}"));
        assert!(
            list.terminals.iter().any(|t| t.id == session),
            "run {run}: missing {session}"
        );
        drop(client);
    }

    let _ = termd.kill_session(session);
    drop(watch_r);
    leaf_a_srv.stop();
    leaf_b_srv.stop();
    leaf_b_conn.close();
    leaf_a_d.shutdown();
    leaf_b_d.shutdown();
    hub_d.shutdown();
}

#[test]
fn termd_resolver_fresh_host_autostarts_default_and_respects_policy() {
    crate::require_termd!();
    struct StopOnDrop(std::path::PathBuf);
    impl Drop for StopOnDrop {
        fn drop(&mut self) {
            agent_termd::testing::stop_all(&self.0);
        }
    }

    let mut srv = agent_termd::testing::setup();
    let fresh_dir = srv.dir().join("fresh");
    srv.env().set("G3D_TERMD_DIR", &fresh_dir);
    srv.env().set(agent_termd::TEST_SERVER_ENV, &fresh_dir);
    let _cleanup = StopOnDrop(fresh_dir.clone());
    assert!(!fresh_dir.exists());
    assert!(
        agent_termd::running_termd_namespaces().unwrap().is_empty(),
        "fresh host must report no running termd namespaces before dial"
    );

    let db_dir = short_tempdir();
    let cfg = agent_base::config::Config {
        termd_namespace: "agents".into(),
        database_path: db_dir
            .path()
            .join("rmuxai.db")
            .to_string_lossy()
            .into_owned(),
        log_dir: db_dir.path().join("logs").to_string_lossy().into_owned(),
        state_dir: db_dir.path().join("state").to_string_lossy().into_owned(),
        session_prefix: "agent-".into(),
        host: "fresh-host".into(),
        ..Default::default()
    };
    cfg.ensure_dirs().unwrap();
    let store = Arc::new(Store::open(&cfg.database_path).unwrap());
    let termd = Arc::new(
        agent_termd::Client::new(agent_termd::Options {
            namespace: "agents".into(),
            ..Default::default()
        })
        .unwrap(),
    );
    let svc = Arc::new(agent_service::AgentService::new(
        cfg,
        Arc::clone(&store),
        termd,
        Arc::new(agent_backend::new_registry()),
        "test-build",
    ));
    let resolver_off = BusServiceResolver::new("fresh-host".into(), false, Arc::clone(&svc));
    let resolver_on = BusServiceResolver::new("fresh-host".into(), true, Arc::clone(&svc));

    // `--non-agent-namespaces off` must refuse `termd/default` BEFORE spawning g3d-termd.
    let err = resolver_off
        .connect("stage-client", "termd/default")
        .err()
        .unwrap();
    assert_eq!(err.code, StreamErrorCode::Refused, "{err}");
    assert!(
        !fresh_dir.exists(),
        "disallowed namespace must not create socket dir or spawn g3d-termd"
    );

    // `--non-agent-namespaces on` auto-starts `g3d-termd --ns=default --daemon` on demand.
    let resolved = resolver_on
        .connect("stage-client", "termd/default")
        .expect("fresh-host dial of termd/default must auto-start g3d-termd");
    assert!(fresh_dir.is_dir());
    let mut client = g3d::Client::handshake(resolved.stream, "fresh-host-resolver").unwrap();
    let list: g3d_wire::ListReply = client.request(g3d_wire::Op::List).unwrap();
    assert!(list.terminals.is_empty());
    drop(client);

    // Live discovery now sees the auto-started `default` namespace.
    assert_eq!(
        agent_termd::running_termd_namespaces().unwrap(),
        vec!["default".to_string()]
    );

    // A second dial reuses the running daemon seamlessly.
    let resolved2 = resolver_on
        .connect("stage-client", "termd/default")
        .expect("second dial must reuse running default daemon");
    let mut client2 = g3d::Client::handshake(resolved2.stream, "fresh-host-resolver-2").unwrap();
    let _: serde_json::Value = client2.request(g3d_wire::Op::Ping).unwrap();
}

#[test]
fn stream_sock_e2e_fresh_host_autostarts_default_termd() {
    crate::require_termd!();
    let Some(busd) = installed_busd() else {
        return;
    };
    struct StopOnDrop(std::path::PathBuf);
    impl Drop for StopOnDrop {
        fn drop(&mut self) {
            agent_termd::testing::stop_all(&self.0);
        }
    }

    let mut srv = agent_termd::testing::setup();
    let fresh_dir = srv.dir().join("fresh-e2e");
    srv.env().set("G3D_TERMD_DIR", &fresh_dir);
    srv.env().set(agent_termd::TEST_SERVER_ENV, &fresh_dir);
    let _cleanup = StopOnDrop(fresh_dir.clone());
    assert!(!fresh_dir.exists());

    let (ns_tx, ns_rx) = std::sync::mpsc::channel();
    let _ns_watch = crate::cli::bus_termd_ns::TermdNsWatcher::start(move |set| {
        let _ = ns_tx.send(set.to_vec());
    })
    .unwrap();

    let db_dir = short_tempdir();
    let cfg = agent_base::config::Config {
        termd_namespace: "agents".into(),
        database_path: db_dir
            .path()
            .join("rmuxai.db")
            .to_string_lossy()
            .into_owned(),
        log_dir: db_dir.path().join("logs").to_string_lossy().into_owned(),
        state_dir: db_dir.path().join("state").to_string_lossy().into_owned(),
        session_prefix: "agent-".into(),
        host: "fresh-hub".into(),
        ..Default::default()
    };
    cfg.ensure_dirs().unwrap();
    let store = Arc::new(Store::open(&cfg.database_path).unwrap());
    let termd = Arc::new(
        agent_termd::Client::new(agent_termd::Options {
            namespace: "agents".into(),
            ..Default::default()
        })
        .unwrap(),
    );
    let svc = Arc::new(agent_service::AgentService::new(
        cfg,
        Arc::clone(&store),
        termd,
        Arc::new(agent_backend::new_registry()),
        "test-build",
    ));

    let hub_dir = short_tempdir();
    let leaf_dir = short_tempdir();
    let hub_id = init_identity(hub_dir.path(), "fresh-hub").unwrap();
    let leaf_id = init_identity(leaf_dir.path(), "stage-leaf").unwrap();
    trust_peer(hub_dir.path(), leaf_id.public_bundle("")).unwrap();
    let hub_d = start_daemon(DaemonConfig {
        dir: hub_dir.path().to_path_buf(),
        host: "fresh-hub".into(),
        leaf_listen: "127.0.0.1:0".into(),
        remote_ops: None,
        busd_path: Some(busd.clone()),
    })
    .unwrap();
    trust_peer(
        leaf_dir.path(),
        hub_id.public_bundle(&format!("tls://{}", hub_d.leaf_addr())),
    )
    .unwrap();
    let leaf_d = start_daemon(DaemonConfig {
        dir: leaf_dir.path().to_path_buf(),
        host: "stage-leaf".into(),
        leaf_listen: String::new(),
        remote_ops: None,
        busd_path: Some(busd),
    })
    .unwrap();

    let resolver: Arc<dyn ServiceResolver> = Arc::new(
        BusServiceResolver::new("fresh-hub".into(), true, Arc::clone(&svc))
            .with_build_id("test-build".into()),
    );
    let hub_sock = stream_socket_path(hub_dir.path());
    let leaf_sock = stream_socket_path(leaf_dir.path());
    let mut hub_srv = StreamServer::start_with_lock(
        &hub_sock,
        None,
        StreamServerConfig {
            own_host: "fresh-hub".into(),
            bus_dir: hub_dir.path().to_path_buf(),
            connect: make_connector(hub_dir.path().to_path_buf(), "fresh-hub".into()),
            serve_target: true,
            resolver: Some(resolver),
            open_timeout: DEFAULT_STREAM_OPEN_TIMEOUT,
        },
    )
    .unwrap();
    let hub_conn = connect_local(hub_dir.path(), "fresh-hub").unwrap();
    let _hub_alive = hub_conn.declare_alive(&subject_alive("fresh-hub")).unwrap();
    hub_conn.flush().unwrap();

    let mut leaf_srv = StreamServer::start_with_lock(
        &leaf_sock,
        None,
        StreamServerConfig {
            own_host: "stage-leaf".into(),
            bus_dir: leaf_dir.path().to_path_buf(),
            connect: make_connector(leaf_dir.path().to_path_buf(), "stage-leaf".into()),
            serve_target: false,
            resolver: None,
            open_timeout: DEFAULT_STREAM_OPEN_TIMEOUT,
        },
    )
    .unwrap();

    let mut watch_sock = UnixStream::connect(&leaf_sock).unwrap();
    watch_sock.write_all(b"{\"op\":\"watch_links\"}\n").unwrap();
    let mut watch_r = BufReader::new(watch_sock);
    wait_watch_event(
        &mut watch_r,
        |v| v["ev"] == "link" && v["host"] == "fresh-hub" && v["up"] == true,
        "fresh-hub link up",
    );

    // Dial `termd/default` on `fresh-hub` before any g3d-termd has ever been started.
    let stream_sock = dial_stream_sock(&leaf_sock, "fresh-hub", "termd/default");
    let mut client = g3d::Client::handshake(stream_sock, "stage-fresh-e2e")
        .expect("g3d handshake over auto-started default daemon");

    let session = "fresh-shell";
    let _: serde_json::Value = client
        .request(g3d_wire::Op::Create(g3d_wire::Create {
            id: session.into(),
            cols: 80,
            rows: 24,
            ..Default::default()
        }))
        .expect("Op::Create on auto-started default daemon");

    let sub: g3d_wire::SubscribeReply = client
        .request(g3d_wire::Op::Subscribe(g3d_wire::Subscribe {
            id: session.into(),
            mode: g3d_wire::Mode::Raw,
            role: g3d_wire::Role::Attach,
            cols: None,
            rows: None,
            if_vacant: None,
            transient: None,
            lease: None,
            flow: Some(g3d_wire::Flow::Lossy),
            history_rows: Some(100),
            viewport: None,
            state_events: None,
            suspended: None,
            last_created_at: None,
            pace_hz: None,
        }))
        .expect("Op::Subscribe on fresh shell");

    let marker = "FRESH_HOST_AUTOSTART_OK_722";
    client
        .input(sub.handle, format!("echo {marker}\n").as_bytes())
        .expect("g3d input");

    let deadline = std::time::Instant::now() + TEST_TIMEOUT;
    let mut seen = Vec::new();
    loop {
        assert!(
            std::time::Instant::now() < deadline,
            "timed out waiting for PTY output {marker}; got: {:?}",
            String::from_utf8_lossy(&seen)
        );
        let f = client.read_frame().expect("reading g3d frame");
        if matches!(
            f.ty,
            g3d_wire::frame::ty::OUTPUT | g3d_wire::frame::ty::REPAINT
        ) && f.stream == sub.handle
        {
            seen.extend_from_slice(&f.payload);
            if seen.windows(marker.len()).any(|w| w == marker.as_bytes()) {
                break;
            }
        }
    }

    // TermdNsWatcher must have observed `default` come up from the missing dir.
    assert_eq!(
        ns_rx.recv_timeout(TEST_TIMEOUT).unwrap(),
        vec!["default".to_string()]
    );

    drop(client);
    drop(watch_r);
    leaf_srv.stop();
    hub_srv.stop();
    hub_conn.close();
    leaf_d.shutdown();
    hub_d.shutdown();
}
