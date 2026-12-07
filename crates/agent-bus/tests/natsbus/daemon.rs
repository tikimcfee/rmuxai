//! Port of `tests/natsbus/daemon_test.go`.

use std::collections::HashSet;
use std::os::unix::fs::PermissionsExt;
use std::time::{Duration, Instant};

use agent_base::await_;
use agent_bus::{
    ALL_OPS, AgentRef, BUSD_BINARY_NAME, Context, DEFAULT_REMOTE_OPS, OP_KEYS, OP_LOGS, OP_RESUME,
    OP_SEND, OP_SPAWN, OP_STATUS, PeerBundle, RpcClient, SpawnRequest, connect_local,
    find_busd_with, init_identity, is_no_bus, load_identity, load_peers, serve_rpc,
    subject_all_status, subject_status, trust_peer,
};

use crate::common::{
    BusHost, FakeRpc, RecordedReq, assert_link_refused, linked_pair, request, request_once,
    require_busd, serve, settle_link, test_tempdir, wait_interest,
};

#[test]
fn test_bus_rpc_crosses_link_both_ways() {
    let Some(lp) = linked_pair(None, None) else {
        return;
    };
    let _s1 = serve(&lp.hub_conn, "hub");
    let _s2 = serve(&lp.leaf_conn, "leaf");

    let got = request(&lp.leaf_conn, "hub", OP_STATUS).expect("leaf -> hub status");
    assert_eq!(got, "ran rmux/hub/rpc/status");

    let got = request(&lp.hub_conn, "leaf", OP_SEND).expect("hub -> leaf send");
    assert_eq!(got, "ran rmux/leaf/rpc/send");
}

/// The default remote ops without the ones named: a host that narrowed its
/// --remote-ops.
fn narrowed(without: &[&str]) -> Option<Vec<String>> {
    Some(
        DEFAULT_REMOTE_OPS
            .iter()
            .filter(|op| !without.contains(op))
            .map(|s| (*s).to_string())
            .collect(),
    )
}

#[test]
fn test_bus_ops_not_allowed_remotely_are_blocked_both_ways() {
    let Some(lp) = linked_pair(narrowed(&[OP_KEYS]), narrowed(&[OP_KEYS])) else {
        return;
    };
    let _s1 = serve(&lp.hub_conn, "hub");
    let _s2 = serve(&lp.leaf_conn, "leaf");
    settle_link(&lp.hub_conn, &lp.leaf_conn);

    assert!(request_once(&lp.leaf_conn, "hub", OP_KEYS).is_err());
    assert!(request_once(&lp.hub_conn, "leaf", OP_KEYS).is_err());
    request(&lp.hub_conn, "hub", OP_KEYS).expect("local keys on hub");
}

#[test]
fn test_bus_keys_spawn_resume_served_by_default() {
    let Some(lp) = linked_pair(None, None) else {
        return;
    };
    let _s1 = serve(&lp.hub_conn, "hub");
    let _s2 = serve(&lp.leaf_conn, "leaf");
    settle_link(&lp.hub_conn, &lp.leaf_conn);

    for op in [OP_KEYS, OP_SPAWN, OP_RESUME] {
        assert_eq!(
            request(&lp.leaf_conn, "hub", op).unwrap(),
            format!("ran rmux/hub/rpc/{op}")
        );
        assert_eq!(
            request(&lp.hub_conn, "leaf", op).unwrap(),
            format!("ran rmux/leaf/rpc/{op}")
        );
    }
}

#[test]
fn test_bus_spawn_is_local_only_where_narrowed() {
    let Some(lp) = linked_pair(narrowed(&[OP_SPAWN]), narrowed(&[OP_SPAWN])) else {
        return;
    };
    let _s1 = serve(&lp.hub_conn, "hub");
    let _s2 = serve(&lp.leaf_conn, "leaf");
    settle_link(&lp.hub_conn, &lp.leaf_conn);

    assert!(request_once(&lp.leaf_conn, "hub", OP_SPAWN).is_err());
    assert!(request_once(&lp.hub_conn, "leaf", OP_SPAWN).is_err());

    assert_eq!(
        request(&lp.hub_conn, "hub", OP_SPAWN).unwrap(),
        "ran rmux/hub/rpc/spawn"
    );
    assert_eq!(
        request(&lp.leaf_conn, "leaf", OP_SPAWN).unwrap(),
        "ran rmux/leaf/rpc/spawn"
    );
}

#[test]
fn test_bus_resume_local_only_where_narrowed_logs_served() {
    let Some(lp) = linked_pair(narrowed(&[OP_RESUME]), None) else {
        return;
    };
    let _s1 = serve(&lp.hub_conn, "hub");
    let _s2 = serve(&lp.leaf_conn, "leaf");
    settle_link(&lp.hub_conn, &lp.leaf_conn);

    assert!(request_once(&lp.leaf_conn, "hub", OP_RESUME).is_err());
    assert_eq!(
        request(&lp.hub_conn, "leaf", OP_RESUME).unwrap(),
        "ran rmux/leaf/rpc/resume"
    );
    request(&lp.hub_conn, "hub", OP_RESUME).expect("local resume on hub");
    assert_eq!(
        request(&lp.leaf_conn, "hub", OP_LOGS).unwrap(),
        "ran rmux/hub/rpc/logs"
    );
}

#[test]
fn test_bus_spawn_served_by_the_host_that_didnt_narrow() {
    let Some(lp) = linked_pair(narrowed(&[OP_SPAWN]), None) else {
        return;
    };
    let _s1 = serve(&lp.hub_conn, "hub");
    let _s2 = serve(&lp.leaf_conn, "leaf");
    settle_link(&lp.hub_conn, &lp.leaf_conn);

    assert_eq!(
        request(&lp.hub_conn, "leaf", OP_SPAWN).unwrap(),
        "ran rmux/leaf/rpc/spawn"
    );
    assert!(request_once(&lp.leaf_conn, "hub", OP_SPAWN).is_err());
    request(&lp.hub_conn, "hub", OP_SPAWN).expect("local spawn on hub");
}

#[test]
fn test_bus_spawn_round_trips_across_the_link() {
    let Some(lp) = linked_pair(None, None) else {
        return;
    };
    let fake = FakeRpc::new();
    let _srv = serve_rpc(&lp.hub_conn, "hub", fake.clone(), ALL_OPS).unwrap();
    let client = RpcClient::new(lp.leaf_conn.clone(), Duration::from_secs(2));

    let req = SpawnRequest {
        agent: String::new(),
        backend: "claude".to_string(),
        cwd: "/srv/project".to_string(),
        task_file: "tasks/build.md".to_string(),
        task_content: String::new(),
        spawned_by: "lead@leaf".to_string(),
        model: String::new(),
        effort: String::new(),
        task_item: String::new(),
    };
    let mut res: Option<anyhow::Result<_>> = None;
    await_::poll(Duration::from_secs(5), || {
        let r = client.spawn(
            &Context::background(),
            &AgentRef::new("helper", "hub"),
            req.clone(),
        );
        let done = match &r {
            Ok(_) => true,
            Err(e) => !e.to_string().contains("no bus answering"),
        };
        let state = format!("{r:?}");
        res = Some(r);
        (state, done)
    });
    let resp = res.unwrap().expect("Spawn across link");
    assert_eq!(resp.name, "helper");
    assert_eq!(resp.session, "agent-helper");
    assert_eq!(resp.spawned_by, "lead@leaf");
    assert_eq!(resp.cwd, "/srv/project");

    let mut want_req = req;
    want_req.agent = "helper".to_string();
    assert_eq!(fake.last(), Some(RecordedReq::Spawn(want_req)));
}

#[test]
fn test_bus_remote_ops_are_configurable_per_host() {
    let Some(lp) = linked_pair(
        Some(vec![OP_STATUS.to_string()]),
        Some(vec![OP_STATUS.to_string(), OP_KEYS.to_string()]),
    ) else {
        return;
    };
    let _s1 = serve(&lp.hub_conn, "hub");
    let _s2 = serve(&lp.leaf_conn, "leaf");
    settle_link(&lp.hub_conn, &lp.leaf_conn);

    assert!(request_once(&lp.leaf_conn, "hub", OP_SEND).is_err());
    request(&lp.hub_conn, "leaf", OP_KEYS).expect("leaf allows keys remotely");
}

#[test]
fn test_bus_events_cross_link_but_peers_cant_speak_for_others() {
    let Some(lp) = linked_pair(None, None) else {
        return;
    };

    let mut hub_sub = lp.hub_conn.subscribe(&subject_all_status("*")).unwrap();
    let mut leaf_sub = lp.leaf_conn.subscribe(&subject_all_status("*")).unwrap();
    lp.hub_conn.flush().unwrap();
    lp.leaf_conn.flush().unwrap();
    wait_interest(&lp.hub_conn, &lp.leaf_conn, "leaf");
    wait_interest(&lp.leaf_conn, &lp.hub_conn, "hub");
    while hub_sub.try_next().is_some() {}
    while leaf_sub.try_next().is_some() {}

    lp.leaf_conn
        .publish(&subject_status("leaf", "a"), b"leaf-real".to_vec())
        .unwrap();
    lp.hub_conn
        .publish(&subject_status("hub", "b"), b"hub-real".to_vec())
        .unwrap();
    lp.leaf_conn
        .publish(&subject_status("hub", "x"), b"leaf-as-hub".to_vec())
        .unwrap();
    lp.leaf_conn
        .publish(&subject_status("other", "y"), b"leaf-as-other".to_vec())
        .unwrap();
    lp.leaf_conn
        .publish(&subject_status("leaf", "end"), b"leaf-end".to_vec())
        .unwrap();
    lp.hub_conn
        .publish(&subject_status("hub", "end"), b"hub-end".to_vec())
        .unwrap();
    lp.leaf_conn.flush().unwrap();
    lp.hub_conn.flush().unwrap();

    let collect_until = |sub: &mut agent_bus::Subscription, end: &str| -> HashSet<String> {
        let mut seen = HashSet::new();
        while !seen.contains(end) {
            let msg = sub
                .next_msg(await_::TIMEOUT)
                .unwrap_or_else(|e| panic!("waiting for {end}: {e}; saw {seen:?}"));
            seen.insert(String::from_utf8_lossy(&msg.data).into_owned());
        }
        seen
    };
    let hub_seen = collect_until(&mut hub_sub, "leaf-end");
    let leaf_seen = collect_until(&mut leaf_sub, "hub-end");

    assert!(hub_seen.contains("leaf-real"), "hub saw {hub_seen:?}");
    assert!(leaf_seen.contains("hub-real"), "leaf saw {leaf_seen:?}");
    assert!(
        !hub_seen.contains("leaf-as-hub"),
        "hub accepted an event a peer published as the hub"
    );
}

#[test]
fn test_bus_untrusted_peers_cant_link() {
    if require_busd().is_none() {
        return;
    }
    // The hub trusts another machine's bundle under the leaf's name.
    let hub = BusHost::new("hub");
    let leaf = BusHost::new("leaf");
    let impostor = BusHost::new("leaf");
    hub.trust(impostor.id.public_bundle(""));
    let hub_d = hub.start("127.0.0.1:-1", None);
    leaf.trust(
        hub.id
            .public_bundle(&format!("tls://{}", hub_d.leaf_addr())),
    );
    let leaf_d = leaf.start("", None);
    assert_link_refused(hub.dir(), 0, &[&hub_d, &leaf_d]);
}

#[test]
fn test_bus_leaf_rejects_an_impostor_hub() {
    if require_busd().is_none() {
        return;
    }
    // The leaf trusts a "hub" whose key isn't the one listening at its url.
    let hub = BusHost::new("hub");
    let leaf = BusHost::new("leaf");
    let impostor = BusHost::new("hub");
    hub.trust(leaf.id.public_bundle(""));
    let hub_d = hub.start("127.0.0.1:-1", None);
    leaf.trust(
        impostor
            .id
            .public_bundle(&format!("tls://{}", hub_d.leaf_addr())),
    );
    let leaf_d = leaf.start("", None);
    assert_link_refused(hub.dir(), 0, &[&hub_d, &leaf_d]);
}

#[test]
fn test_connect_local_no_bus() {
    let h = BusHost::new("idle");
    let start = Instant::now();
    let err = connect_local(h.dir(), "idle").unwrap_err();
    assert!(is_no_bus(&err), "err = {err}, want ErrNoBus");

    // Stale URL file (bus died without cleanup, so no socket) also means ErrNoBus.
    let locator = agent_bus::zconfig::local_locator(h.dir());
    std::fs::write(h.dir().join("bus.url"), &locator).unwrap();
    let err = connect_local(h.dir(), "idle").unwrap_err();
    assert!(is_no_bus(&err), "stale URL: err = {err}, want ErrNoBus");

    // A socket file nothing listens on (the bus was killed) is no bus too.
    drop(
        std::os::unix::net::UnixListener::bind(agent_bus::zconfig::local_socket(h.dir())).unwrap(),
    );
    let err = connect_local(h.dir(), "idle").unwrap_err();
    assert!(is_no_bus(&err), "dead socket: err = {err}, want ErrNoBus");
    assert!(
        start.elapsed() < Duration::from_secs(1),
        "no-bus detection took {:?}; hooks need it fast",
        start.elapsed()
    );
}

#[test]
fn test_identity_writes_pkcs8_and_still_reads_a_sec1_key() {
    let h = BusHost::new("box");
    let key = h.dir().join("tls.key");
    let pem = std::fs::read_to_string(&key).unwrap();
    assert!(pem.starts_with("-----BEGIN PRIVATE KEY-----"), "{pem}");

    // Identities made by the earlier Go agent hold the same kind of key as SEC 1.
    let sec1 = h.dir().join("tls.key.sec1");
    let converted = std::process::Command::new("openssl")
        .arg("ec")
        .arg("-in")
        .arg(&key)
        .arg("-out")
        .arg(&sec1)
        .stderr(std::process::Stdio::null())
        .status();
    if !converted.is_ok_and(|s| s.success()) {
        eprintln!("skipping the SEC 1 half: no openssl to convert the key");
        return;
    }
    assert!(
        std::fs::read_to_string(&sec1)
            .unwrap()
            .starts_with("-----BEGIN EC PRIVATE KEY-----")
    );
    std::fs::set_permissions(&sec1, std::fs::Permissions::from_mode(0o600)).unwrap();
    std::fs::rename(&sec1, &key).unwrap();
    let id = load_identity(h.dir(), "box").expect("loading a SEC 1 key");
    assert_eq!(id.cert_sha, h.id.cert_sha);
    let renamed = agent_bus::rename_identity(h.dir(), "box", "box2").expect("renaming");
    assert_eq!(renamed.cert_sha, h.id.cert_sha);
}

#[test]
fn test_identity_refuses_overwrite_and_loose_secrets() {
    let h = BusHost::new("box");
    assert!(
        init_identity(h.dir(), "box").is_err(),
        "init_identity replaced an existing identity"
    );
    let key = h.dir().join("tls.key");
    let perm = std::fs::metadata(&key).unwrap().permissions().mode() & 0o777;
    assert_eq!(perm, 0o600, "tls.key mode {perm:o}, want 600");
    std::fs::set_permissions(&key, std::fs::Permissions::from_mode(0o644)).unwrap();
    let err = load_identity(h.dir(), "box").unwrap_err();
    assert!(
        err.to_string().contains("readable by other users"),
        "loose secret permissions not refused: {err}"
    );
}

#[test]
fn test_trust_peer_validates() {
    let h = BusHost::new("box");
    let good = BusHost::new("peer").id.public_bundle("tls://peer:7422");
    let bad = [
        PeerBundle {
            host: "a.b".to_string(),
            ..good.clone()
        },
        PeerBundle {
            cert_sha: "abc".to_string(),
            ..good.clone()
        },
        PeerBundle {
            url: "nats://peer:7422".to_string(),
            ..good.clone()
        },
        // A certificate that isn't the pinned key's.
        PeerBundle {
            cert: BusHost::new("other").id.public_bundle("").cert,
            ..good.clone()
        },
        // This host's own name, in any case: calls name their caller by it.
        BusHost::new("BOX").id.public_bundle(""),
        BusHost::new("box").id.public_bundle(""),
    ];
    for (i, b) in bad.iter().enumerate() {
        assert!(
            trust_peer(h.dir(), b.clone()).is_err(),
            "bad bundle {i} accepted: {b:?}"
        );
    }
    trust_peer(h.dir(), good.clone()).expect("good bundle rejected");
    assert_eq!(load_peers(h.dir()).unwrap(), vec![good]);
}

#[test]
fn test_identity_bound_to_its_host_name() {
    let h = BusHost::new("box");
    let err = load_identity(h.dir(), "other").unwrap_err();
    assert!(
        err.to_string().contains("for host \"box\""),
        "loading as another host: err = {err}"
    );
    let err = connect_local(h.dir(), "other").unwrap_err();
    assert!(is_no_bus(&err));
    load_identity(h.dir(), "box").expect("loading as its own host");
}

#[test]
fn test_find_busd_beside_exe_and_on_path() {
    let tmp = test_tempdir();
    let dir_a = tmp.path().join("beside");
    let dir_b = tmp.path().join("onpath");
    std::fs::create_dir_all(&dir_a).unwrap();
    std::fs::create_dir_all(&dir_b).unwrap();

    let fake_exe = dir_a.join("agent");
    std::fs::write(&fake_exe, b"").unwrap();

    let busd_b = dir_b.join(BUSD_BINARY_NAME);
    std::fs::write(&busd_b, b"#!/bin/sh\n").unwrap();
    std::fs::set_permissions(&busd_b, std::fs::Permissions::from_mode(0o755)).unwrap();

    // Found on PATH when not beside executable.
    let got = find_busd_with(Some(&fake_exe), Some(dir_b.as_os_str())).unwrap();
    assert_eq!(got, busd_b);

    // Beside executable wins over PATH.
    let busd_a = dir_a.join(BUSD_BINARY_NAME);
    std::fs::write(&busd_a, b"#!/bin/sh\n").unwrap();
    std::fs::set_permissions(&busd_a, std::fs::Permissions::from_mode(0o755)).unwrap();
    let got = find_busd_with(Some(&fake_exe), Some(dir_b.as_os_str())).unwrap();
    assert_eq!(got, busd_a);

    // Relative and empty PATH entries (`.`, `rel/dir`, leading/middle/trailing `:`)
    // must NEVER be used, even when a real executable exists at that relative path!
    let planted = tmp.path().join("planted");
    std::fs::create_dir_all(&planted).unwrap();
    let planted_busd = planted.join(BUSD_BINARY_NAME);
    std::fs::write(&planted_busd, b"#!/bin/sh\n").unwrap();
    std::fs::set_permissions(&planted_busd, std::fs::Permissions::from_mode(0o755)).unwrap();

    // Construct a valid relative path from the current working directory to `planted`.
    let cwd = std::env::current_dir().unwrap();
    let ups = std::iter::repeat_n("..", cwd.components().count().saturating_sub(1))
        .collect::<Vec<_>>()
        .join("/");
    let rel_planted = std::path::PathBuf::from(ups).join(planted.strip_prefix("/").unwrap());
    assert!(!rel_planted.is_absolute());
    assert!(rel_planted.join(BUSD_BINARY_NAME).exists());

    let bad_only = format!(".:{}:/nonexistent:", rel_planted.display());
    assert!(
        find_busd_with(None, Some(std::ffi::OsStr::new(&bad_only))).is_err(),
        "find_busd_with accepted relative or empty PATH entry: {bad_only}"
    );

    // When followed by a valid absolute PATH entry, skips the relative/empty ones and picks `dir_b`.
    let mixed = format!(".:{}:::{}:", rel_planted.display(), dir_b.display());
    let got_safe = find_busd_with(None, Some(std::ffi::OsStr::new(&mixed))).unwrap();
    assert_eq!(got_safe, busd_b);
}

// The pipe-less launch (macOS's) waits out a slow first launch: on macOS a
// newly installed, newly signed agent-busd can take seconds of signature
// checks before it runs. The wait used to give up at 6s.
#[test]
fn test_daemon_pipeless_waits_out_a_slow_launch() {
    let Some(bin) = require_busd() else {
        return;
    };
    assert!(
        agent_bus::BUSD_READY_TIMEOUT > Duration::from_secs(7),
        "the test's launch takes 7s"
    );
    let host = BusHost::new("slow");
    let slow = host.dir().join("slow-busd");
    agent_base::util::write_exec_script(
        &slow,
        &format!("#!/bin/sh\nsleep 7\nexec '{}' \"$@\"\n", bin.display()),
        0o755,
    )
    .unwrap();
    let start = Instant::now();
    let d = agent_bus::start_daemon_pipeless(agent_bus::DaemonConfig {
        dir: host.dir().to_path_buf(),
        host: "slow".to_string(),
        leaf_listen: String::new(),
        remote_ops: None,
        busd_path: Some(slow),
    })
    .expect("a slow agent-busd comes up");
    assert!(start.elapsed() >= Duration::from_secs(7));
    assert!(!d.client_url().is_empty());
    let nc = connect_local(host.dir(), "slow").expect("connecting to the slow bus");
    nc.close();
    d.shutdown();
}

// A daemon that fails is reported as soon as it exits, not at the deadline:
// a peer-link port that is taken, and a binary that exits at once.
#[test]
fn test_daemon_pipeless_reports_a_failure_at_once() {
    let Some(bin) = require_busd() else {
        return;
    };
    let host = BusHost::new("taken");
    let held = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = held.local_addr().unwrap().port();
    let start = Instant::now();
    let err = match agent_bus::start_daemon_pipeless(agent_bus::DaemonConfig {
        dir: host.dir().to_path_buf(),
        host: "taken".to_string(),
        leaf_listen: format!("127.0.0.1:{port}"),
        remote_ops: None,
        busd_path: Some(bin),
    }) {
        Ok(_) => panic!("agent-busd came up on a taken port"),
        Err(e) => format!("{e:#}"),
    };
    let took = start.elapsed();
    assert!(
        took < Duration::from_secs(3),
        "port in use took {took:?}: {err}"
    );
    drop(held);

    let bad = host.dir().join("bad-busd");
    agent_base::util::write_exec_script(
        &bad,
        "#!/bin/sh\necho 'unknown flag: --bogus' >&2\nexit 2\n",
        0o755,
    )
    .unwrap();
    let start = Instant::now();
    let err = match agent_bus::start_daemon_pipeless(agent_bus::DaemonConfig {
        dir: host.dir().to_path_buf(),
        host: "taken".to_string(),
        leaf_listen: String::new(),
        remote_ops: None,
        busd_path: Some(bad),
    }) {
        Ok(_) => panic!("a failing agent-busd came up"),
        Err(e) => format!("{e:#}"),
    };
    let took = start.elapsed();
    assert!(took < Duration::from_secs(2), "a bad flag took {took:?}");
    assert_eq!(err, "unknown flag: --bogus");
}

/// New callers through an older hub, whose access list knows only the legacy key
/// (`rmux/<host>/rpc/<op>`): it refuses every new key, and new hosts' declarations of them,
/// so a call on the new key finds nothing to route to and ends at once, and the caller
/// falls back to the legacy key, unverified. Runs only when `AGENT_BUSD_OLD` names an
/// agent-busd built before calls named their caller (branch verified-caller); it prints how
/// long each call took.
#[test]
fn test_bus_new_callers_through_an_older_hub() {
    let Some(old) = std::env::var_os("AGENT_BUSD_OLD").map(std::path::PathBuf::from) else {
        eprintln!("skipping: AGENT_BUSD_OLD names no older agent-busd");
        return;
    };
    let Some(new) = require_busd() else {
        return;
    };
    let hub = BusHost::new("hub");
    let laptop = BusHost::new("laptop");
    let phone = BusHost::new("phone");
    hub.trust(laptop.id.public_bundle(""));
    hub.trust(phone.id.public_bundle(""));
    let hub_daemon = hub.start_busd(old, "127.0.0.1:-1", None);
    let url = format!("tls://{}", hub_daemon.leaf_addr());
    laptop.trust(hub.id.public_bundle(&url));
    phone.trust(hub.id.public_bundle(&url));
    let _laptop_daemon = laptop.start_busd(new.clone(), "", None);
    let _phone_daemon = phone.start_busd(new, "", None);
    crate::common::wait_linked(&hub_daemon, 2);

    // The hub runs an older agent (the legacy key only); phone a new one.
    let hub_conn = hub.connect();
    let _old_server = serve(&hub_conn, "hub");
    let phone_conn = phone.connect();
    let fake = FakeRpc::new();
    let _new_server = serve_rpc(&phone_conn, "phone", fake.clone(), ALL_OPS).unwrap();

    let client = RpcClient::new(laptop.connect(), Duration::ZERO);
    let ctx = Context::background();
    await_::until("laptop reaches phone through the older hub", || {
        let r = client.list(&ctx, "phone");
        (format!("{r:?}"), r.is_ok())
    });
    for round in 0..3 {
        let start = Instant::now();
        client.list(&ctx, "phone").unwrap();
        let took = start.elapsed();
        eprintln!("round {round}: laptop -> older hub -> phone: {took:?}");
        assert!(took < Duration::from_secs(1), "falling back took {took:?}");
        // The older hub carried only the legacy key: phone can't verify laptop.
        assert_eq!(fake.last_caller(), Some(agent_bus::Caller::unverified()));

        let start = Instant::now();
        let err = client.status(&ctx, &AgentRef::new("w", "hub")).unwrap_err();
        let took = start.elapsed();
        eprintln!("round {round}: laptop -> older hub's own op: {took:?} ({err:#})");
        // `serve` answers plain text, not an RPC reply: it was reached on the legacy key.
        assert!(format!("{err:#}").contains("malformed"), "{err:#}");
        assert!(took < Duration::from_secs(1), "falling back took {took:?}");
    }
}

#[test]
fn test_start_daemon_port_zero_reports_bound_addr_and_concurrent_hubs_do_not_race() {
    let Some(busd) = require_busd() else {
        return;
    };

    // 1. Two hubs started concurrently on `127.0.0.1:0` both succeed and bind distinct real ports.
    let hub_a = BusHost::new("huba");
    let hub_b = BusHost::new("hubb");
    let dir_a = hub_a.dir().to_path_buf();
    let dir_b = hub_b.dir().to_path_buf();
    let busd_a = busd.clone();
    let busd_b = busd.clone();
    let t_a = std::thread::spawn(move || {
        agent_bus::start_daemon(agent_bus::DaemonConfig {
            dir: dir_a,
            host: "huba".to_string(),
            leaf_listen: "127.0.0.1:0".to_string(),
            remote_ops: None,
            busd_path: Some(busd_a),
        })
    });
    let t_b = std::thread::spawn(move || {
        agent_bus::start_daemon(agent_bus::DaemonConfig {
            dir: dir_b,
            host: "hubb".to_string(),
            leaf_listen: "127.0.0.1:0".to_string(),
            remote_ops: None,
            busd_path: Some(busd_b),
        })
    });
    let d_a = t_a.join().expect("thread huba").expect("start huba");
    let d_b = t_b.join().expect("thread hubb").expect("start hubb");

    let (ha, pa) = d_a.leaf_addr().rsplit_once(':').expect("huba host:port");
    let (hb, pb) = d_b.leaf_addr().rsplit_once(':').expect("hubb host:port");
    assert_eq!(ha, "127.0.0.1");
    assert_eq!(hb, "127.0.0.1");
    let port_a: u16 = pa.parse().expect("huba port");
    let port_b: u16 = pb.parse().expect("hubb port");
    assert!(port_a > 0 && port_b > 0, "ports={port_a},{port_b}");
    assert_ne!(port_a, port_b, "concurrent :0 hubs got same port");
    assert!(
        std::net::TcpStream::connect(d_a.leaf_addr()).is_ok(),
        "huba not listening on {}",
        d_a.leaf_addr()
    );
    assert!(
        std::net::TcpStream::connect(d_b.leaf_addr()).is_ok(),
        "hubb not listening on {}",
        d_b.leaf_addr()
    );
    drop(d_a);
    drop(d_b);

    // 2. Pipe-less mode also returns the bound port for `127.0.0.1:0` and accepts a leaf link.
    let hub_p = BusHost::new("hubp");
    let leaf_p = BusHost::new("leafp");
    hub_p.trust(leaf_p.id.public_bundle(""));
    let d_p = agent_bus::start_daemon_pipeless(agent_bus::DaemonConfig {
        dir: hub_p.dir().to_path_buf(),
        host: "hubp".to_string(),
        leaf_listen: "127.0.0.1:0".to_string(),
        remote_ops: None,
        busd_path: Some(busd),
    })
    .expect("start pipeless hub on :0");
    let (hp, pp) = d_p.leaf_addr().rsplit_once(':').expect("hubp host:port");
    assert_eq!(hp, "127.0.0.1");
    assert!(pp.parse::<u16>().expect("hubp port") > 0);
    leaf_p.trust(
        hub_p
            .id
            .public_bundle(&format!("tls://{}", d_p.leaf_addr())),
    );
    let _d_leaf = leaf_p.start("", None);
    crate::common::wait_linked(&d_p, 1);
    drop(_d_leaf);
    drop(d_p);

    // 3. Additive fallback: an older busd omitting `leaf_addr` falls back to `leaf_listen`.
    let tmp = crate::common::test_tempdir();
    let fake_busd = tmp.path().join("old-busd.sh");
    agent_base::util::write_exec_script(
        &fake_busd,
        "#!/bin/sh\n\
         dir=''\n\
         no_stdio=0\n\
         while [ $# -gt 0 ]; do\n\
           case \"$1\" in\n\
             --dir) dir=\"$2\"; shift 2 ;;\n\
             --no-stdio) no_stdio=1; shift ;;\n\
             *) shift ;;\n\
           esac\n\
         done\n\
         json=\"{\\\"pid\\\":$$,\\\"client_url\\\":\\\"unixsock-stream/$dir/bus.sock\\\"}\"\n\
         printf '%s\\n' \"$json\" > \"$dir/busd.ready\"\n\
         if [ \"$no_stdio\" -eq 0 ]; then\n\
           printf '%s\\n' \"$json\"\n\
           while read -r _; do :; done\n\
         else\n\
           sleep 30\n\
         fi\n",
        0o755,
    )
    .unwrap();

    let d_old_piped = agent_bus::start_daemon(agent_bus::DaemonConfig {
        dir: tmp.path().to_path_buf(),
        host: "oldhub".to_string(),
        leaf_listen: "127.0.0.1:7422".to_string(),
        remote_ops: None,
        busd_path: Some(fake_busd.clone()),
    })
    .expect("start fake old busd");
    assert_eq!(d_old_piped.leaf_addr(), "127.0.0.1:7422");
    drop(d_old_piped);

    let d_old_pipeless = agent_bus::start_daemon_pipeless(agent_bus::DaemonConfig {
        dir: tmp.path().to_path_buf(),
        host: "oldhub".to_string(),
        leaf_listen: "127.0.0.1:7422".to_string(),
        remote_ops: None,
        busd_path: Some(fake_busd),
    })
    .expect("start fake old busd pipeless");
    assert_eq!(d_old_pipeless.leaf_addr(), "127.0.0.1:7422");
    drop(d_old_pipeless);
}

#[test]
#[ignore = "helper subprocess invoked by test_start_daemon_detaches_stdio_and_session"]
fn detached_daemon_child_probe() {
    let dir = std::path::PathBuf::from(std::env::var_os("DETACH_PROBE_DIR").unwrap());
    let mode = std::env::var("DETACH_PROBE_MODE").unwrap();
    let busd = std::path::PathBuf::from(std::env::var_os("DETACH_PROBE_BUSD").unwrap());
    let pid_file = std::path::PathBuf::from(std::env::var_os("DETACH_PROBE_PID_FILE").unwrap());

    let cfg = agent_bus::DaemonConfig {
        dir,
        host: "detach-probe".to_string(),
        leaf_listen: String::new(),
        remote_ops: None,
        busd_path: Some(busd),
    };
    let daemon = if mode == "pipeless" {
        agent_bus::start_daemon_pipeless(cfg).expect("start_daemon_pipeless")
    } else {
        agent_bus::start_daemon(cfg).expect("start_daemon")
    };
    let child_pid = daemon.pid().expect("daemon pid");
    std::fs::write(&pid_file, child_pid.to_string()).unwrap();
    println!("started {child_pid}");
    // Intentionally leak `daemon` and exit the spawning process while the
    // stand-in busd stays alive: if busd inherited the caller's stdout or
    // stderr, the outer test's pipe read_to_end() would hang instead of EOF.
    std::mem::forget(daemon);
    std::process::exit(0);
}

/// Proves that `start_daemon` (piped) and `start_daemon_pipeless` (macOS path)
/// never let the spawned `agent-busd` inherit the caller's stdin/stdout/stderr
/// and always place it in its own session (`setsid`), with zero timers.
#[test]
fn test_start_daemon_detaches_stdio_and_session() {
    use std::ffi::CString;
    use std::io::Read as _;
    use std::os::unix::ffi::OsStrExt as _;
    use std::process::{Command, Stdio};

    let exe = std::env::current_exe().expect("current_exe");
    // SAFETY: getsid(0) queries our own session id.
    let our_sid = unsafe { libc::getsid(0) };

    for mode in ["piped", "pipeless"] {
        let tmp = crate::common::test_tempdir();
        let fifo = tmp.path().join("hold.fifo");
        let c_fifo = CString::new(fifo.as_os_str().as_bytes()).unwrap();
        // SAFETY: mkfifo on a fresh path inside tempdir.
        assert_eq!(
            unsafe { libc::mkfifo(c_fifo.as_ptr(), 0o600) },
            0,
            "mkfifo failed: {}",
            std::io::Error::last_os_error()
        );

        let fake_busd = tmp.path().join("hold-busd.sh");
        agent_base::util::write_exec_script(
            &fake_busd,
            "#!/bin/sh\n\
             trap '' PIPE\n\
             dir=''\n\
             no_stdio=0\n\
             while [ $# -gt 0 ]; do\n\
               case \"$1\" in\n\
                 --dir) dir=\"$2\"; shift 2 ;;\n\
                 --no-stdio) no_stdio=1; shift ;;\n\
                 *) shift ;;\n\
               esac\n\
             done\n\
             json=\"{\\\"pid\\\":$$,\\\"client_url\\\":\\\"unixsock-stream/$dir/bus.sock\\\"}\"\n\
             printf '%s\\n' \"$json\" > \"$dir/busd.ready\"\n\
             if [ \"$no_stdio\" -eq 0 ]; then\n\
               printf '%s\\n' \"$json\"\n\
             fi\n\
             # Stay alive until the test opens and closes hold.fifo (event, no sleep).\n\
             read -r _ < \"$dir/hold.fifo\"\n",
            0o755,
        )
        .unwrap();

        let pid_file = tmp.path().join("child.pid");
        let mut helper = Command::new(&exe)
            .args([
                "--exact",
                "daemon::detached_daemon_child_probe",
                "--ignored",
                "--nocapture",
            ])
            .env("DETACH_PROBE_DIR", tmp.path())
            .env("DETACH_PROBE_MODE", mode)
            .env("DETACH_PROBE_BUSD", &fake_busd)
            .env("DETACH_PROBE_PID_FILE", &pid_file)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("spawning detach probe helper");

        let mut helper_out = helper.stdout.take().expect("piped stdout");
        let mut helper_err = helper.stderr.take().expect("piped stderr");
        let _helper_in = helper.stdin.take();

        // Wait for the helper process to exit, then read BOTH stdout and stderr
        // pipes to EOF (no timer!) while the stand-in busd is STILL RUNNING.
        let status = helper.wait().expect("waiting for helper");
        assert!(status.success(), "{mode}: helper exited with {status}");

        let mut out_buf = String::new();
        helper_out.read_to_string(&mut out_buf).unwrap();
        let mut err_buf = String::new();
        helper_err.read_to_string(&mut err_buf).unwrap();

        let standin_pid: libc::pid_t = std::fs::read_to_string(&pid_file)
            .expect("stand-in pid file")
            .trim()
            .parse()
            .expect("valid pid");
        assert!(
            out_buf.contains(&format!("started {standin_pid}")),
            "{mode}: expected stdout marker, got {out_buf:?} (stderr={err_buf:?})"
        );

        // Confirm the stand-in busd is STILL ALIVE after we got EOF on BOTH
        // caller stdout and stderr pipes, and runs in its own session (setsid).
        // SAFETY: kill(pid, 0) and getsid(pid) inspect the live stand-in process.
        let still_alive = unsafe { libc::kill(standin_pid, 0) } == 0;
        let standin_sid = unsafe { libc::getsid(standin_pid) };

        // Release the stand-in cleanly via FIFO + SIGTERM fallback before asserting
        // so an assertion failure can never leak a background process.
        let _ = std::fs::OpenOptions::new().write(true).open(&fifo);
        // SAFETY: best-effort cleanup of our stand-in process.
        unsafe {
            libc::kill(standin_pid, libc::SIGTERM);
        }

        assert!(
            still_alive,
            "{mode}: stand-in busd exited prematurely (stdio EOF test was vacuous)"
        );
        assert_eq!(
            standin_sid, standin_pid,
            "{mode}: stand-in busd (pid={standin_pid}) must be its own session leader (got sid={standin_sid}, ours={our_sid})"
        );
        assert_ne!(
            standin_sid, our_sid,
            "{mode}: stand-in busd must not share caller's session {our_sid}"
        );
    }
}
