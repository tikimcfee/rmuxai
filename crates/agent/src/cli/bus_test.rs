//! Go: internal/cli/bus_test.go, and a test of bus run (the Go had none: its
//! bus ran in-process; this one runs agent-busd).

use std::sync::Arc;

use agent_termd::Ops as _;
use super::*;
use crate::cli::testenv::{NoTerm, TestBus, TestEnv, busd_binary};

#[test]
fn bus_answers_only_once_bus_run_serves_its_status() {
    // agent-busd's socket comes up before the agent bus run under it declares
    // rmux/<host>/local/bus: start and restart must wait for the second, or the
    // bus status they print next finds nothing answering.
    let Some(b) = TestBus::start() else {
        eprintln!("skipping: no agent-busd");
        return;
    };
    let env = TestEnv::new();
    let me = env.ctx.cfg().host.clone();
    let (dir, host) = (b.dir.path().to_path_buf(), b.host.clone());
    env.ctx
        .set_bus_connect(move || agent_bus::connect_local(&dir, &host));
    // The connection itself works: only the answer is missing.
    env.ctx.bus_connect().expect("connecting to agent-busd").close();
    assert!(
        !bus_answers(&env.ctx, &me),
        "a bus with only agent-busd up counted as answering"
    );
    let _status = b
        .conn
        .serve(&agent_bus::subject_local(&me, "bus"), |m| {
            let _ = m.respond(b"{}".to_vec());
        })
        .unwrap();
    b.conn.flush().unwrap();
    assert!(bus_answers(&env.ctx, &me));
}

/// Triggers stop when dropped, so a bus thread told to stop by it stops when
/// the test panics too, and the test fails instead of waiting on it forever.
struct StopOnDrop<'a>(&'a BusStop);

impl Drop for StopOnDrop<'_> {
    fn drop(&mut self) {
        self.0.stop();
    }
}

/// Puts the bus session's name back when the test ends.
pub struct SessionName;

impl SessionName {
    pub fn set(name: &str) -> SessionName {
        set_test_bus_session(Some(name));
        SessionName
    }
}

impl Drop for SessionName {
    fn drop(&mut self) {
        set_test_bus_session(None);
    }
}

fn default_start_args() -> BusStartArgs {
    BusStartArgs {
        listen: String::new(),
        remote_ops: ["status", "capture", "send", "respond", "logs"]
            .map(String::from)
            .to_vec(),
        task_store: String::new(),
        non_agent_namespaces: String::new(),
        args: Vec::new(),
        ..Default::default()
    }
}

// The bus session's name is the same for every data dir, so stop and start
// must leave a session alone when this data dir's bus isn't the one in it.
#[test]
fn bus_stop_leaves_another_data_dirs_bus() {
    crate::require_termd!();
    let env = TestEnv::with_termd();
    let _name = SessionName::set("rpc-cli-rmux-bus");
    env.termd_ops()
        .create_session(&bus_session(), &HashMap::new())
        .unwrap();
    env.no_bus();

    let runs: [(&str, &dyn Fn() -> anyhow::Result<()>); 2] = [
        ("stop", &|| {
            run_bus_stop(&env.ctx, &BusStopArgs { args: Vec::new() })
        }),
        ("start", &|| run_bus_start(&env.ctx, &default_start_args())),
    ];
    for (name, run) in runs {
        let err = run().err().map(|e| format!("{e:#}")).unwrap_or_default();
        assert!(
            err.contains("another agent binary"),
            "bus {name}: err = {err:?}, want a refusal naming another binary's bus"
        );
        assert!(
            env.termd_ops().session_exists(&bus_session()).unwrap(),
            "bus {name} killed the session"
        );
    }
}

// Status with no bus says how to get one: init first, then start.
#[test]
fn bus_status_without_a_bus() {
    let env = TestEnv::new();
    env.ctx.set_termd(Arc::new(NoTerm));
    env.no_bus();
    bus_status(&env.ctx, false).unwrap();
    assert_eq!(env.take_out(), "local: bus not running\n");
    assert_eq!(
        env.take_err(),
        "hint: set it up first: agent bus init (see agent bus --help)\n"
    );

    let env = TestEnv::new();
    env.ctx.set_termd(Arc::new(NoTerm));
    env.no_bus();
    run_bus_init(
        &env.ctx,
        &BusInitArgs {
            url: String::new(),
            args: Vec::new(),
        },
    )
    .unwrap();
    let out = env.take_out();
    assert!(
        out.starts_with("Created bus identity for host \"local\" in "),
        "{out}"
    );
    assert!(
        run_bus_init(
            &env.ctx,
            &BusInitArgs {
                url: String::new(),
                args: Vec::new()
            }
        )
        .is_err_and(|e| format!("{e:#}").contains("already has a bus identity")),
        "init twice"
    );
    let expected_stream = super::super::bus_stream::stream_socket_path(std::path::Path::new(
        &env.ctx.cfg().bus_dir(),
    ))
    .to_string_lossy()
    .into_owned();
    let expected_control = super::super::bus_control::control_socket_path(std::path::Path::new(
        &env.ctx.cfg().bus_dir(),
    ))
    .to_string_lossy()
    .into_owned();
    bus_status(&env.ctx, false).unwrap();
    assert_eq!(
        env.take_out(),
        format!(
            "local: bus not running\n  stream: stopped ({expected_stream})\n  control: stopped ({expected_control})\n"
        )
    );
    assert_eq!(
        env.take_err(),
        "hint: start it: agent bus start (add --listen 0.0.0.0:7422 on the hub)\n"
    );
    bus_status(&env.ctx, true).unwrap();
    let v: serde_json::Value = serde_json::from_str(&env.take_out()).unwrap();
    assert_eq!(
        v,
        serde_json::json!({"host": "local", "set_up": true, "running": false, "linked_peers": 0,
            "trusted": [], "remote_ops": [],
            "stream_socket": expected_stream, "stream": "stopped",
            "control_socket": expected_control, "control": "stopped", "ssh": {}})
    );
}

// bus run starts agent-busd, answers the status subject, serves the RPC ops,
// and stops on its signal, taking agent-busd with it.
#[test]
fn bus_run_serves_until_stopped() {
    let Some(busd) = busd_binary() else {
        eprintln!(
            "skipping: no agent-busd binary (run `cargo build -p agent-busd` or `make test`)"
        );
        return;
    };
    let env = TestEnv::new();
    env.ctx.set_termd(Arc::new(NoTerm));
    env.ctx.set_caller_chain(|| Ok(Vec::new()));
    let cfg = env.ctx.cfg().clone();
    agent_bus::init_identity(cfg.bus_dir(), "local").unwrap();
    let args = BusRunArgs {
        listen: String::new(),
        remote_ops: vec!["fleet".into(), "status".into()],
        task_store: String::new(),
        non_agent_namespaces: String::new(),
        saved: false,
        args: Vec::new(),
        ..Default::default()
    };
    let stop = BusStop::new().unwrap();
    let locator = agent_bus::zconfig::local_locator(std::path::Path::new(&cfg.bus_dir()));
    std::thread::scope(|s| {
        let ctx = &env.ctx;
        let run = s.spawn(|| serve_bus(ctx, &args, Some(busd), &stop));
        let _stop_on_panic = StopOnDrop(&stop);
        let deadline = Instant::now() + Duration::from_secs(10);
        let info = loop {
            match query_bus(ctx, Duration::from_secs(1)) {
                Ok(info) => break info,
                Err(e) if Instant::now() > deadline => panic!("the bus never answered: {e:#}"),
                Err(_) => std::thread::sleep(Duration::from_millis(50)),
            }
        };
        assert_eq!(info.host, "local");
        assert_eq!(info.client_url, locator, "{info:?}");
        assert_eq!(info.remote_ops, ["fleet", "status"]);
        assert!(info.trusted.is_empty());
        assert!(
            info.stream_serving,
            "serve_bus should serve stream.sock: {info:?}"
        );
        let expected_stream =
            super::super::bus_stream::stream_socket_path(std::path::Path::new(&cfg.bus_dir()));
        assert_eq!(info.stream_socket, expected_stream.to_string_lossy());
        assert!(
            expected_stream.exists(),
            "stream.sock should exist while bus runs"
        );
        assert!(
            info.control_serving,
            "serve_bus should serve control.sock: {info:?}"
        );
        let expected_control =
            super::super::bus_control::control_socket_path(std::path::Path::new(&cfg.bus_dir()));
        assert_eq!(info.control_socket, expected_control.to_string_lossy());
        assert!(
            expected_control.exists(),
            "control.sock should exist while bus runs"
        );
        assert_eq!(info.stream_counts.incoming, 0);
        assert_eq!(info.stream_counts.outgoing, 0);

        // control.sock answers Hello with matching bus_instance/host_ver/stream_socket.
        {
            use std::io::{BufRead, BufReader, Write};
            let mut cs = std::os::unix::net::UnixStream::connect(&expected_control).unwrap();
            cs.write_all(br#"{"id":1,"op":"hello","client":"test"}"#)
                .unwrap();
            cs.write_all(b"\n").unwrap();
            let mut line = String::new();
            BufReader::new(&cs).read_line(&mut line).unwrap();
            let resp: agent_wire::ControlResponse = serde_json::from_str(line.trim()).unwrap();
            assert!(resp.ok, "{line}");
            assert_eq!(resp.id, 1);
            assert_eq!(resp.bus_instance, info.bus_instance);
            let hello: agent_wire::ControlHelloData =
                serde_json::from_str(resp.data.unwrap().get()).unwrap();
            assert_eq!(hello.local_host, "local");
            assert_eq!(hello.bus_instance, info.bus_instance);
            assert_eq!(hello.stream_socket, expected_stream.to_string_lossy());
            let expected_data = agent_bus::dp::data_socket_path(std::path::Path::new(&cfg.bus_dir()));
            assert_eq!(hello.data_socket, Some(expected_data.clone()));
            assert!(
                expected_data.exists(),
                "data.sock should exist while bus runs with data plane enabled"
            );
            assert_eq!(
                hello.capabilities,
                vec![
                    "rpc",
                    "events",
                    "focus",
                    "transcript",
                    "view",
                    "manage_ops",
                    "events_unsubscribe",
                    "transcript_tail",
                    "transcript_session",
                    "roster",
                    "read_file",
                ]
            );
        }

        // Its RPC ops answer for this host.
        let nc = ctx.bus_connect().unwrap();
        let fh = agent_bus::RpcClient::new(nc, Duration::from_secs(5))
            .fleet(&agent_bus::Context::background(), "local", agent_bus::FleetRequest::default())
            .expect("fleet over the bus");
        assert!(fh.agents.is_empty());

        bus_status(ctx, false).unwrap();
        let text_before_json = env.take_out();
        assert!(
            text_before_json.contains(&format!(
                "  stream: serving ({}; active: 0 in, 0 out)\n",
                expected_stream.display()
            )),
            "{text_before_json}"
        );
        assert!(
            text_before_json.contains(&format!("  control: serving ({})\n", expected_control.display())),
            "{text_before_json}"
        );
        bus_status(ctx, true).unwrap();
        let json_out: serde_json::Value = serde_json::from_str(&env.take_out()).unwrap();
        assert_eq!(
            json_out["stream"],
            serde_json::json!("serving"),
            "{json_out}"
        );
        assert_eq!(
            json_out["stream_socket"],
            serde_json::json!(expected_stream.to_string_lossy()),
            "{json_out}"
        );
        assert_eq!(
            json_out["control"],
            serde_json::json!("serving"),
            "{json_out}"
        );
        assert_eq!(
            json_out["control_socket"],
            serde_json::json!(expected_control.to_string_lossy()),
            "{json_out}"
        );
        assert_eq!(
            json_out["stream_counts"]["incoming"],
            serde_json::json!(0),
            "{json_out}"
        );
        assert_eq!(
            json_out["stream_counts"]["outgoing"],
            serde_json::json!(0),
            "{json_out}"
        );
        // Re-emit text status so the assertions below keep checking the original lines too.
        ctx.write_out(&text_before_json).unwrap();
        stop.stop();
        run.join().unwrap().expect("bus run");
        assert!(
            !expected_stream.exists(),
            "stream.sock should be removed after bus stops"
        );
    });
    let out = env.take_out();
    assert!(
        out.starts_with(&format!("agent bus for \"local\": clients on {locator}")),
        "{out}"
    );
    assert!(out.contains("; trusted peers: \n"), "{out}");
    assert!(
        out.contains(&format!("local: bus running (clients on {locator})")),
        "{out}"
    );
    assert!(
        out.contains("  remote ops allowed: fleet, status\n"),
        "{out}"
    );
    // The ops the default serves that the list leaves out, and how to add them.
    assert!(
        out.contains("  not served to peers (the default serves them): capture, send, ")
            && out.contains(
                ", cleanup, revive, restart, stream, transcript, read_file, dp_nudge, doctor; to serve every op: agent bus restart --remote-ops default\n"
            ),
        "{out}"
    );
    assert!(out.ends_with("agent bus stopping\n"), "{out}");
    let url = std::path::Path::new(&cfg.bus_dir()).join(agent_bus::BUS_URL_FILE);
    assert!(!url.exists(), "bus.url left behind");
    assert!(
        query_bus(&env.ctx, Duration::from_secs(1)).is_err_and(|e| agent_bus::is_no_bus(&e)),
        "the bus still answers"
    );
}

#[test]
fn bus_status_trusted_reflects_live_peer_changes_without_restart() {
    let Some(busd) = busd_binary() else {
        eprintln!(
            "skipping: no agent-busd binary (run `cargo build -p agent-busd` or `make test`)"
        );
        return;
    };
    let env = TestEnv::new();
    env.ctx.set_termd(Arc::new(NoTerm));
    env.ctx.set_caller_chain(|| Ok(Vec::new()));
    let cfg = env.ctx.cfg().clone();
    agent_bus::init_identity(cfg.bus_dir(), "local").unwrap();

    let peer_dir = tempfile::tempdir().unwrap();
    let peer_id = agent_bus::init_identity(peer_dir.path(), "laptop").unwrap();

    let args = BusRunArgs {
        listen: String::new(),
        remote_ops: vec!["fleet".into(), "status".into()],
        task_store: String::new(),
        non_agent_namespaces: String::new(),
        saved: false,
        args: Vec::new(),
        ..Default::default()
    };
    let stop = BusStop::new().unwrap();
    std::thread::scope(|s| {
        let ctx = &env.ctx;
        let run = s.spawn(|| serve_bus(ctx, &args, Some(busd), &stop));
        let _stop_on_panic = StopOnDrop(&stop);
        let deadline = Instant::now() + Duration::from_secs(10);
        let initial = loop {
            match query_bus(ctx, Duration::from_secs(1)) {
                Ok(info) => break info,
                Err(e) if Instant::now() > deadline => panic!("the bus never answered: {e:#}"),
                Err(_) => std::thread::sleep(Duration::from_millis(50)),
            }
        };
        assert!(initial.trusted.is_empty(), "expected no initial peers");

        // Writing peers/*.json without reloading (`--no-reload`) must NOT change
        // the live applied trusted list reported by `agent bus status`.
        agent_bus::trust_peer(cfg.bus_dir(), peer_id.public_bundle("")).unwrap();
        let before_reload = query_bus(ctx, Duration::from_secs(2)).unwrap();
        assert!(
            before_reload.trusted.is_empty(),
            "unapplied on-disk peer must not appear before reload_trust: {:?}",
            before_reload.trusted
        );

        // Reloading live updates `agent-busd`'s applied trust and `agent bus status`.
        let nc = agent_bus::connect_local(cfg.bus_dir(), "local").unwrap();
        let resp = nc.reload_trust(Duration::from_secs(5)).unwrap();
        assert_eq!(resp.trusted, vec!["laptop"]);

        let after_trust = query_bus(ctx, Duration::from_secs(2)).unwrap();
        assert_eq!(after_trust.trusted, vec!["laptop"]);

        let _ = env.take_out();
        bus_status(ctx, false).unwrap();
        let text = env.take_out();
        assert!(
            text.contains("trusted: laptop"),
            "status text should show newly trusted peer live:\n{text}"
        );
        bus_status(ctx, true).unwrap();
        let json_out: serde_json::Value = serde_json::from_str(&env.take_out()).unwrap();
        assert_eq!(json_out["trusted"], serde_json::json!(["laptop"]));

        // A corrupt peer file on disk causes reload_trust to refuse while
        // `agent bus status` keeps reporting the unchanged live applied set
        // (never swallowing errors into `[]`).
        let broken_path = std::path::Path::new(&cfg.bus_dir())
            .join("peers")
            .join("broken.json");
        std::fs::write(&broken_path, b"{not valid json").unwrap();
        let err = nc.reload_trust(Duration::from_secs(5)).unwrap_err();
        assert!(
            matches!(err, agent_bus::ReloadTrustError::Refused(_)),
            "corrupt peer bundle must be refused: {err:?}"
        );
        let after_refused = query_bus(ctx, Duration::from_secs(2)).unwrap();
        assert_eq!(
            after_refused.trusted,
            vec!["laptop"],
            "refused reload must leave live applied trusted unchanged"
        );
        std::fs::remove_file(&broken_path).unwrap();

        // Untrusting + reloading live clears `trusted` as well.
        agent_bus::untrust_peer(cfg.bus_dir(), "laptop").unwrap();
        let resp = nc.reload_trust(Duration::from_secs(5)).unwrap();
        assert!(resp.trusted.is_empty(), "{resp:?}");
        let after_untrust = query_bus(ctx, Duration::from_secs(2)).unwrap();
        assert!(
            after_untrust.trusted.is_empty(),
            "expected empty trusted after untrust reload: {:?}",
            after_untrust.trusted
        );
        nc.close();

        stop.stop();
        run.join().unwrap().expect("bus run");
    });
}

#[test]
fn bus_run_command_line() {
    let env = TestEnv::new();
    let mut cfg = env.ctx.cfg().clone();
    agent_bus::init_identity(cfg.bus_dir(), "local").unwrap();
    cfg.agent_binary = "/opt/my agent/agent".into();
    let ctx = Ctx::new(Box::new(std::io::sink()), Box::new(std::io::sink()));
    ctx.set_cfg(cfg);
    let s = BusSettings {
        listen: "0.0.0.0:7422".into(),
        remote_ops: vec!["fleet".into(), "send".into()],
        task_store: None,
        non_agent_namespaces: None,
        ..Default::default()
    };
    assert_eq!(
        bus_run_command(&ctx, "local", &s).unwrap(),
        "env AGENT_HOST='local' '/opt/my agent/agent' bus run --remote-ops 'fleet,send' --listen '0.0.0.0:7422'"
    );
    let e = bus_run_command(&ctx, "elsewhere", &s).unwrap_err();
    assert!(
        agent_bus::is_no_identity(&e) || format!("{e:#}").contains("elsewhere"),
        "{e:#}"
    );
}

#[test]
fn bus_start_and_run_reject_overlong_socket_dir_up_front() {
    let base = tempfile::Builder::new()
        .prefix("bus-sunlen-")
        .tempdir()
        .unwrap();
    let long_data_dir = base
        .path()
        .join("d".repeat(agent_bus::max_socket_path_len()));
    let cfg = agent_base::config::Config {
        host: "local".into(),
        database_path: long_data_dir
            .join("rmuxai.db")
            .to_string_lossy()
            .into_owned(),
        agent_binary: "/opt/my agent/agent".into(),
        ..Default::default()
    };
    let ctx = Ctx::new(Box::new(std::io::sink()), Box::new(std::io::sink()));
    ctx.set_cfg(cfg.clone());
    let s = BusSettings {
        listen: String::new(),
        remote_ops: vec!["fleet".into()],
        task_store: None,
        non_agent_namespaces: None,
        ..Default::default()
    };

    // `bus_run_command` (used by `bus start`, `bus restart`, `bus rename`) fails
    // immediately before launching a session or systemd unit.
    let err = bus_run_command(&ctx, "local", &s).expect_err("overlong bus_dir must fail");
    let msg = format!("{err:#}");
    assert!(
        msg.contains("bus.sock")
            && msg.contains("Unix socket limit")
            && msg.contains("108 on Linux")
            && msg.contains("104 on macOS"),
        "bus_run_command err = {msg}"
    );

    // `serve_bus` (`agent bus run`) also fails up front before starting agent-busd.
    let stop = BusStop::new().unwrap();
    let run_args = BusRunArgs {
        listen: String::new(),
        remote_ops: vec!["fleet".into()],
        saved: false,
        task_store: String::new(),
        non_agent_namespaces: String::new(),
        args: Vec::new(),
        ..Default::default()
    };
    let err = serve_bus(&ctx, &run_args, None, &stop).expect_err("overlong serve_bus must fail");
    let msg = format!("{err:#}");
    assert!(
        msg.contains("bus.sock") && msg.contains("Unix socket limit"),
        "serve_bus err = {msg}"
    );

    // `agent_bus::start_daemon` fails up front before searching for or spawning agent-busd.
    let err = agent_bus::start_daemon(agent_bus::DaemonConfig {
        dir: std::path::PathBuf::from(cfg.bus_dir()),
        host: "local".into(),
        ..Default::default()
    })
    .err()
    .expect("overlong start_daemon must fail");
    let msg = format!("{err:#}");
    assert!(
        msg.contains("bus.sock") && msg.contains("Unix socket limit"),
        "start_daemon err = {msg}"
    );
}

/// Waits (10s at most) until a stopped busd's process has exited: the bus is
/// down a moment before that.
fn assert_exits(daemon: &agent_bus::Daemon, how: &str) {
    let end = Instant::now() + Duration::from_secs(10);
    while daemon.check_alive().is_ok() {
        assert!(Instant::now() < end, "agent-busd should have exited {how}");
        std::thread::sleep(Duration::from_millis(5));
    }
}

/// Short timing for wait_for_bus's own tests.
fn quick_timing() -> BusWaitTiming {
    BusWaitTiming {
        timeout: Duration::from_millis(600),
        note_after: Duration::from_millis(200),
    }
}

// The wait returns as soon as the bus answers, says once that it's still
// starting when it goes past note_after, ends early only on an exit seen
// (Done), and at the timeout tells a bus that still runs from one whose
// processes can't be read and one never seen. A bus not seen running, at
// first or after it was, isn't taken for exited: a slow shell or a newly
// signed binary's first launch shows that, and the bus comes up after.
#[test]
fn wait_for_bus_outcomes() {
    use std::cell::Cell;
    let t = quick_timing();
    let long = BusWaitTiming {
        timeout: Duration::from_secs(5),
        ..t
    };

    // Up at once: no note, never parks in wait_until.
    let notes = Cell::new(0);
    let waits = Cell::new(0);
    let got = wait_for_bus_with_clock(
        t,
        &|| true,
        &|| BusProc::Running,
        &mut || notes.set(notes.get() + 1),
        &|| Duration::ZERO,
        &mut |_| waits.set(waits.get() + 1),
    );
    assert_eq!((got, notes.get(), waits.get()), (BusWait::Up, 0, 0));

    // Up after note_after: one note, however many events arrive after it.
    let now = Cell::new(Duration::ZERO);
    let events = Cell::new(0);
    let got = wait_for_bus_with_clock(
        long,
        &|| now.get() > Duration::from_millis(450),
        &|| BusProc::Running,
        &mut || notes.set(notes.get() + 1),
        &|| now.get(),
        &mut |next| {
            let n = events.get();
            events.set(n + 1);
            // First wait parks until note_after (200ms); subsequent synthetic
            // events advance by 100ms until answers() flips true past 450ms.
            if n == 0 {
                assert_eq!(next, t.note_after);
                now.set(next);
            } else {
                assert_eq!(next, long.timeout);
                now.set((now.get() + Duration::from_millis(100)).min(next));
            }
        },
    );
    assert_eq!((got, notes.get()), (BusWait::Up, 1));

    // Seen running, then not seen (a process list that couldn't be read
    // in time): not exited; it answers after, and that's up.
    let checks = Cell::new(0);
    let now = Cell::new(Duration::ZERO);
    let got = wait_for_bus_with_clock(
        long,
        &|| checks.get() >= 30,
        &|| {
            checks.set(checks.get() + 1);
            if checks.get() < 3 {
                BusProc::Running
            } else {
                BusProc::NotSeen
            }
        },
        &mut || {},
        &|| now.get(),
        &mut |next| {
            now.set((now.get() + Duration::from_millis(10)).min(next));
        },
    );
    assert_eq!(got, BusWait::Up);

    // Never seen running, but done (the shell printed the exit marker):
    // exited, at once without waiting for the deadline.
    let checks = Cell::new(0);
    let now = Cell::new(Duration::ZERO);
    let got = wait_for_bus_with_clock(
        long,
        &|| false,
        &|| {
            checks.set(checks.get() + 1);
            if checks.get() < 3 {
                BusProc::NotSeen
            } else {
                BusProc::Done
            }
        },
        &mut || {},
        &|| now.get(),
        &mut |next| {
            now.set((now.get() + Duration::from_millis(10)).min(next));
        },
    );
    assert_eq!(got, BusWait::Exited);
    assert!(now.get() < Duration::from_millis(200), "{:?}", now.get());

    // Never seen: waits to note_after then timeout, and says so.
    let now = Cell::new(Duration::ZERO);
    let got = wait_for_bus_with_clock(
        t,
        &|| false,
        &|| BusProc::NotSeen,
        &mut || {},
        &|| now.get(),
        &mut |next| now.set(next),
    );
    assert_eq!(got, BusWait::NotSeen);
    assert!(now.get() >= t.timeout, "{:?}", now.get());

    // Never seen for a while (a shell slow to read the command), then up
    // before timeout across many events (must not depend on sleep jitter).
    let checks = Cell::new(0);
    let now = Cell::new(Duration::ZERO);
    let got = wait_for_bus_with_clock(
        t,
        &|| checks.get() >= 30,
        &|| {
            checks.set(checks.get() + 1);
            BusProc::NotSeen
        },
        &mut || {},
        &|| now.get(),
        &mut |next| {
            now.set((now.get() + Duration::from_millis(10)).min(next));
        },
    );
    assert_eq!(got, BusWait::Up);

    // Still running at the timeout: still starting, after one note, parking
    // only at note_after and timeout (zero polling wakeups).
    notes.set(0);
    let now = Cell::new(Duration::ZERO);
    let mut deadlines = Vec::new();
    let got = wait_for_bus_with_clock(
        t,
        &|| false,
        &|| BusProc::Running,
        &mut || notes.set(notes.get() + 1),
        &|| now.get(),
        &mut |next| {
            deadlines.push(next);
            now.set(next);
        },
    );
    assert_eq!((got, notes.get()), (BusWait::StillStarting, 1));
    assert_eq!(deadlines, vec![t.note_after, t.timeout]);

    // Can't tell: waits the whole timeout, and says it can't tell.
    let now = Cell::new(Duration::ZERO);
    let got = wait_for_bus_with_clock(
        t,
        &|| false,
        &|| BusProc::Unknown,
        &mut || {},
        &|| now.get(),
        &mut |next| now.set(next),
    );
    assert_eq!(got, BusWait::NoAnswer);
    assert!(now.get() >= t.timeout, "{:?}", now.get());
}

#[test]
fn wait_for_bus_wakes_on_bus_dir_event_without_waiting_for_timeout() {
    let dir = tempfile::tempdir().unwrap();
    let bus_dir = dir.path().join("bus");
    std::fs::create_dir_all(&bus_dir).unwrap();
    let ready_file = bus_dir.join("bus.ready");
    let mut watcher = crate::cli::bus_dir_watch::BusDirWatcher::open(&bus_dir);

    let (armed_tx, armed_rx) = std::sync::mpsc::channel();
    let ready_bg = ready_file.clone();
    let writer = std::thread::spawn(move || {
        armed_rx.recv().unwrap();
        std::fs::write(&ready_bg, "ready\n").unwrap();
    });

    let started = Instant::now();
    let mut armed = Some(armed_tx);
    let timing = BusWaitTiming {
        timeout: Duration::from_secs(10),
        note_after: Duration::from_secs(5),
    };
    let got = wait_for_bus(
        timing,
        &|| ready_file.exists(),
        &|| BusProc::Running,
        &mut || {},
        &mut |deadline| {
            watcher.refresh(&bus_dir);
            if let Some(tx) = armed.take() {
                let _ = tx.send(());
            }
            let left = deadline.saturating_duration_since(Instant::now());
            if left.is_zero() {
                return;
            }
            if let Some(fd) = watcher.raw_fd() {
                let mut pfd = libc::pollfd {
                    fd,
                    events: libc::POLLIN,
                    revents: 0,
                };
                let ms = libc::c_int::try_from(left.as_micros().div_ceil(1000))
                    .unwrap_or(libc::c_int::MAX);
                // SAFETY: `pfd` points to watcher's owned open fd.
                let rc = unsafe { libc::poll(&mut pfd, 1, ms) };
                if rc > 0 && pfd.revents != 0 {
                    watcher.drain_events(pfd.revents);
                }
            }
        },
    );
    writer.join().unwrap();
    assert_eq!(got, BusWait::Up);
    assert!(
        started.elapsed() < Duration::from_secs(2),
        "BusDirWatcher wake took {:?}",
        started.elapsed()
    );
}

#[test]
fn bus_start_waiter_reprobes_after_one_shot_failure_when_matching() {
    use std::cell::RefCell;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

    let Some(b) = TestBus::start() else {
        eprintln!("skipping: no agent-busd");
        return;
    };
    let env = TestEnv::new();
    let me = env.ctx.cfg().host.clone();
    let connects = Arc::new(AtomicUsize::new(0));
    let connects_cb = Arc::clone(&connects);
    let (dir, host) = (b.dir.path().to_path_buf(), b.host.clone());
    env.ctx.set_bus_connect(move || {
        connects_cb.fetch_add(1, Ordering::SeqCst);
        agent_bus::connect_local(&dir, &host)
    });

    let overall_deadline = Instant::now() + Duration::from_secs(10);
    let waiter = RefCell::new(BusStartWaiter::open(
        &env.ctx,
        &me,
        &NoTerm,
        "rmux-bus",
        overall_deadline,
    ));

    let subject = agent_bus::subject_local(&me, "bus");
    let (armed_tx, armed_rx) = std::sync::mpsc::channel::<()>();
    let (done_tx, done_rx) = std::sync::mpsc::channel::<()>();
    let serve_conn = b.conn.clone();
    let serve_subject = subject.clone();
    let server = std::thread::spawn(move || {
        armed_rx.recv().unwrap();
        let _q = serve_conn
            .serve(&serve_subject, |m| {
                let _ = m.respond(b"{}".to_vec());
            })
            .unwrap();
        serve_conn.flush().unwrap();
        let _ = done_rx.recv();
    });

    // Inject a one-shot readiness probe failure right after the matching edge
    // fires: because matching_listener is edge-triggered, no second edge will
    // arrive, so `BusStartWaiter` must re-probe via level-triggered
    // `matching_status()` on the same Zenoh session.
    let failed_once = AtomicBool::new(false);
    let mut armed = Some(armed_tx);
    let started = Instant::now();
    let timing = BusWaitTiming {
        timeout: Duration::from_secs(10),
        note_after: Duration::from_secs(5),
    };
    let got = wait_for_bus(
        timing,
        &|| {
            waiter
                .borrow_mut()
                .probe_bus_with(&env.ctx, overall_deadline, &mut |nc| {
                    let ok = nc
                        .request(&subject, Vec::new(), Duration::from_millis(500))
                        .is_ok();
                    if ok && !failed_once.swap(true, Ordering::SeqCst) {
                        return false;
                    }
                    ok
                })
        },
        &|| BusProc::Running,
        &mut || {},
        &mut |deadline| {
            if let Some(tx) = armed.take() {
                let _ = tx.send(());
            }
            waiter.borrow_mut().wait_until(&env.ctx, deadline);
        },
    );
    let _ = done_tx.send(());
    server.join().unwrap();

    assert_eq!(got, BusWait::Up);
    assert!(
        failed_once.load(Ordering::SeqCst),
        "expected one-shot failure to trigger after match fired"
    );
    assert_eq!(
        connects.load(Ordering::SeqCst),
        1,
        "readiness probe must reuse the single Zenoh session holding the matching watch"
    );
    assert!(
        started.elapsed() < Duration::from_secs(2),
        "level-triggered re-probe stalled for {:?}",
        started.elapsed()
    );
}

#[test]
fn bus_start_waiter_reconnects_when_sock_replaced_with_same_inode() {
    use std::sync::atomic::{AtomicI64, AtomicUsize, Ordering};

    let Some(b) = TestBus::start() else {
        eprintln!("skipping: no agent-busd");
        return;
    };
    let env = TestEnv::new();
    let me = env.ctx.cfg().host.clone();
    let connects = Arc::new(AtomicUsize::new(0));
    let connects_cb = Arc::clone(&connects);
    let (dir, host) = (b.dir.path().to_path_buf(), b.host.clone());
    env.ctx.set_bus_connect(move || {
        connects_cb.fetch_add(1, Ordering::SeqCst);
        agent_bus::connect_local(&dir, &host)
    });

    let ctime_ns = Arc::new(AtomicI64::new(100));
    let ctime_reader = Arc::clone(&ctime_ns);
    let deadline = Instant::now() + Duration::from_secs(10);
    let mut waiter = BusStartWaiter::open(&env.ctx, &me, &NoTerm, "rmux-bus", deadline)
        .with_sock_id_reader(move |_| {
            Some(SockId {
                dev: 7,
                ino: 42,
                ctime_ns: i128::from(ctime_reader.load(Ordering::SeqCst)),
            })
        });

    // First probe connects; second probe with the same (dev, ino, ctime) reuses
    // the existing session.
    assert!(!waiter.probe_bus_with(&env.ctx, deadline, &mut |_| false));
    assert_eq!(connects.load(Ordering::SeqCst), 1);
    assert!(!waiter.probe_bus_with(&env.ctx, deadline, &mut |_| false));
    assert_eq!(connects.load(Ordering::SeqCst), 1);

    // Replacing bus.sock with the same (dev, ino) and a newer ctime must drop
    // the stale session and reconnect.
    ctime_ns.store(200, Ordering::SeqCst);
    assert!(waiter.probe_bus_with(&env.ctx, deadline, &mut |_| true));
    assert_eq!(connects.load(Ordering::SeqCst), 2);
}

#[test]
fn bus_start_waiter_parent_dir_upgrade_and_transient_connect_retry() {
    use std::cell::RefCell;
    use std::sync::atomic::{AtomicUsize, Ordering};

    let Some(b) = TestBus::start() else {
        eprintln!("skipping: no agent-busd");
        return;
    };
    let tmp = tempfile::tempdir().unwrap();
    let nested_data = tmp.path().join("missing-a").join("missing-b");
    let nested_bus_dir = nested_data.join("bus");

    let env = TestEnv::new();
    let mut cfg = env.ctx.cfg().clone();
    cfg.database_path = nested_data.join("rmuxai.db").to_string_lossy().into_owned();
    let (out, err) = (
        crate::cli::root::SharedBuf::default(),
        crate::cli::root::SharedBuf::default(),
    );
    let ctx = Ctx::new(out.writer(), err.writer());
    ctx.set_cfg(cfg);
    let me = ctx.cfg().host.clone();

    let _status = b
        .conn
        .serve(&agent_bus::subject_local(&me, "bus"), |m| {
            let _ = m.respond(b"{}".to_vec());
        })
        .unwrap();
    b.conn.flush().unwrap();

    // Fail the first connect attempt transiently with the exact local session
    // timeout error, then connect cleanly on the retry woken by the next bus_dir event.
    let attempts = Arc::new(AtomicUsize::new(0));
    let attempts_cb = Arc::clone(&attempts);
    let (dir, host) = (b.dir.path().to_path_buf(), b.host.clone());
    ctx.set_bus_connect(move || {
        if attempts_cb.fetch_add(1, Ordering::SeqCst) == 0 {
            anyhow::bail!(
                "the bus at unixsock-stream//tmp/bus.sock didn't open a session within 500ms"
            );
        }
        agent_bus::connect_local(&dir, &host)
    });

    // Open waiter BEFORE `missing-a/missing-b/bus` exists: BusDirWatcher climbs
    // past `bus_dir.parent()` to `tmp`.
    let overall_deadline = Instant::now() + Duration::from_secs(10);
    let waiter = RefCell::new(BusStartWaiter::open(
        &ctx,
        &me,
        &NoTerm,
        "rmux-bus",
        overall_deadline,
    ));

    // Create `bus_dir` synchronously before `wait_until` runs (the parent-dir
    // upgrade race): `wait_until` must re-arm on `bus_dir` and return right
    // away rather than parking on an empty new watch queue.
    std::fs::create_dir_all(&nested_bus_dir).unwrap();
    let upgrade_start = Instant::now();
    waiter.borrow_mut().wait_until(&ctx, overall_deadline);
    assert!(
        upgrade_start.elapsed() < Duration::from_secs(1),
        "parent-dir upgrade parked instead of re-checking: {:?}",
        upgrade_start.elapsed()
    );

    // Writing a file into `bus_dir` wakes the upgraded dir watcher so the
    // pending connect (failed transiently on attempt 1) retries immediately
    // without waiting for `note_after`.
    let (armed_tx, armed_rx) = std::sync::mpsc::channel::<()>();
    let marker = nested_bus_dir.join("busd.ready");
    let writer = std::thread::spawn(move || {
        if armed_rx.recv().is_ok() {
            std::fs::write(&marker, "{}\n").unwrap();
        }
    });

    let mut armed = Some(armed_tx);
    let mut saw_pending = false;
    let started = Instant::now();
    let timing = BusWaitTiming {
        timeout: Duration::from_secs(10),
        note_after: Duration::from_secs(5),
    };
    let got = wait_for_bus(
        timing,
        &|| waiter.borrow_mut().probe_bus(&ctx, overall_deadline),
        &|| BusProc::Running,
        &mut || {},
        &mut |deadline| {
            if waiter.borrow().connect_pending() {
                saw_pending = true;
            }
            if let Some(tx) = armed.take() {
                let _ = tx.send(());
            }
            waiter.borrow_mut().wait_until(&ctx, deadline);
        },
    );
    drop(armed);
    writer.join().unwrap();

    assert_eq!(got, BusWait::Up);
    assert!(saw_pending, "expected transient connect failure to set connect_pending");
    assert!(!waiter.borrow().connect_pending());
    assert_eq!(attempts.load(Ordering::SeqCst), 2);
    assert!(
        started.elapsed() < Duration::from_secs(2),
        "transient connect retry stalled for {:?}",
        started.elapsed()
    );
}

#[test]
fn connect_own_bus_retries_transient_timeout_until_connected() {
    let Some(b) = TestBus::start() else {
        eprintln!("skipping: no agent-busd");
        return;
    };
    let stop = BusStop::new().unwrap();
    let mut attempts = 0usize;
    let mut seen_timeouts = Vec::new();
    let nc = connect_own_bus_with(
        Duration::from_secs(5),
        Duration::from_secs(2),
        3,
        &stop,
        || Ok(()),
        |t| {
            attempts += 1;
            seen_timeouts.push(t);
            if attempts == 1 {
                anyhow::bail!(
                    "the bus at unixsock-stream//tmp/bus.sock didn't open a session within 500ms"
                );
            }
            agent_bus::connect_local(b.dir.path(), &b.host)
        },
    )
    .expect("transient first-connect timeout must retry and succeed")
    .expect("stop was not triggered");
    nc.close();
    assert_eq!(attempts, 2);
    assert!(
        seen_timeouts[0] >= Duration::from_secs(1),
        "expected generous own-bus attempt timeout, got {:?}",
        seen_timeouts[0]
    );

    // Non-timeout errors fail immediately without retrying.
    let mut non_timeout_attempts = 0usize;
    let err = connect_own_bus_with(
        Duration::from_secs(5),
        Duration::from_secs(2),
        3,
        &stop,
        || Ok(()),
        |_| {
            non_timeout_attempts += 1;
            anyhow::bail!("permission denied")
        },
    )
    .unwrap_err();
    assert_eq!(non_timeout_attempts, 1);
    assert!(format!("{err:#}").contains("connecting to own bus"), "{err:#}");

    // If agent-busd died after a timeout, abort immediately instead of retrying.
    let dead_attempts = std::sync::atomic::AtomicUsize::new(0);
    let err = connect_own_bus_with(
        Duration::from_secs(5),
        Duration::from_secs(2),
        3,
        &stop,
        || {
            if dead_attempts.load(std::sync::atomic::Ordering::SeqCst) > 0 {
                anyhow::bail!("bus exited with status 1");
            }
            Ok(())
        },
        |_| {
            dead_attempts.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            anyhow::bail!(
                "the bus at unixsock-stream//tmp/bus.sock didn't open a session within 500ms"
            )
        },
    )
    .unwrap_err();
    assert_eq!(dead_attempts.load(std::sync::atomic::Ordering::SeqCst), 1);
    assert!(format!("{err:#}").contains("agent-busd stopped"), "{err:#}");
}

#[test]
fn bus_start_waiter_wakes_on_alive_token_after_repeated_probe_failures() {
    use std::cell::RefCell;
    use std::sync::atomic::{AtomicUsize, Ordering};

    let Some(b) = TestBus::start() else {
        eprintln!("skipping: no agent-busd");
        return;
    };
    let env = TestEnv::new();
    let me = env.ctx.cfg().host.clone();
    let subject = agent_bus::subject_local(&me, "bus");
    let _status = b
        .conn
        .serve(&subject, |m| {
            let _ = m.respond(b"{}".to_vec());
        })
        .unwrap();
    b.conn.flush().unwrap();

    let (dir, host) = (b.dir.path().to_path_buf(), b.host.clone());
    env.ctx
        .set_bus_connect(move || agent_bus::connect_local(&dir, &host));

    let overall_deadline = Instant::now() + Duration::from_secs(10);
    let waiter = RefCell::new(BusStartWaiter::open(
        &env.ctx,
        &me,
        &NoTerm,
        "rmux-bus",
        overall_deadline,
    ));

    // Fail the first TWO matched probes (consuming both the initial matched
    // check and the single immediate retry so `wait_until` must park purely
    // event-driven with zero timers). Declaring `rmux/<host>/alive` must then
    // wake `poll()` immediately so attempt 3 succeeds well before `note_after`.
    let (parked_tx, parked_rx) = std::sync::mpsc::channel::<()>();
    let (done_tx, done_rx) = std::sync::mpsc::channel::<()>();
    let alive_conn = b.conn.clone();
    let alive_key = agent_bus::subject_alive(&me);
    let announcer = std::thread::spawn(move || {
        if parked_rx.recv().is_ok() {
            let _tok = alive_conn.declare_alive(&alive_key).unwrap();
            alive_conn.flush().unwrap();
            let _ = done_rx.recv();
        }
    });

    let probe_calls = AtomicUsize::new(0);
    let mut parked = Some(parked_tx);
    let started = Instant::now();
    let timing = BusWaitTiming {
        timeout: Duration::from_secs(10),
        note_after: Duration::from_secs(5),
    };
    let got = wait_for_bus(
        timing,
        &|| {
            waiter
                .borrow_mut()
                .probe_bus_with(&env.ctx, overall_deadline, &mut |nc| {
                    let n = probe_calls.fetch_add(1, Ordering::SeqCst);
                    if n < 2 {
                        return false;
                    }
                    nc.request(&subject, Vec::new(), Duration::from_millis(500))
                        .is_ok()
                })
        },
        &|| BusProc::Running,
        &mut || {},
        &mut |deadline| {
            // After both probe 0 and immediate retry probe 1 have failed,
            // signal the announcer to declare `rmux/<host>/alive` right as
            // `wait_until` enters blocking `poll(2)`.
            if probe_calls.load(Ordering::SeqCst) >= 2
                && let Some(tx) = parked.take()
            {
                let _ = tx.send(());
            }
            waiter.borrow_mut().wait_until(&env.ctx, deadline);
        },
    );
    drop(parked);
    let _ = done_tx.send(());
    announcer.join().unwrap();

    assert_eq!(got, BusWait::Up);
    assert_eq!(probe_calls.load(Ordering::SeqCst), 3);
    assert!(
        started.elapsed() < Duration::from_secs(2),
        "alive-token event wake stalled for {:?}",
        started.elapsed()
    );
}

// The exit marker counts only as a line of its own, as the shell prints it:
// the typed command's echo never shows it whole, at whatever width the
// terminal wraps it (and with or without a prompt before it: typeahead).
#[test]
fn bus_exited_marker_lines() {
    let run = "env AGENT_HOST='hub' '/opt/agent' bus run --remote-ops 'list'";
    let typed = format!("{run}{BUS_EXITED_ECHO}");
    for width in 1..=typed.len() {
        let wrapped = typed
            .as_bytes()
            .chunks(width)
            .map(|c| std::str::from_utf8(c).unwrap())
            .collect::<Vec<_>>()
            .join("\n");
        for screen in [wrapped.clone(), format!("[me@box work]$ {wrapped}")] {
            assert_eq!(bus_exited_markers(&screen), 0, "width {width}:\n{screen}");
        }
    }
    let ran = format!(
        "[me@box work]$ {typed}\nError: listen tcp: address already in use\n{BUS_EXITED_MARKER}\n[me@box work]$ \n"
    );
    assert_eq!(bus_exited_markers(&ran), 1);
    assert_eq!(bus_exited_markers(&format!("{ran}{ran}")), 2);
    assert_eq!(bus_exited_markers("  rmux-bus-exited  \n"), 1);
    assert_eq!(bus_exited_markers("echo rmux-bus-exited\n"), 0);
}

// agent-busd's own wait for its ready file (the macOS launch) gives up
// before bus start's does, so start shows its error rather than a timeout.
#[test]
fn bus_start_waits_longer_than_busd() {
    assert!(agent_bus::BUSD_READY_TIMEOUT < BUS_START_TIMEOUT);
    assert!(BUS_START_TIMEOUT >= Duration::from_secs(30));
    assert_eq!(BusWaitTiming::default().note_after, Duration::from_secs(5));
}

#[test]
fn bus_run_args_match() {
    let words = |s: &str| s.split(' ').map(String::from).collect::<Vec<_>>();
    assert!(is_bus_run_args(&words(
        "env AGENT_HOST=local /opt/agent bus run --remote-ops fleet"
    )));
    assert!(is_bus_run_args(&words("/opt/agent bus run")));
    assert!(!is_bus_run_args(&words("/opt/agent bus status")));
    assert!(!is_bus_run_args(&words("-zsh")));
    assert!(!is_bus_run_args(&words("agent-busd --dir /x --host local")));
}

#[test]
fn bus_runs_in_tree_ignores_gone_children_but_reports_unreadable() {
    use agent_base::util::{ProcArgs, ProcTree};

    let mut tree = ProcTree::default();
    tree.insert(10, 1); // shell
    tree.insert(20, 10); // short-lived shell startup child that exited
    tree.insert(30, 10); // another live non-bus child

    // A short-lived child that exited between read_proc_tree() and
    // proc_args_state() returns Gone and must NOT make bus_runs_in return None.
    assert_eq!(
        bus_runs_in_tree(&tree, 10, |pid| match pid {
            20 => ProcArgs::Gone,
            30 => ProcArgs::Args(vec!["-zsh".into()]),
            _ => unreachable!("unexpected pid {pid}"),
        }),
        Some(false)
    );

    // A genuinely unreadable live child still returns None.
    assert_eq!(
        bus_runs_in_tree(&tree, 10, |pid| match pid {
            20 => ProcArgs::Unreadable,
            30 => ProcArgs::Args(vec!["-zsh".into()]),
            _ => unreachable!("unexpected pid {pid}"),
        }),
        None
    );

    // Finding a running `bus run` child returns Some(true) even if a sibling
    // exited or was unreadable.
    assert_eq!(
        bus_runs_in_tree(&tree, 10, |pid| match pid {
            20 => ProcArgs::Unreadable,
            30 => ProcArgs::Args(vec!["/opt/agent".into(), "bus".into(), "run".into()]),
            _ => unreachable!("unexpected pid {pid}"),
        }),
        Some(true)
    );
}

// run_bus_in in a real termd session, with stand-ins for agent bus run (a
// command line with the words "bus run"): one that fails after a moment, as
// a taken port does, is reported at once with the session's output and what
// bus.log got since the start began, saying it exited; one that keeps
// starting is reported, after one "still starting..." line, as still
// starting, with how to see whether it came up.
#[test]
fn run_bus_in_tells_exited_from_still_starting() {
    crate::require_termd!();
    let env = TestEnv::with_termd();
    let _name = SessionName::set("wait-cli-rmux-bus");
    env.no_bus();
    let termd = env.termd_ops();
    let bus_dir = env.ctx.cfg().bus_dir();
    std::fs::create_dir_all(&bus_dir).unwrap();
    let bus_log = format!("{bus_dir}/bus.log");
    std::fs::write(&bus_log, "an earlier start's line\n").unwrap();

    termd
        .create_session(&bus_session(), &HashMap::new())
        .unwrap();
    let log = BusLogMark::now(&env.ctx);
    let start = Instant::now();
    let err = run_bus_in(
        &env.ctx,
        "local",
        &format!(
            "sh -c {} bus run",
            shell_quote(&format!(
                "sleep 0.2; echo agent-busd: opening bus router: address in use >> {}; echo listen tcp 127.0.0.1:7422: address already in use; exit 1",
                shell_quote(&bus_log)
            ))
        ),
        &log,
    )
    .unwrap_err();
    let took = start.elapsed();
    let err = format!("{err:#}");
    assert!(
        took < Duration::from_secs(4),
        "a failing bus took {took:?}: {err}"
    );
    assert!(
        err.starts_with(
            "the bus exited in session wait-cli-rmux-bus without coming up; session output:\n"
        ),
        "{err}"
    );
    assert!(
        err.contains("\nlisten tcp 127.0.0.1:7422: address already in use"),
        "{err}"
    );
    assert!(
        err.ends_with(&format!(
            "\n{bus_log} since this start:\nagent-busd: opening bus router: address in use"
        )),
        "{err}"
    );
    assert!(!err.contains("an earlier start's line"), "{err}");
    assert_eq!(env.take_err(), "");

    termd.respawn_pane(&bus_session()).unwrap();
    // The new shell answers first, so the short wait below is all the bus's.
    termd
        .send_keys(&bus_session(), "echo shell-$((40+2))")
        .and_then(|()| termd.send_special_key(&bus_session(), "Enter"))
        .unwrap();
    env.wait_screen(&bus_session(), 0, |s| s.contains("shell-42"));
    let timing = BusWaitTiming {
        timeout: Duration::from_secs(1),
        note_after: Duration::from_millis(300),
    };
    // (": done" keeps sh from exec'ing sleep, which would drop "bus run".)
    let log = BusLogMark::now(&env.ctx);
    let err = run_bus_in_with(
        &env.ctx,
        "local",
        "sh -c 'echo starting; sleep 60; : done' bus run",
        &log,
        timing,
    )
    .unwrap_err();
    let err = format!("{err:#}");
    assert!(
        err.starts_with("the bus hasn't answered within 1s, but it is still starting in session wait-cli-rmux-bus: it may yet come up (agent bus status shows whether it has); session output:\n"),
        "{err}"
    );
    assert!(err.contains("\nstarting"), "{err}");
    assert!(
        err.ends_with(&format!("\n(nothing new in {bus_log})")),
        "{err}"
    );
    assert_eq!(env.take_err(), "still starting...\n");
    assert_eq!(bus_runs_in(termd.as_ref(), &bus_session()), Some(true));
    termd.kill_session(&bus_session()).unwrap();
    assert_eq!(bus_runs_in(termd.as_ref(), &bus_session()), Some(false));

    // A bad flag exits in milliseconds, between two looks for the process:
    // the shell's exit marker after it says it ran.
    termd
        .create_session(&bus_session(), &HashMap::new())
        .unwrap();
    let start = Instant::now();
    let err = run_bus_in(
        &env.ctx,
        "local",
        "sh -c 'echo unknown flag --bogus; exit 2' bus run",
        &BusLogMark::now(&env.ctx),
    )
    .unwrap_err();
    let took = start.elapsed();
    let err = format!("{err:#}");
    assert!(
        took < Duration::from_secs(4),
        "a bad flag took {took:?}: {err}"
    );
    assert!(
        err.starts_with("the bus exited in session wait-cli-rmux-bus"),
        "{err}"
    );
    assert!(err.contains("\nunknown flag --bogus"), "{err}");
}

// A failed start's bus.log lines are those written since the mark: from
// the mark in the same file, and from the start of one that wasn't there,
// was replaced, or got shorter than the mark.
#[test]
fn bus_log_mark_tail() {
    let env = TestEnv::new();
    let bus_dir = env.ctx.cfg().bus_dir();
    std::fs::create_dir_all(&bus_dir).unwrap();
    let log_path = format!("{bus_dir}/bus.log");
    let append = |s: &str| {
        use std::io::Write;
        std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(&log_path)
            .unwrap()
            .write_all(s.as_bytes())
            .unwrap();
    };

    // None at the mark: all of it.
    let mark = BusLogMark::now(&env.ctx);
    assert_eq!(mark.tail(), "");
    append("first\n");
    assert_eq!(mark.tail(), "first");

    // The same file: from the mark, control characters removed.
    let mark = BusLogMark::now(&env.ctx);
    append("second \x1b[31mred\x1b[0m\x07\n");
    assert_eq!(mark.tail(), "second red");

    // Replaced by another file longer than the mark: from its start.
    let tmp = format!("{bus_dir}/bus.log.new");
    std::fs::write(&tmp, "one\ntwo\nthree\nfour\nfive\nsix\nseven\neight\n").unwrap();
    std::fs::rename(&tmp, &log_path).unwrap();
    assert_eq!(
        mark.tail(),
        "one\ntwo\nthree\nfour\nfive\nsix\nseven\neight"
    );

    // Cut in place to less than the mark: from its start.
    let mark = BusLogMark::now(&env.ctx);
    std::fs::OpenOptions::new()
        .write(true)
        .truncate(true)
        .open(&log_path)
        .unwrap();
    append("after the cut\n");
    assert_eq!(mark.tail(), "after the cut");

    // Wake-timeline entries are omitted so start-failure tails keep the real cause.
    let mark = BusLogMark::now(&env.ctx);
    append("ERROR bind failed\n");
    append("2026-01-01T00:00:01Z  INFO agent_busd: wake-timeline: link_down zid=abc\n");
    assert_eq!(mark.tail(), "ERROR bind failed");
}

/// A termd client whose respawn_pane first checks that the old bus's
/// processes (old) have all exited: restart must not give the session a
/// fresh shell, and so start the new bus, while one still runs.
struct RespawnAfterExit {
    inner: Arc<dyn agent_termd::Ops>,
    old: Vec<i32>,
}

impl agent_termd::Ops for RespawnAfterExit {
    fn create_session(&self, name: &str, env: &HashMap<String, String>) -> anyhow::Result<()> {
        self.inner.create_session(name, env)
    }
    fn create_session_in(
        &self,
        name: &str,
        dir: &str,
        env: &HashMap<String, String>,
    ) -> anyhow::Result<()> {
        self.inner.create_session_in(name, dir, env)
    }
    fn kill_session(&self, name: &str) -> anyhow::Result<()> {
        self.inner.kill_session(name)
    }
    fn respawn_pane(&self, session: &str) -> anyhow::Result<()> {
        for &pid in &self.old {
            // Exited: no such process, or (not yet reaped) its exit event
            // already there.
            if let Some(w) = agent_base::util::ExitWatch::open(pid).unwrap() {
                assert!(
                    w.wait_until(Instant::now()).unwrap(),
                    "respawned the bus session while the old bus's process {pid} still ran"
                );
            }
        }
        self.inner.respawn_pane(session)
    }
    fn session_exists(&self, name: &str) -> anyhow::Result<bool> {
        self.inner.session_exists(name)
    }
    fn list_sessions(&self) -> anyhow::Result<Vec<agent_termd::Session>> {
        self.inner.list_sessions()
    }
    fn send_keys(&self, session: &str, text: &str) -> anyhow::Result<()> {
        self.inner.send_keys(session, text)
    }
    fn paste_text(&self, session: &str, text: &str) -> anyhow::Result<()> {
        self.inner.paste_text(session, text)
    }
    fn send_special_key(&self, session: &str, key: &str) -> anyhow::Result<()> {
        self.inner.send_special_key(session, key)
    }
    fn capture(&self, session: &str, lines: i32) -> anyhow::Result<String> {
        self.inner.capture(session, lines)
    }
    fn capture_styled(&self, session: &str, lines: i32) -> anyhow::Result<String> {
        self.inner.capture_styled(session, lines)
    }
    fn capture_grid(
        &self,
        session: &str,
        lines: i32,
    ) -> anyhow::Result<Option<g3d_wire::CaptureGridReply>> {
        self.inner.capture_grid(session, lines)
    }
    fn pane_pids(&self) -> anyhow::Result<HashMap<i32, String>> {
        self.inner.pane_pids()
    }
    fn namespace(&self) -> &str {
        self.inner.namespace()
    }
    fn first_pane(&self, session: &str) -> anyhow::Result<agent_termd::PaneInfo> {
        self.inner.first_pane(session)
    }
}

// The exit wait takes every process under the bus session's shell, reading
// no command line (macOS reads those with a ps that can be slow): one whose
// words aren't "bus run" is waited on too.
#[test]
fn bus_processes_in_reads_no_command_line() {
    crate::require_termd!();
    let env = TestEnv::with_termd();
    let _name = SessionName::set("procs-cli-rmux-bus");
    let termd = env.termd_ops();
    let scratch = tempfile::tempdir().unwrap();
    let path = |name: &str| scratch.path().join(name).to_string_lossy().into_owned();
    let (ready, hold) = (path("ready"), path("hold"));
    for p in [&ready, &hold] {
        let c = std::ffi::CString::new(p.as_str()).unwrap();
        // SAFETY: c is a valid NUL-terminated path.
        assert_eq!(unsafe { libc::mkfifo(c.as_ptr(), 0o600) }, 0);
    }
    let _hold_w = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(&hold)
        .unwrap();
    termd
        .create_session(&bus_session(), &HashMap::new())
        .unwrap();
    let script = format!(
        "echo $$ > {}; cat {} > /dev/null; :",
        shell_quote(&ready),
        shell_quote(&hold)
    );
    termd
        .send_keys(&bus_session(), &format!("sh -c {}", shell_quote(&script)))
        .unwrap();
    termd.send_special_key(&bus_session(), "Enter").unwrap();
    let pid: i32 = std::fs::read_to_string(&ready)
        .unwrap()
        .trim()
        .parse()
        .unwrap();
    assert_eq!(bus_runs_in(termd.as_ref(), &bus_session()), Some(false));
    let pids = bus_processes_in(termd.as_ref(), &bus_session()).unwrap();
    assert!(pids.contains(&pid), "{pid} not in {pids:?}");
    termd.kill_session(&bus_session()).unwrap();
    assert_eq!(
        bus_processes_in(termd.as_ref(), &bus_session()).unwrap(),
        Vec::<i32>::new()
    );
}

// Restart stops the old bus before it starts the new one, on the old bus's
// processes exiting, not on its files or a time: a stand-in for agent bus
// run that, on Ctrl-C, holds on until the test closes a pipe (as an
// agent-busd closing its links does) has exited when the session gets its
// fresh shell (RespawnAfterExit checks), and so by the time
// pause_bus_session returns. The fresh shell then runs the next one, whose
// failure shows what bus.log got since the restart began, the old bus's
// last line too.
#[test]
fn pause_bus_session_waits_for_the_old_bus_to_exit() {
    use std::io::Write;
    crate::require_termd!();
    let termd_env = TestEnv::with_termd();
    let _name = SessionName::set("pause-cli-rmux-bus");
    let termd = termd_env.termd_ops();
    // The commands run on an env of their own, whose termd client is the
    // checking one (a Ctx's client is set once).
    let env = TestEnv::new();
    env.no_bus();
    let bus_dir = env.ctx.cfg().bus_dir();
    std::fs::create_dir_all(&bus_dir).unwrap();
    let bus_log = format!("{bus_dir}/bus.log");
    let scratch = tempfile::tempdir().unwrap();
    let path = |name: &str| scratch.path().join(name).to_string_lossy().into_owned();
    let fifo = |name: &str| {
        let c = std::ffi::CString::new(path(name)).unwrap();
        // SAFETY: c is a valid NUL-terminated path.
        assert_eq!(unsafe { libc::mkfifo(c.as_ptr(), 0o600) }, 0);
        path(name)
    };
    let (ready, stopping, gate, hold) = (fifo("ready"), fifo("stopping"), fifo("gate"), fifo("hold"));
    let order = path("order");
    // The test holds gate and hold open for writing (read-write: the open
    // doesn't wait for a reader), so their readers block until it closes
    // them.
    let rw = |p: &str| std::fs::OpenOptions::new().read(true).write(true).open(p).unwrap();
    let (gate_w, _hold_w) = (rw(&gate), rw(&hold));

    let q = |s: &str| shell_quote(s);
    // On Ctrl-C: open gate, say it's stopping, log a line, and exit only
    // once the test closes gate.
    let trap = format!(
        "exec 3<{}; echo stopping > {}; echo old bus closing its links >> {}; cat <&3 > /dev/null; echo old-gone >> {}; exit 0",
        q(&gate),
        q(&stopping),
        q(&bus_log),
        q(&order)
    );
    let script = format!(
        "trap {} INT; echo up > {}; cat {} > /dev/null; :",
        q(&trap),
        q(&ready),
        q(&hold)
    );
    termd
        .create_session(&bus_session(), &HashMap::new())
        .unwrap();
    termd
        .send_keys(&bus_session(), &format!("sh -c {} bus run", q(&script)))
        .unwrap();
    termd.send_special_key(&bus_session(), "Enter").unwrap();
    assert_eq!(std::fs::read_to_string(&ready).unwrap(), "up\n");
    assert_eq!(bus_runs_in(termd.as_ref(), &bus_session()), Some(true));
    let old = bus_processes_in(termd.as_ref(), &bus_session()).unwrap();
    assert!(!old.is_empty());
    env.ctx.set_termd(Arc::new(RespawnAfterExit {
        inner: Arc::clone(termd),
        old,
    }));

    let closer = std::thread::spawn(move || {
        let said = std::fs::read_to_string(&stopping).unwrap();
        drop(gate_w);
        said
    });
    let log = BusLogMark::now(&env.ctx);
    pause_bus_session(&env.ctx).unwrap();
    std::fs::OpenOptions::new()
        .append(true)
        .open(&order)
        .and_then(|mut f| f.write_all(b"paused\n"))
        .unwrap_or_else(|e| panic!("the old bus never got to exit on its own: {e}"));
    assert_eq!(std::fs::read_to_string(&order).unwrap(), "old-gone\npaused\n");
    assert_eq!(closer.join().unwrap(), "stopping\n");
    assert_eq!(bus_runs_in(termd.as_ref(), &bus_session()), Some(false));
    assert_eq!(env.take_err(), "");

    let err = run_bus_in(
        &env.ctx,
        "local",
        &format!(
            "sh -c {} bus run",
            q(&format!(
                "echo new bus: no route to host >> {}; exit 1",
                q(&bus_log)
            ))
        ),
        &log,
    )
    .unwrap_err();
    let err = format!("{err:#}");
    assert!(
        err.starts_with(
            "the bus exited in session pause-cli-rmux-bus without coming up; session output:\n"
        ),
        "{err}"
    );
    assert!(
        err.ends_with(&format!(
            "\n{bus_log} since this start:\nold bus closing its links\nnew bus: no route to host"
        )),
        "{err}"
    );
    termd.kill_session(&bus_session()).unwrap();
}

// The task-store role gates BOTH the `tasks` queryable and `serves/tasks`
// liveliness token from a single check:
// - hub (`--listen`) defaults to on; `--task-store off` turns it off;
// - leaf (no `--listen`) defaults to off; `--task-store on` turns it on;
// - remote_ops omitting `tasks` disables both and `bus status` says why.
#[test]
fn serve_bus_task_store_role_defaults_and_overrides() {
    let Some(busd) = busd_binary() else {
        eprintln!(
            "skipping: no agent-busd binary (run `cargo build -p agent-busd` or `make test`)"
        );
        return;
    };
    let all_ops: Vec<String> = agent_bus::DEFAULT_REMOTE_OPS
        .iter()
        .map(|s| s.to_string())
        .collect();
    let without_tasks: Vec<String> = agent_bus::DEFAULT_REMOTE_OPS
        .iter()
        .copied()
        .filter(|&op| op != agent_bus::OP_TASKS)
        .map(String::from)
        .collect();

    struct Case<'a> {
        label: &'a str,
        listen: &'a str,
        task_store: &'a str,
        remote_ops: Vec<String>,
        expect_serving: bool,
        expect_status: &'a str,
        expect_warn: bool,
    }

    let fix_cmd = format!(
        "agent bus restart --remote-ops {},{}",
        without_tasks.join(","),
        agent_bus::OP_TASKS
    );

    let cases = [
        Case {
            label: "leaf default",
            listen: "",
            task_store: "",
            remote_ops: all_ops.clone(),
            expect_serving: false,
            expect_status: "off",
            expect_warn: false,
        },
        Case {
            label: "leaf explicit on",
            listen: "",
            task_store: "on",
            remote_ops: all_ops.clone(),
            expect_serving: true,
            expect_status: "on",
            expect_warn: false,
        },
        Case {
            label: "leaf explicit on without tasks op",
            listen: "",
            task_store: "on",
            remote_ops: without_tasks.clone(),
            expect_serving: false,
            expect_status: "off (tasks not in --remote-ops)",
            expect_warn: true,
        },
        Case {
            label: "hub default",
            listen: "127.0.0.1:-1",
            task_store: "",
            remote_ops: all_ops.clone(),
            expect_serving: true,
            expect_status: "on",
            expect_warn: false,
        },
        Case {
            label: "hub explicit off",
            listen: "127.0.0.1:-1",
            task_store: "off",
            remote_ops: all_ops.clone(),
            expect_serving: false,
            expect_status: "off",
            expect_warn: false,
        },
        Case {
            label: "hub remote_ops without tasks",
            listen: "127.0.0.1:-1",
            task_store: "",
            remote_ops: without_tasks,
            expect_serving: false,
            expect_status: "off (tasks not in --remote-ops)",
            expect_warn: true,
        },
    ];

    for Case {
        label,
        listen,
        task_store,
        remote_ops,
        expect_serving,
        expect_status,
        expect_warn,
    } in &cases
    {
        let env = TestEnv::new();
        env.ctx.set_termd(Arc::new(NoTerm));
        env.ctx.set_caller_chain(|| Ok(Vec::new()));
        let cfg = env.ctx.cfg().clone();
        agent_bus::init_identity(cfg.bus_dir(), "local").unwrap();

        let args = BusRunArgs {
            listen: (*listen).to_string(),
            remote_ops: remote_ops.clone(),
            task_store: (*task_store).to_string(),
            non_agent_namespaces: String::new(),
            saved: false,
            args: Vec::new(),
            ..Default::default()
        };
        let stop = BusStop::new().unwrap();
        std::thread::scope(|s| {
            let ctx = &env.ctx;
            let busd = busd.clone();
            let run = s.spawn(|| serve_bus(ctx, &args, Some(busd), &stop));
            let _stop_on_panic = StopOnDrop(&stop);

            let mut info = None;
            agent_base::await_::until(&format!("bus status ({label})"), || {
                match query_bus(ctx, Duration::from_secs(1)) {
                    Ok(i) => {
                        info = Some(i);
                        ("ok".to_string(), true)
                    }
                    Err(e) => (format!("{e:#}"), false),
                }
            });
            let info = info.unwrap();
            assert_eq!(info.task_store, *expect_serving, "{label}: {info:?}");

            let nc = ctx.bus_connect().unwrap();
            let hosts = agent_bus::task_store_hosts(&nc).unwrap();
            let client = agent_bus::RpcClient::new(nc, Duration::from_secs(5));
            let bctx = agent_bus::Context::background();
            if *expect_serving {
                assert_eq!(hosts, vec!["local"], "{label}: serves/tasks token missing");
                let reply = client
                    .call_tasks(
                        &bctx,
                        Some("local"),
                        &agent_bus::TaskRequest::new(agent_bus::TaskAction::Info),
                    )
                    .unwrap_or_else(|e| panic!("{label}: expected OP_TASKS to answer: {e:#}"));
                assert!(
                    matches!(reply, agent_bus::TaskReply::Info(ref i) if i.store_host == "local"),
                    "{label}: unexpected reply {reply:?}"
                );
            } else {
                assert!(
                    hosts.is_empty(),
                    "{label}: serves/tasks token unexpectedly present: {hosts:?}"
                );
                let err = client
                    .call_tasks(
                        &bctx,
                        Some("local"),
                        &agent_bus::TaskRequest::new(agent_bus::TaskAction::Info),
                    )
                    .unwrap_err();
                assert!(
                    agent_bus::is_no_responders(&err),
                    "{label}: expected NoRespondersError, got {err:#}"
                );
            }

            // Plain text and JSON `agent bus status` both report the role accurately.
            env.take_out();
            bus_status(ctx, false).unwrap();
            let text_out = env.take_out();
            let expect_status_line = format!("  task store: {expect_status}\n");
            assert!(
                text_out.contains(&expect_status_line),
                "{label}: want {expect_status_line:?} in:\n{text_out}"
            );
            bus_status(ctx, true).unwrap();
            let json_out: serde_json::Value = serde_json::from_str(&env.take_out()).unwrap();
            assert_eq!(
                json_out["task_store"],
                serde_json::json!(*expect_status),
                "{label}: {json_out}"
            );
            if *expect_serving {
                assert!(
                    text_out.contains("  install watcher: running\n"),
                    "{label}: expected install watcher: running in:\n{text_out}"
                );
                assert_eq!(
                    json_out["install_watcher"],
                    serde_json::json!("running"),
                    "{label}: {json_out}"
                );
            } else {
                assert!(
                    !text_out.contains("install watcher:"),
                    "{label}: unexpected install watcher line in:\n{text_out}"
                );
                assert!(
                    json_out.get("install_watcher").is_none(),
                    "{label}: unexpected install_watcher JSON field: {json_out}"
                );
            }

            stop.stop();
            run.join().unwrap().expect("serve_bus");
        });

        let err_out = env.take_err();
        if *expect_warn {
            let warn_lines: Vec<&str> = err_out
                .lines()
                .filter(|l| l.contains("tasks not in --remote-ops"))
                .collect();
            assert_eq!(
                warn_lines.len(),
                1,
                "{label}: expected 1 warning line on stderr, got:\n{err_out}"
            );
            assert!(
                warn_lines[0].contains(&fix_cmd),
                "{label}: warning missing fix {fix_cmd:?}:\n{}",
                warn_lines[0]
            );
        } else {
            assert!(
                !err_out.contains("tasks not in --remote-ops"),
                "{label}: unexpected warning on stderr:\n{err_out}"
            );
        }
    }
}

#[test]
fn bus_status_surfaces_stopped_install_watcher() {
    let Some(b) = TestBus::start() else {
        eprintln!("skipping: no agent-busd");
        return;
    };
    let env = TestEnv::new();
    env.ctx.set_termd(Arc::new(NoTerm));
    env.ctx.set_caller_chain(|| Ok(Vec::new()));
    let me = env.ctx.cfg().host.clone();
    let (dir, host) = (b.dir.path().to_path_buf(), b.host.clone());
    env.ctx
        .set_bus_connect(move || agent_bus::connect_local(&dir, &host));
    let _sub = b
        .conn
        .serve(&agent_bus::subject_local(&me, "bus"), move |m| {
            let info = BusInfo {
                host: me.clone(),
                client_url: "tcp/127.0.0.1:12345".into(),
                leaf_addr: String::new(),
                linked_peers: 0,
                trusted: Vec::new(),
                remote_ops: vec![agent_bus::OP_TASKS.into()],
                listen: String::new(),
                task_store: true,
                task_store_setting: Some(true),
                non_agent_namespaces: true,
                non_agent_namespaces_setting: None,
                install_watcher_status: "stopped: subscription closed: bus gone".into(),
                ..Default::default()
            };
            let _ = m.respond(serde_json::to_vec(&info).unwrap());
        })
        .unwrap();
    b.conn.flush().unwrap();

    bus_status(&env.ctx, false).unwrap();
    let text_out = env.take_out();
    assert!(
        text_out.contains("  install watcher: stopped: subscription closed: bus gone\n"),
        "expected stopped install watcher line in:\n{text_out}"
    );

    bus_status(&env.ctx, true).unwrap();
    let json_out: serde_json::Value = serde_json::from_str(&env.take_out()).unwrap();
    assert_eq!(
        json_out["install_watcher"],
        serde_json::json!("stopped: subscription closed: bus gone"),
        "expected stopped install_watcher JSON field: {json_out}"
    );
}

#[test]
fn bus_status_shows_real_port_when_saved_listen_is_port_zero() {
    const BUS_READY_TIMEOUT: Duration = Duration::from_secs(10);

    let Some(busd) = busd_binary() else {
        eprintln!(
            "skipping: no agent-busd binary (run `cargo build -p agent-busd` or `make test`)"
        );
        return;
    };
    let env = TestEnv::new();
    env.ctx.set_termd(Arc::new(NoTerm));
    env.ctx.set_caller_chain(|| Ok(Vec::new()));
    let cfg = env.ctx.cfg().clone();
    agent_bus::init_identity(cfg.bus_dir(), "local").unwrap();
    save_bus_settings(
        &env.ctx,
        &BusSettings {
            listen: "127.0.0.1:0".into(),
            remote_ops: vec!["fleet".into(), "status".into()],
            task_store: Some(false),
            non_agent_namespaces: None,
            ..Default::default()
        },
    )
    .unwrap();
    let args = run_settings(
        &env.ctx,
        &BusRunArgs {
            listen: String::new(),
            remote_ops: Vec::new(),
            task_store: String::new(),
            non_agent_namespaces: String::new(),
            saved: true,
            args: Vec::new(),
            ..Default::default()
        },
        &|_| false,
    )
    .unwrap();
    assert_eq!(args.listen, "127.0.0.1:0");

    // Wake as soon as `serve_bus` writes its startup line (after agent-busd,
    // `status_sub`, and `rmux/local/alive` are declared), then wait on the
    // `rmux/local/alive` liveliness event before calling `query_bus` once.
    struct ReadyNotifyWriter(Option<std::sync::mpsc::SyncSender<()>>);
    impl std::io::Write for ReadyNotifyWriter {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            if !buf.is_empty()
                && let Some(tx) = self.0.take()
            {
                let _ = tx.try_send(());
            }
            Ok(buf.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    let (ready_tx, ready_rx) = std::sync::mpsc::sync_channel::<()>(1);
    let mut serve_ctx = Ctx::new(
        Box::new(ReadyNotifyWriter(Some(ready_tx))),
        Box::new(std::io::sink()),
    );
    serve_ctx.base_cfg = Some(cfg.clone());
    serve_ctx.set_cfg(cfg);
    serve_ctx.set_termd(Arc::new(NoTerm));
    serve_ctx.set_caller_chain(|| Ok(Vec::new()));

    let stop = BusStop::new().unwrap();
    std::thread::scope(|s| {
        let stop_ref = &stop;
        let args_ref = &args;
        let run = s.spawn(move || serve_bus(&serve_ctx, args_ref, Some(busd), stop_ref));
        let _stop_on_panic = StopOnDrop(&stop);

        let deadline = Instant::now() + BUS_READY_TIMEOUT;
        ready_rx
            .recv_timeout(deadline.saturating_duration_since(Instant::now()))
            .expect("serve_bus exited or timed out before coming up");

        let nc = env.ctx.bus_connect().expect("connecting to local bus");
        let alive_key = agent_bus::subject_alive("local");
        let mut alive = nc
            .follow_alive(&alive_key)
            .expect("following rmux/local/alive");
        loop {
            let rem = deadline.saturating_duration_since(Instant::now());
            assert!(
                !rem.is_zero(),
                "timed out waiting for {alive_key} liveliness token"
            );
            let msg = alive
                .next_msg(rem)
                .expect("waiting for rmux/local/alive token");
            if !msg.is_delete() && msg.subject == alive_key {
                break;
            }
        }
        drop(alive);
        nc.close();

        let info = query_bus(&env.ctx, Duration::from_secs(1)).expect("query_bus once alive");
        assert_eq!(info.listen, "127.0.0.1:0");
        let (h, p) = info
            .leaf_addr
            .rsplit_once(':')
            .expect("leaf_addr host:port");
        assert_eq!(h, "127.0.0.1");
        let port: u16 = p.parse().expect("numeric bound port");
        assert!(port > 0, "expected real bound port, got {port}");
        assert!(
            std::net::TcpStream::connect(&info.leaf_addr).is_ok(),
            "bus not listening on reported {}",
            info.leaf_addr
        );

        bus_status(&env.ctx, false).unwrap();
        let text = env.take_out();
        assert!(
            text.contains(&format!("hub, accepting peer links on {}", info.leaf_addr)),
            "bus status text missing real bound addr {}:\n{text}",
            info.leaf_addr
        );
        bus_status(&env.ctx, true).unwrap();
        let json: serde_json::Value = serde_json::from_str(&env.take_out()).unwrap();
        assert_eq!(json["hub_addr"], serde_json::json!(info.leaf_addr));

        stop.stop();
        run.join().unwrap().expect("serve_bus");
    });
}

#[test]
fn left_out_ops_names_what_a_saved_list_lacks() {
    let all: Vec<String> = agent_bus::DEFAULT_REMOTE_OPS
        .iter()
        .map(|s| s.to_string())
        .collect();
    assert_eq!(left_out_ops(&all), None);
    assert_eq!(left_out_ops(&[agent_bus::REMOTE_OPS_DEFAULT.into()]), None);
    assert_eq!(left_out_ops(&[agent_bus::REMOTE_OPS_ALL.into()]), None);
    let old: Vec<String> = all
        .iter()
        .filter(|o| *o != agent_bus::OP_STREAM)
        .cloned()
        .collect();
    let line = left_out_ops(&old).unwrap();
    assert!(
        line.starts_with(&format!(
            "  not served to peers (the default serves them): {}; ",
            agent_bus::OP_STREAM
        )) && line.ends_with("--remote-ops default\n"),
        "{line}"
    );
}

#[test]
fn serve_bus_non_agent_namespaces_default_and_off() {
    let Some(busd) = busd_binary() else {
        eprintln!(
            "skipping: no agent-busd binary (run `cargo build -p agent-busd` or `make test`)"
        );
        return;
    };
    for (flag, expect_on, expect_line) in [
        ("", true, "  non-agent namespaces: on\n"),
        ("off", false, "  non-agent namespaces: off (agents only)\n"),
    ] {
        let env = TestEnv::new();
        env.ctx.set_termd(Arc::new(NoTerm));
        env.ctx.set_caller_chain(|| Ok(Vec::new()));
        let cfg = env.ctx.cfg().clone();
        agent_bus::init_identity(cfg.bus_dir(), "local").unwrap();

        let args = BusRunArgs {
            listen: String::new(),
            remote_ops: agent_bus::DEFAULT_REMOTE_OPS
                .iter()
                .map(|s| s.to_string())
                .collect(),
            task_store: String::new(),
            non_agent_namespaces: flag.into(),
            saved: false,
            args: Vec::new(),
            ..Default::default()
        };
        let stop = BusStop::new().unwrap();
        std::thread::scope(|s| {
            let ctx = &env.ctx;
            let busd = busd.clone();
            let run = s.spawn(|| serve_bus(ctx, &args, Some(busd), &stop));
            let _stop_on_panic = StopOnDrop(&stop);

            let mut info = None;
            agent_base::await_::until("bus status for non-agent-namespaces", || {
                match query_bus(ctx, Duration::from_secs(1)) {
                    Ok(i) => {
                        info = Some(i);
                        ("ok".to_string(), true)
                    }
                    Err(e) => (format!("{e:#}"), false),
                }
            });
            let info = info.unwrap();
            assert_eq!(info.non_agent_namespaces, expect_on, "{flag:?}: {info:?}");

            env.take_out();
            bus_status(ctx, false).unwrap();
            let text_out = env.take_out();
            assert!(
                text_out.contains(expect_line),
                "{flag:?}: want {expect_line:?} in:\n{text_out}"
            );
            bus_status(ctx, true).unwrap();
            let json_out: serde_json::Value = serde_json::from_str(&env.take_out()).unwrap();
            assert_eq!(
                json_out["non_agent_namespaces"],
                serde_json::json!(if expect_on { "on" } else { "off" }),
                "{flag:?}: {json_out}"
            );

            stop.stop();
            run.join().unwrap().expect("serve_bus");
        });
    }
}

// Unexpected death of the child agent-busd wakes serve_bus immediately on the
// exit socket (without polling) and reports an error.
#[test]
fn bus_run_exits_when_busd_dies_unexpectedly() {
    let Some(busd) = busd_binary() else {
        eprintln!(
            "skipping: no agent-busd binary (run `cargo build -p agent-busd` or `make test`)"
        );
        return;
    };
    let env = TestEnv::new();
    let cfg = env.ctx.cfg().clone();
    agent_bus::init_identity(cfg.bus_dir(), "local").unwrap();

    struct ReadyWriter(Option<std::sync::mpsc::SyncSender<()>>);
    impl std::io::Write for ReadyWriter {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            if let Some(tx) = self.0.take() {
                let _ = tx.try_send(());
            }
            Ok(buf.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    let (ready_tx, ready_rx) = std::sync::mpsc::sync_channel::<()>(1);
    let mut serve_ctx = Ctx::new(
        Box::new(ReadyWriter(Some(ready_tx))),
        Box::new(std::io::sink()),
    );
    serve_ctx.base_cfg = Some(cfg.clone());
    serve_ctx.set_cfg(cfg.clone());
    serve_ctx.set_termd(Arc::new(NoTerm));
    serve_ctx.set_caller_chain(|| Ok(Vec::new()));

    let args = BusRunArgs {
        listen: String::new(),
        remote_ops: vec!["fleet".into(), "status".into()],
        task_store: String::new(),
        non_agent_namespaces: String::new(),
        saved: false,
        args: Vec::new(),
        ..Default::default()
    };
    let stop = BusStop::new().unwrap();
    let (done_tx, done_rx) = std::sync::mpsc::sync_channel(1);
    std::thread::scope(|s| {
        let stop_ref = &stop;
        let args_ref = &args;
        let run = s.spawn(move || {
            let res = serve_bus(&serve_ctx, args_ref, Some(busd), stop_ref);
            let _ = done_tx.send(res);
        });
        let _stop_on_panic = StopOnDrop(&stop);

        ready_rx
            .recv_timeout(Duration::from_secs(10))
            .expect("serve_bus never became ready");
        let ready_bytes =
            std::fs::read(std::path::Path::new(&cfg.bus_dir()).join(agent_bus::BUSD_READY_FILE))
                .expect("reading busd.ready");
        let ready: serde_json::Value = serde_json::from_slice(&ready_bytes).unwrap();
        let pid = ready["pid"].as_i64().expect("busd pid") as i32;
        assert!(pid > 0);
        // SAFETY: sending SIGKILL to our scratch test agent-busd child.
        unsafe {
            libc::kill(pid, libc::SIGKILL);
        }

        let res = match done_rx.recv_timeout(Duration::from_secs(10)) {
            Ok(res) => res,
            Err(_) => {
                stop.stop();
                let _ = run.join();
                panic!("serve_bus did not exit within 10s after agent-busd SIGKILL");
            }
        };
        let _ = run.join();
        let err = res.expect_err("serve_bus should report agent-busd death");
        assert!(
            format!("{err:#}").contains("agent-busd stopped"),
            "unexpected error: {err:#}"
        );
    });
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
#[test]
fn stop_signal_write_preserves_errno_on_full_pipe() {
    use std::os::fd::AsRawFd;

    let (_rd, wr) = make_nonblocking_pipe().expect("pipe");
    let chunk = [0u8; 4096];
    loop {
        // SAFETY: writing to our open non-blocking pipe write end until EAGAIN.
        let rc = unsafe { libc::write(wr.as_raw_fd(), chunk.as_ptr().cast(), chunk.len()) };
        if rc < 0 {
            let err = std::io::Error::last_os_error().raw_os_error();
            assert!(
                err == Some(libc::EAGAIN) || err == Some(libc::EWOULDBLOCK),
                "unexpected pipe fill errno: {err:?}"
            );
            break;
        }
    }

    restore_errno(libc::ENOENT);
    write_stop_signal_byte(wr.as_raw_fd());
    assert_eq!(
        save_errno(),
        libc::ENOENT,
        "signal handler self-pipe write must preserve thread errno"
    );
}

#[test]
fn bus_session_env_and_respawn_overlay_configured_vars() {
    let env = TestEnv::new();
    let mut cfg = env.ctx.cfg().clone();
    cfg.termd_namespace = "agents-custom".into();
    cfg.termd_binary = "/opt/bin/g3d-termd".into();
    cfg.g3d_binary = "/opt/bin/g3d".into();

    let ctx = Ctx::new(Box::new(std::io::sink()), Box::new(std::io::sink()));
    ctx.set_cfg(cfg);

    let got = bus_session_env(&ctx);
    assert_eq!(
        got.get("RMUXAI_TERMD_NS").map(String::as_str),
        Some("agents-custom")
    );
    assert_eq!(
        got.get("G3D_TERMD_BIN").map(String::as_str),
        Some("/opt/bin/g3d-termd")
    );
    assert_eq!(
        got.get("G3D_BIN").map(String::as_str),
        Some("/opt/bin/g3d")
    );

    // Also verify `respawn_bus_session` forwards `bus_session_env` to
    // `respawn_pane_with_env` (L1: pre-upgrade bus sessions keep overrides).
    struct RecordingOps {
        respawn_env: std::sync::Mutex<Option<HashMap<String, String>>>,
    }
    impl agent_termd::Ops for RecordingOps {
        fn namespace(&self) -> &str {
            "agents-custom"
        }
        fn create_session(&self, _: &str, _: &HashMap<String, String>) -> anyhow::Result<()> {
            Ok(())
        }
        fn create_session_in(
            &self,
            _: &str,
            _: &str,
            _: &HashMap<String, String>,
        ) -> anyhow::Result<()> {
            Ok(())
        }
        fn kill_session(&self, _: &str) -> anyhow::Result<()> {
            Ok(())
        }
        fn respawn_pane(&self, _: &str) -> anyhow::Result<()> {
            Ok(())
        }
        fn respawn_pane_with_env(
            &self,
            _: &str,
            extra_env: &HashMap<String, String>,
        ) -> anyhow::Result<()> {
            *self.respawn_env.lock().unwrap() = Some(extra_env.clone());
            Ok(())
        }
        fn session_exists(&self, _: &str) -> anyhow::Result<bool> {
            Ok(true)
        }
        fn list_sessions(&self) -> anyhow::Result<Vec<agent_termd::Session>> {
            Ok(Vec::new())
        }
        fn send_keys(&self, _: &str, _: &str) -> anyhow::Result<()> {
            Ok(())
        }
        fn send_special_key(&self, _: &str, _: &str) -> anyhow::Result<()> {
            Ok(())
        }
        fn paste_text(&self, _: &str, _: &str) -> anyhow::Result<()> {
            Ok(())
        }
        fn capture(&self, _: &str, _: i32) -> anyhow::Result<String> {
            Ok(String::new())
        }
        fn capture_styled(&self, _: &str, _: i32) -> anyhow::Result<String> {
            Ok(String::new())
        }
        fn pane_pids(&self) -> anyhow::Result<HashMap<i32, String>> {
            Ok(HashMap::new())
        }
    }

    let ops = Arc::new(RecordingOps {
        respawn_env: std::sync::Mutex::new(None),
    });
    ctx.set_termd(Arc::clone(&ops) as Arc<dyn agent_termd::Ops>);
    respawn_bus_session(&ctx).unwrap();
    let passed = ops.respawn_env.lock().unwrap().clone().unwrap();
    assert_eq!(passed, got);
}

#[test]
fn is_busd_command_verifies_exe_and_bus_dir() {
    let dir = tempfile::tempdir().unwrap();
    let bus_dir = dir.path().join("bus");
    std::fs::create_dir_all(&bus_dir).unwrap();
    let bus_dir_str = bus_dir.to_string_lossy().into_owned();
    let other_dir = dir.path().join("other-bus");
    std::fs::create_dir_all(&other_dir).unwrap();
    let other_dir_str = other_dir.to_string_lossy().into_owned();

    let good_args = vec![
        "/usr/local/bin/agent-busd".to_string(),
        "--dir".to_string(),
        bus_dir_str.clone(),
        "--host".to_string(),
        "local".to_string(),
    ];
    assert!(is_busd_command(
        Some(Path::new("/usr/local/bin/agent-busd")),
        &good_args,
        &bus_dir,
    ));
    // Upgraded Linux binary shows " (deleted)" in /proc/<pid>/exe.
    assert!(is_busd_command(
        Some(Path::new("/usr/local/bin/agent-busd (deleted)")),
        &good_args,
        &bus_dir,
    ));
    // `--dir=<path>` form.
    let eq_args = vec![
        "agent-busd".to_string(),
        format!("--dir={bus_dir_str}"),
        "--host".to_string(),
        "local".to_string(),
    ];
    assert!(is_busd_command(
        Some(Path::new("/opt/bin/agent-busd")),
        &eq_args,
        &bus_dir,
    ));
    // Whitespace-split fallback when a directory path contains spaces.
    let spaced_dir = dir.path().join("my bus dir");
    std::fs::create_dir_all(&spaced_dir).unwrap();
    let spaced_parts: Vec<String> = spaced_dir
        .to_string_lossy()
        .split_whitespace()
        .map(str::to_string)
        .collect();
    let mut split_args = vec!["agent-busd".to_string(), "--dir".to_string()];
    split_args.extend(spaced_parts);
    split_args.extend(["--host".to_string(), "local".to_string()]);
    assert!(is_busd_command(
        Some(Path::new("/usr/local/bin/agent-busd")),
        &split_args,
        &spaced_dir,
    ));

    // Wrong executable (even with spoofed argv[0]) must be rejected.
    assert!(!is_busd_command(
        Some(Path::new("/bin/sh")),
        &good_args,
        &bus_dir,
    ));
    // Wrong --dir must be rejected.
    let wrong_dir_args = vec![
        "/usr/local/bin/agent-busd".to_string(),
        "--dir".to_string(),
        other_dir_str,
        "--host".to_string(),
        "local".to_string(),
    ];
    assert!(!is_busd_command(
        Some(Path::new("/usr/local/bin/agent-busd")),
        &wrong_dir_args,
        &bus_dir,
    ));
    // Missing --dir must be rejected.
    assert!(!is_busd_command(
        Some(Path::new("/usr/local/bin/agent-busd")),
        &["agent-busd".to_string(), "--host".to_string(), "local".to_string()],
        &bus_dir,
    ));
}

/// Minimal in-memory `agent_termd::Ops` for deterministic stop-escalation tests:
/// removing a session never kills external child processes, mirroring macOS
/// `g3d-termd`'s inability to signal a `setsid()`-detached `agent-busd`.
struct StopEscalationTermd {
    session: String,
    pane_pid: i32,
    exists: AtomicBool,
    killed: AtomicBool,
    recreated: AtomicBool,
    preserved_spec: Mutex<Option<agent_termd::SessionRespawnSpec>>,
    recreated_from_spec: Mutex<Option<(agent_termd::SessionRespawnSpec, HashMap<String, String>)>>,
}

impl StopEscalationTermd {
    fn new(session: &str, pane_pid: i32) -> Self {
        let mut req_env = HashMap::new();
        req_env.insert("PRESERVED_KEY".into(), "preserved_val".into());
        Self {
            session: session.to_string(),
            pane_pid,
            exists: AtomicBool::new(true),
            killed: AtomicBool::new(false),
            recreated: AtomicBool::new(false),
            preserved_spec: Mutex::new(Some(agent_termd::SessionRespawnSpec {
                cwd: "/tmp".into(),
                base_env: BTreeMap::new(),
                req_env,
                argv: None,
                label: None,
            })),
            recreated_from_spec: Mutex::new(None),
        }
    }
}

impl agent_termd::Ops for StopEscalationTermd {
    fn create_session(&self, name: &str, _env: &HashMap<String, String>) -> anyhow::Result<()> {
        assert_eq!(name, self.session);
        self.exists.store(true, Ordering::SeqCst);
        self.recreated.store(true, Ordering::SeqCst);
        Ok(())
    }
    fn create_session_in(
        &self,
        name: &str,
        _dir: &str,
        env: &HashMap<String, String>,
    ) -> anyhow::Result<()> {
        self.create_session(name, env)
    }
    fn kill_session(&self, name: &str) -> anyhow::Result<()> {
        assert_eq!(name, self.session);
        if !self.exists.swap(false, Ordering::SeqCst) {
            anyhow::bail!("session {name} not found");
        }
        self.killed.store(true, Ordering::SeqCst);
        Ok(())
    }
    fn respawn_pane(&self, name: &str) -> anyhow::Result<()> {
        assert_eq!(name, self.session);
        self.exists.store(true, Ordering::SeqCst);
        self.recreated.store(true, Ordering::SeqCst);
        Ok(())
    }
    fn session_respawn_spec(
        &self,
        session: &str,
    ) -> anyhow::Result<Option<agent_termd::SessionRespawnSpec>> {
        if session == self.session && self.exists.load(Ordering::SeqCst) {
            Ok(self.preserved_spec.lock().unwrap().clone())
        } else {
            Ok(None)
        }
    }
    fn create_session_from_spec(
        &self,
        session: &str,
        spec: &agent_termd::SessionRespawnSpec,
        extra_env: &HashMap<String, String>,
    ) -> anyhow::Result<()> {
        assert_eq!(session, self.session);
        *self.recreated_from_spec.lock().unwrap() = Some((spec.clone(), extra_env.clone()));
        self.exists.store(true, Ordering::SeqCst);
        self.recreated.store(true, Ordering::SeqCst);
        Ok(())
    }
    fn session_exists(&self, name: &str) -> anyhow::Result<bool> {
        Ok(name == self.session && self.exists.load(Ordering::SeqCst))
    }
    fn list_sessions(&self) -> anyhow::Result<Vec<agent_termd::Session>> {
        if self.exists.load(Ordering::SeqCst) {
            Ok(vec![agent_termd::Session {
                name: self.session.clone(),
                ..Default::default()
            }])
        } else {
            Ok(Vec::new())
        }
    }
    fn send_keys(&self, _session: &str, _text: &str) -> anyhow::Result<()> {
        Ok(())
    }
    fn paste_text(&self, _session: &str, _text: &str) -> anyhow::Result<()> {
        Ok(())
    }
    fn send_special_key(&self, _session: &str, _key: &str) -> anyhow::Result<()> {
        Ok(())
    }
    fn capture(&self, _session: &str, _lines: i32) -> anyhow::Result<String> {
        Ok(String::new())
    }
    fn capture_styled(&self, _session: &str, _lines: i32) -> anyhow::Result<String> {
        Ok(String::new())
    }
    fn pane_pids(&self) -> anyhow::Result<HashMap<i32, String>> {
        let mut m = HashMap::new();
        if self.exists.load(Ordering::SeqCst) {
            m.insert(self.pane_pid, self.session.clone());
        }
        Ok(m)
    }
}

#[test]
fn watch_bus_processes_verifies_ready_pid_and_escalates_sigterm_on_detached_busd() {
    let Some(bin) = busd_binary() else {
        eprintln!("skipping: no agent-busd");
        return;
    };
    let _name = SessionName::set("escalate-term-rmux-bus");
    let env = TestEnv::new();
    env.no_bus();
    let bus_dir = PathBuf::from(env.ctx.cfg().bus_dir());
    let host = env.ctx.cfg().host.clone();
    std::fs::create_dir_all(&bus_dir).unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&bus_dir, std::fs::Permissions::from_mode(0o700)).unwrap();
    }
    agent_bus::init_identity(&bus_dir, &host).unwrap();

    // 1. An unrelated process whose PID is placed in busd.ready must never be
    // watched or signalled.
    let mut unrelated = std::process::Command::new("cat")
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::null())
        .spawn()
        .unwrap();
    let unrelated_pid = unrelated.id() as i32;
    std::fs::write(
        bus_dir.join(agent_bus::BUSD_READY_FILE),
        format!(r#"{{"pid":{unrelated_pid},"client_url":"unixsock-stream/fake"}}"#),
    )
    .unwrap();
    let empty_termd = Arc::new(StopEscalationTermd::new(&bus_session(), 1));
    empty_termd.exists.store(false, Ordering::SeqCst);
    let watched = watch_bus_processes_in(&bus_dir, empty_termd.as_ref(), &bus_session()).unwrap();
    assert!(
        !watched.watches.iter().any(|w| w.pid() == unrelated_pid),
        "unrelated PID from stale busd.ready must not be watched"
    );
    assert!(watched.busd_owner.is_none());
    drop(unrelated.stdin.take());
    let _ = unrelated.wait();
    let _ = std::fs::remove_file(bus_dir.join(agent_bus::BUSD_READY_FILE));

    // 2. Start a real pipeless (`setsid()`, `busd.ready`) `agent-busd` outside
    // the mock termd session: `kill_session` cannot reach it, so escalation
    // must watch it via `busd.ready`, verify `is_our_busd_pid`, stop it via
    // direct `SIGTERM` on its `ExitWatch`, report the step, and recreate the
    // session from its snapshotted respawn spec.
    let daemon = agent_bus::start_daemon_pipeless(agent_bus::DaemonConfig {
        dir: bus_dir.clone(),
        host: host.clone(),
        leaf_listen: String::new(),
        remote_ops: None,
        busd_path: Some(bin),
    })
    .expect("start pipeless agent-busd");
    let busd_pid = daemon.pid().expect("running busd pid");
    assert!(
        is_our_busd_pid(busd_pid, &bus_dir),
        "real agent-busd must pass is_our_busd_pid"
    );
    let other_dir = tempfile::tempdir().unwrap();
    assert!(
        !is_our_busd_pid(busd_pid, other_dir.path()),
        "real agent-busd must fail is_our_busd_pid for a different bus dir"
    );

    // Pane PID is an unrelated dummy shell (no child inside the session), while
    // `busd.ready` names our verified `setsid()` `agent-busd`.
    let mut dummy_shell = std::process::Command::new("cat")
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::null())
        .spawn()
        .unwrap();
    let termd = Arc::new(StopEscalationTermd::new(
        &bus_session(),
        dummy_shell.id() as i32,
    ));
    env.ctx.set_termd(termd.clone());

    stop_bus_session_with(
        &env.ctx,
        true,
        BusStopTiming {
            ctrl_c: Duration::from_millis(20),
            sigterm: Duration::from_secs(10),
            sigkill: Duration::from_secs(5),
        },
    )
    .expect("stop_bus_session_with must stop detached busd via SIGTERM");

    assert!(termd.killed.load(Ordering::SeqCst));
    assert!(termd.recreated.load(Ordering::SeqCst));
    assert!(termd.session_exists(&bus_session()).unwrap());
    let (spec, _) = termd
        .recreated_from_spec
        .lock()
        .unwrap()
        .clone()
        .expect("recreated session should preserve captured respawn spec");
    assert_eq!(
        spec.req_env.get("PRESERVED_KEY").map(String::as_str),
        Some("preserved_val")
    );
    let err = env.take_err();
    assert!(
        err.contains("killing its session and sending SIGTERM")
            && err.contains("the old bus stopped after SIGTERM"),
        "expected SIGTERM step notices on stderr, got:\n{err}"
    );
    assert_exits(&daemon, "after direct SIGTERM");
    for runtime_file in [
        agent_bus::BUS_SOCKET_FILE,
        agent_bus::BUS_URL_FILE,
        agent_bus::BUSD_READY_FILE,
        agent_bus::BUSD_LINKS_FILE,
    ] {
        assert!(
            !bus_dir.join(runtime_file).exists(),
            "stale runtime file {runtime_file} remained after stop"
        );
    }
    drop(dummy_shell.stdin.take());
    let _ = dummy_shell.wait();
    daemon.shutdown();
}

#[test]
fn pause_bus_session_escalates_to_sigkill_and_never_leaves_empty_session_on_failure() {
    let _name = SessionName::set("escalate-kill-rmux-bus");
    let scratch = tempfile::tempdir().unwrap();
    let mkfifo = |name: &str| {
        let p = scratch.path().join(name);
        let c = std::ffi::CString::new(p.to_string_lossy().as_bytes()).unwrap();
        // SAFETY: valid NUL-terminated path.
        assert_eq!(unsafe { libc::mkfifo(c.as_ptr(), 0o600) }, 0);
        p
    };

    // Helper: spawns a parent sh (representing the session shell) that spawns
    // a child ignoring INT and TERM, blocked on a FIFO until killed.
    let spawn_stubborn = |tag: &str| {
        let ready = mkfifo(&format!("ready-{tag}"));
        let hold = mkfifo(&format!("hold-{tag}"));
        let hold_rw = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(&hold)
            .unwrap();
        let script = format!(
            "sh -c 'trap \"\" INT TERM; echo $$ > {r}; cat < {h} > /dev/null' & wait",
            r = shell_quote(&ready.to_string_lossy()),
            h = shell_quote(&hold.to_string_lossy()),
        );
        let parent = std::process::Command::new("sh")
            .args(["-c", &script])
            .stdin(std::process::Stdio::null())
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .spawn()
            .unwrap();
        let child_pid: i32 = std::fs::read_to_string(&ready)
            .unwrap()
            .trim()
            .parse()
            .unwrap();
        (parent, child_pid, hold_rw)
    };

    // 1. Child ignores INT and TERM: pause escalates Ctrl-C -> SIGTERM -> SIGKILL,
    // kills the stubborn child, reports the step, and recreates the session.
    {
        let env = TestEnv::new();
        env.no_bus();
        let (mut parent, child_pid, _hold_rw) = spawn_stubborn("sigkill");
        let termd = Arc::new(StopEscalationTermd::new(
            &bus_session(),
            parent.id() as i32,
        ));
        env.ctx.set_termd(termd.clone());

        stop_bus_session_with(
            &env.ctx,
            true,
            BusStopTiming {
                ctrl_c: Duration::from_millis(20),
                sigterm: Duration::from_millis(20),
                sigkill: Duration::from_secs(5),
            },
        )
        .expect("SIGKILL escalation must stop a process ignoring SIGTERM");

        assert!(termd.killed.load(Ordering::SeqCst));
        assert!(termd.recreated.load(Ordering::SeqCst));
        assert!(termd.session_exists(&bus_session()).unwrap());
        let err = env.take_err();
        assert!(
            err.contains("killing its session and sending SIGTERM")
                && err.contains("sending SIGKILL")
                && err.contains("the old bus stopped after SIGKILL"),
            "expected SIGTERM -> SIGKILL step notices, got:\n{err}"
        );
        // Stubborn child is dead (cannot open watch or already exited).
        if let Some(w) = ExitWatch::open(child_pid).unwrap() {
            assert!(w.wait_until(Instant::now()).unwrap());
        }
        let _ = parent.wait();
    }

    // 2. When a process survives even the SIGKILL step, pause_bus_session must
    // fail AND must NOT recreate an empty rmux-bus session.
    {
        let env = TestEnv::new();
        env.no_bus();
        let (mut parent, child_pid, hold_rw) = spawn_stubborn("fail");
        let termd = Arc::new(StopEscalationTermd::new(
            &bus_session(),
            parent.id() as i32,
        ));
        env.ctx.set_termd(termd.clone());

        let err = stop_bus_session_with_signaler(
            &env.ctx,
            true,
            BusStopTiming {
                ctrl_c: Duration::from_millis(20),
                sigterm: Duration::from_millis(20),
                sigkill: Duration::from_millis(20),
            },
            |_w, sig| {
                // Deliver SIGTERM normally (ignored by child), withhold SIGKILL
                // to deterministically simulate an unexitable process.
                if sig == libc::SIGKILL {
                    Ok(false)
                } else {
                    Ok(true)
                }
            },
        )
        .expect_err("surviving process after SIGKILL must fail pause_bus_session");

        let msg = format!("{err:#}");
        assert!(
            msg.contains("still runs") && msg.contains("after SIGKILL"),
            "unexpected failure message: {msg}"
        );
        assert!(termd.killed.load(Ordering::SeqCst));
        assert!(
            !termd.recreated.load(Ordering::SeqCst)
                && !termd.session_exists(&bus_session()).unwrap(),
            "failed pause_bus_session must never leave an empty rmux-bus session behind"
        );

        // Clean up the test child cleanly by closing its hold FIFO + SIGKILL.
        drop(hold_rw);
        // SAFETY: terminating our own test child by exact PID.
        unsafe {
            libc::kill(child_pid, libc::SIGKILL);
        }
        let _ = parent.kill();
        let _ = parent.wait();
    }
}

#[test]
fn start_bus_session_removes_empty_session_when_bus_exits_without_coming_up() {
    crate::require_termd!();
    let termd_env = TestEnv::with_termd();
    let _name = SessionName::set("exited-clean-rmux-bus");
    let termd = termd_env.termd_ops();

    let env = TestEnv::new();
    env.no_bus();
    env.ctx.set_termd(Arc::clone(termd));
    let bus_dir = env.ctx.cfg().bus_dir();
    let host = env.ctx.cfg().host.clone();
    std::fs::create_dir_all(&bus_dir).unwrap();
    agent_bus::init_identity(&bus_dir, &host).unwrap();

    // Point agent_binary at a tiny script that fails immediately so `run_bus_in`
    // observes `BusWait::Exited`.
    let scratch = tempfile::tempdir().unwrap();
    let fake_agent = scratch.path().join("fake-agent");
    agent_base::util::write_exec_script(&fake_agent, "#!/bin/sh\necho boom >&2\nexit 1\n", 0o755)
        .unwrap();
    let mut cfg = env.ctx.cfg().clone();
    cfg.agent_binary = fake_agent.to_string_lossy().into_owned();
    let ctx = Ctx::new(Box::new(Vec::new()), Box::new(Vec::new()));
    ctx.set_cfg(cfg);
    ctx.set_bus_connect(|| Err(agent_bus::ErrNoBus.into()));
    ctx.set_termd(Arc::clone(termd));

    let err = start_bus_session(&ctx, &BusSettings::default())
        .expect_err("immediately-exiting bus must fail start_bus_session");
    assert!(
        format!("{err:#}").contains("the bus exited in session"),
        "unexpected error: {err:#}"
    );
    assert!(
        !termd.session_exists(&bus_session()).unwrap(),
        "start_bus_session must remove the empty bus session after BusWait::Exited"
    );
}

#[test]
fn serve_bus_declares_alive_only_after_local_bus_answers() {
    let Some(busd_bin) = busd_binary() else {
        eprintln!("skipping: no agent-busd");
        return;
    };
    let env = TestEnv::new();
    let host = env.ctx.cfg().host.clone();
    let bus_dir = PathBuf::from(env.ctx.cfg().bus_dir());
    std::fs::create_dir_all(&bus_dir).unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&bus_dir, std::fs::Permissions::from_mode(0o700)).unwrap();
    }
    agent_bus::init_identity(&bus_dir, &host).unwrap();

    let stop = BusStop::new().unwrap();
    let cfg = env.ctx.cfg().clone();
    let ctx = Ctx::new(Box::new(std::io::sink()), Box::new(std::io::sink()));
    ctx.set_cfg(cfg);
    ctx.set_termd(Arc::new(NoTerm));
    let args = BusRunArgs {
        listen: String::new(),
        remote_ops: vec!["fleet".into()],
        saved: false,
        task_store: String::new(),
        non_agent_namespaces: String::new(),
        args: Vec::new(),
        ..Default::default()
    };

    let mut watcher = crate::cli::bus_dir_watch::BusDirWatcher::open(&bus_dir);
    let watch_fd = watcher.raw_fd().expect("BusDirWatcher fd");
    let bus_dir_watch = bus_dir.clone();
    let host_watch = host.clone();

    std::thread::scope(|s| {
        let run = s.spawn(|| serve_bus(&ctx, &args, Some(busd_bin.clone()), &stop));
        let _stop_on_panic = StopOnDrop(&stop);

        // Connect as soon as `bus.sock` appears, watch `rmux/<host>/alive`, and
        // assert that the very instant `alive` fires, `local/bus` already answers.
        let deadline = Instant::now() + BUS_START_TIMEOUT;
        let nc = loop {
            if let Ok(nc) = agent_bus::connect_local_timeout(
                &bus_dir_watch,
                &host_watch,
                Duration::from_secs(2),
            ) {
                break nc;
            }
            let left = deadline.saturating_duration_since(Instant::now());
            assert!(!left.is_zero(), "timed out connecting to bus.sock");
            let ms =
                libc::c_int::try_from(left.as_micros().div_ceil(1000)).unwrap_or(libc::c_int::MAX);
            let mut pfd = libc::pollfd {
                fd: watch_fd,
                events: libc::POLLIN,
                revents: 0,
            };
            // SAFETY: valid pollfd for watcher fd.
            let rc = unsafe { libc::poll(&mut pfd, 1, ms) };
            if rc > 0 {
                watcher.drain_events(pfd.revents);
            }
        };

        let (alive_tx, alive_rx) = std::sync::mpsc::sync_channel::<()>(1);
        let alive_watch = nc
            .watch_alive_timeout(
                &agent_bus::subject_alive(&host_watch),
                Duration::from_secs(5),
                move || {
                    let _ = alive_tx.try_send(());
                },
            )
            .expect("watch own alive token");

        alive_rx
            .recv_timeout(BUS_START_TIMEOUT)
            .expect("rmux/<host>/alive never fired");
        let reply = nc
            .request(
                &agent_bus::subject_local(&host_watch, "bus"),
                Vec::new(),
                Duration::from_secs(2),
            )
            .expect("rmux/<host>/local/bus must already answer once alive is declared");
        let info: BusInfo = serde_json::from_slice(&reply.data).expect("valid BusInfo JSON");
        assert_eq!(info.host, host_watch);

        drop(alive_watch);
        nc.close();
        stop.stop();
        run.join().unwrap().expect("serve_bus exited cleanly");
    });
}

#[test]
fn start_bus_session_removes_empty_session_on_typing_failure() {
    struct FailTypingTermd {
        inner: StopEscalationTermd,
        fail_send_keys: bool,
        fail_enter: bool,
    }
    impl agent_termd::Ops for FailTypingTermd {
        fn create_session(&self, name: &str, env: &HashMap<String, String>) -> anyhow::Result<()> {
            self.inner.create_session(name, env)
        }
        fn create_session_in(
            &self,
            name: &str,
            dir: &str,
            env: &HashMap<String, String>,
        ) -> anyhow::Result<()> {
            self.inner.create_session_in(name, dir, env)
        }
        fn create_session_with_argv(
            &self,
            name: &str,
            _argv: &[String],
            env: &HashMap<String, String>,
        ) -> anyhow::Result<()> {
            self.inner.create_session(name, env)
        }
        fn kill_session(&self, name: &str) -> anyhow::Result<()> {
            self.inner.kill_session(name)
        }
        fn respawn_pane(&self, name: &str) -> anyhow::Result<()> {
            self.inner.respawn_pane(name)
        }
        fn session_exists(&self, name: &str) -> anyhow::Result<bool> {
            self.inner.session_exists(name)
        }
        fn list_sessions(&self) -> anyhow::Result<Vec<agent_termd::Session>> {
            self.inner.list_sessions()
        }
        fn send_keys(&self, _session: &str, _text: &str) -> anyhow::Result<()> {
            if self.fail_send_keys {
                anyhow::bail!("simulated send_keys failure");
            }
            Ok(())
        }
        fn paste_text(&self, _session: &str, _text: &str) -> anyhow::Result<()> {
            Ok(())
        }
        fn send_special_key(&self, _session: &str, key: &str) -> anyhow::Result<()> {
            if self.fail_enter && key == "Enter" {
                anyhow::bail!("simulated Enter key failure");
            }
            Ok(())
        }
        fn capture(&self, _session: &str, _lines: i32) -> anyhow::Result<String> {
            Ok(String::new())
        }
        fn capture_styled(&self, _session: &str, _lines: i32) -> anyhow::Result<String> {
            Ok(String::new())
        }
        fn pane_pids(&self) -> anyhow::Result<HashMap<i32, String>> {
            self.inner.pane_pids()
        }
    }

    let _name = SessionName::set("typing-fail-rmux-bus");
    let mut dummy_shell = std::process::Command::new("cat")
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::null())
        .spawn()
        .unwrap();
    let pane_pid = dummy_shell.id() as i32;

    for (fail_send_keys, fail_enter, expect_msg) in [
        (true, false, "simulated send_keys failure"),
        (false, true, "simulated Enter key failure"),
    ] {
        let env = TestEnv::new();
        env.no_bus();
        let bus_dir = env.ctx.cfg().bus_dir();
        let host = env.ctx.cfg().host.clone();
        std::fs::create_dir_all(&bus_dir).unwrap();
        agent_bus::init_identity(&bus_dir, &host).unwrap();

        let inner = StopEscalationTermd::new(&bus_session(), pane_pid);
        inner.exists.store(false, Ordering::SeqCst);
        let termd = Arc::new(FailTypingTermd {
            inner,
            fail_send_keys,
            fail_enter,
        });
        let mut cfg = env.ctx.cfg().clone();
        cfg.agent_binary = "/bin/echo".into();
        let ctx = Ctx::new(Box::new(Vec::new()), Box::new(Vec::new()));
        ctx.set_cfg(cfg);
        ctx.set_bus_connect(|| Err(agent_bus::ErrNoBus.into()));
        ctx.set_termd(termd.clone());

        let err = start_bus_session(&ctx, &BusSettings::default())
            .expect_err("typing failure must fail start_bus_session");
        assert!(
            format!("{err:#}").contains(expect_msg),
            "unexpected error: {err:#}"
        );
        assert!(
            !termd.session_exists(&bus_session()).unwrap(),
            "empty bus session must be cleaned up on {expect_msg}"
        );
    }

    drop(dummy_shell.stdin.take());
    let _ = dummy_shell.wait();
}

#[test]
fn watch_bus_processes_and_escalation_survive_bus_processes_in_error() {
    let Some(bin) = busd_binary() else {
        eprintln!("skipping: no agent-busd");
        return;
    };
    struct FailingPaneTermd {
        inner: StopEscalationTermd,
    }
    impl agent_termd::Ops for FailingPaneTermd {
        fn create_session(&self, name: &str, env: &HashMap<String, String>) -> anyhow::Result<()> {
            self.inner.create_session(name, env)
        }
        fn create_session_in(
            &self,
            name: &str,
            dir: &str,
            env: &HashMap<String, String>,
        ) -> anyhow::Result<()> {
            self.inner.create_session_in(name, dir, env)
        }
        fn create_session_with_argv(
            &self,
            name: &str,
            _argv: &[String],
            env: &HashMap<String, String>,
        ) -> anyhow::Result<()> {
            self.inner.create_session(name, env)
        }
        fn kill_session(&self, name: &str) -> anyhow::Result<()> {
            self.inner.kill_session(name)
        }
        fn respawn_pane(&self, name: &str) -> anyhow::Result<()> {
            self.inner.respawn_pane(name)
        }
        fn session_exists(&self, name: &str) -> anyhow::Result<bool> {
            self.inner.session_exists(name)
        }
        fn list_sessions(&self) -> anyhow::Result<Vec<agent_termd::Session>> {
            self.inner.list_sessions()
        }
        fn send_keys(&self, session: &str, text: &str) -> anyhow::Result<()> {
            self.inner.send_keys(session, text)
        }
        fn paste_text(&self, session: &str, text: &str) -> anyhow::Result<()> {
            self.inner.paste_text(session, text)
        }
        fn send_special_key(&self, session: &str, key: &str) -> anyhow::Result<()> {
            self.inner.send_special_key(session, key)
        }
        fn capture(&self, session: &str, lines: i32) -> anyhow::Result<String> {
            self.inner.capture(session, lines)
        }
        fn capture_styled(&self, session: &str, lines: i32) -> anyhow::Result<String> {
            self.inner.capture_styled(session, lines)
        }
        fn pane_pids(&self) -> anyhow::Result<HashMap<i32, String>> {
            anyhow::bail!("simulated transient first_pane failure")
        }
    }

    let _name = SessionName::set("m3-pane-err-rmux-bus");
    let env = TestEnv::new();
    env.no_bus();
    let bus_dir = PathBuf::from(env.ctx.cfg().bus_dir());
    let host = env.ctx.cfg().host.clone();
    std::fs::create_dir_all(&bus_dir).unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&bus_dir, std::fs::Permissions::from_mode(0o700)).unwrap();
    }
    agent_bus::init_identity(&bus_dir, &host).unwrap();

    let daemon = agent_bus::start_daemon_pipeless(agent_bus::DaemonConfig {
        dir: bus_dir.clone(),
        host,
        leaf_listen: String::new(),
        remote_ops: None,
        busd_path: Some(bin),
    })
    .expect("start pipeless agent-busd");
    let busd_pid = daemon.pid().expect("running busd pid");

    let termd = Arc::new(FailingPaneTermd {
        inner: StopEscalationTermd::new(&bus_session(), 0),
    });
    let watched = watch_bus_processes_in(&bus_dir, termd.as_ref(), &bus_session())
        .expect("bus_processes_in error must not fail watch_bus_processes_in");
    assert!(
        watched.session_err.is_some(),
        "expected session_err to record first_pane failure"
    );
    assert!(
        watched.watches.iter().any(|w| w.pid() == busd_pid),
        "verified busd.ready PID must still be watched when bus_processes_in fails"
    );
    assert_eq!(watched.busd_owner.map(|o| o.pid), Some(busd_pid));

    env.ctx.set_termd(termd.clone());
    stop_bus_session_with(
        &env.ctx,
        true,
        BusStopTiming {
            ctrl_c: Duration::from_millis(20),
            sigterm: Duration::from_secs(10),
            sigkill: Duration::from_secs(5),
        },
    )
    .expect("stop_bus_session_with must still escalate and stop busd despite first_pane error");
    assert_exits(&daemon, "by escalation, though bus_processes_in errored");
    let err = env.take_err();
    assert!(
        err.contains("still watching bus process")
            && err.contains("the old bus stopped after SIGTERM"),
        "expected session_err note and SIGTERM stop notice, got:\n{err}"
    );
    daemon.shutdown();
}

#[test]
fn bus_shell_argv_selects_no_rc_no_history_shell() {
    assert_eq!(
        bus_shell_argv_for(true, None, |p| p == "/bin/zsh" || p == "/bin/bash"),
        vec!["/bin/zsh", "-f", "-d"]
    );
    assert_eq!(
        bus_shell_argv_for(false, None, |p| p == "/bin/zsh" || p == "/bin/bash"),
        vec!["/bin/bash", "--noprofile", "--norc", "+o", "history"]
    );
    assert_eq!(
        bus_shell_argv_for(false, Some("/opt/termux"), |p| p == "/opt/termux/bin/bash"),
        vec!["/opt/termux/bin/bash", "--noprofile", "--norc", "+o", "history"]
    );
    assert_eq!(
        bus_shell_argv_for(false, None, |p| p == "/usr/bin/zsh"),
        vec!["/usr/bin/zsh", "-f", "-d"]
    );
    assert_eq!(
        bus_shell_argv_for(false, None, |p| p == "/bin/sh"),
        vec!["/bin/sh"]
    );
    assert_eq!(bus_shell_argv_for(false, None, |_| false), vec!["sh"]);
}

#[test]
fn bus_session_create_and_respawn_run_no_rc_shell_with_preserved_env() {
    crate::require_termd!();
    let termd_env = TestEnv::with_termd();
    let _name = SessionName::set("no-rc-shell-rmux-bus");
    let termd = termd_env.termd_ops();

    let env = TestEnv::new();
    let mut cfg = env.ctx.cfg().clone();
    cfg.termd_namespace = "agents-custom-norc".into();
    let ctx = Ctx::new(Box::new(Vec::new()), Box::new(Vec::new()));
    ctx.set_cfg(cfg);
    ctx.set_termd(Arc::clone(termd));

    let want_argv = bus_shell_argv();
    let session = bus_session();
    termd
        .create_session_with_argv(&session, &want_argv, &bus_session_env(&ctx))
        .unwrap();
    let before = termd.first_pane(&session).unwrap();
    let args = agent_base::util::proc_args(before.pid).expect("read rmux-bus root argv");
    assert_eq!(
        args.get(1..),
        want_argv.get(1..),
        "rmux-bus root shell must run with no-rc flags {want_argv:?}, got {args:?}"
    );
    assert_eq!(
        termd.session_env(&session, "RMUXAI_TERMD_NS"),
        "agents-custom-norc"
    );

    respawn_bus_session(&ctx).unwrap();
    let after = termd.first_pane(&session).unwrap();
    assert_ne!(after.pid, before.pid, "respawn should start a fresh shell");
    let after_args = agent_base::util::proc_args(after.pid).expect("read respawned argv");
    assert_eq!(
        after_args.get(1..),
        want_argv.get(1..),
        "respawned rmux-bus must run with no-rc flags {want_argv:?}, got {after_args:?}"
    );
    assert_eq!(
        termd.session_env(&session, "RMUXAI_TERMD_NS"),
        "agents-custom-norc"
    );
    let _ = termd.kill_session(&session);
}

#[test]
fn bus_ops_plain_and_json_match_contract() {
    let mut env = TestEnv::new();

    // Plain output: one default op per line, no running bus required.
    let (out, res) = env.run(&["bus", "ops"]);
    assert!(res.is_ok(), "agent bus ops failed: {res:?}\n{out}");
    let lines: Vec<&str> = out.lines().collect();
    assert_eq!(lines, agent_bus::DEFAULT_REMOTE_OPS);
    assert!(
        out.ends_with('\n'),
        "plain output should end with a trailing newline"
    );

    // JSON output: served ops, default_remote_ops, and retired ops with metadata.
    let (json_out, res) = env.run(&["bus", "ops", "--json"]);
    assert!(res.is_ok(), "agent bus ops --json failed: {res:?}\n{json_out}");
    let v: serde_json::Value = serde_json::from_str(&json_out).expect("valid JSON");
    let got_ops: Vec<&str> = v["ops"]
        .as_array()
        .expect("ops array")
        .iter()
        .map(|x| x.as_str().expect("op string"))
        .collect();
    let got_defaults: Vec<&str> = v["default_remote_ops"]
        .as_array()
        .expect("default_remote_ops array")
        .iter()
        .map(|x| x.as_str().expect("op string"))
        .collect();
    assert_eq!(got_ops, agent_bus::ALL_OPS);
    assert_eq!(got_defaults, agent_bus::DEFAULT_REMOTE_OPS);

    // Extra positional args are rejected.
    let (_, res) = env.run(&["bus", "ops", "extra"]);
    assert!(res.is_err(), "unexpected positional arg should be refused");
}

#[test]
fn stale_busd_binary_surfaces_in_status_and_fails_restart() {
    assert!(!exe_is_deleted(None));
    assert!(!exe_is_deleted(Some(Path::new("/usr/local/bin/agent-busd"))));
    assert!(exe_is_deleted(Some(Path::new(
        "/usr/local/bin/agent-busd (deleted)"
    ))));

    let Some(b) = TestBus::start() else {
        eprintln!("skipping: no agent-busd");
        return;
    };
    let env = TestEnv::new();
    env.ctx.set_termd(Arc::new(NoTerm));
    env.ctx.set_caller_chain(|| Ok(Vec::new()));
    let me = env.ctx.cfg().host.clone();
    let (dir, host) = (b.dir.path().to_path_buf(), b.host.clone());
    env.ctx
        .set_bus_connect(move || agent_bus::connect_local(&dir, &host));
    let _sub = b
        .conn
        .serve(&agent_bus::subject_local(&me, "bus"), move |m| {
            let info = BusInfo {
                host: me.clone(),
                client_url: "tcp/127.0.0.1:12345".into(),
                remote_ops: vec![agent_bus::OP_TASKS.into()],
                ..Default::default()
            };
            let _ = m.respond(serde_json::to_vec(&info).unwrap());
        })
        .unwrap();
    b.conn.flush().unwrap();

    struct ClearOverride;
    impl Drop for ClearOverride {
        fn drop(&mut self) {
            TEST_STALE_BUSD.with(|c| *c.borrow_mut() = None);
            crate::cli::bus_identity::set_test_restart_bus(None);
        }
    }
    let _guard = ClearOverride;
    TEST_STALE_BUSD.with(|c| {
        *c.borrow_mut() = Some(Some((
            4242,
            "/home/user/.local/bin/agent-busd (deleted)".to_string(),
        )));
    });

    bus_status(&env.ctx, false).unwrap();
    let text_out = env.take_out();
    assert!(
        text_out.contains("warning: agent-busd (pid 4242) is running a deleted binary"),
        "expected deleted binary warning in human bus status:\n{text_out}"
    );

    bus_status(&env.ctx, true).unwrap();
    let json_out: serde_json::Value = serde_json::from_str(&env.take_out()).unwrap();
    assert_eq!(json_out["busd_stale_binary"], serde_json::json!(true));
    assert_eq!(json_out["busd_stale_pid"], serde_json::json!(4242));

    crate::cli::bus_identity::set_test_restart_bus(Some(Box::new(|_| Ok(()))));
    let rargs = crate::cli::bus_identity::BusRestartArgs {
        listen: String::new(),
        remote_ops: Vec::new(),
        task_store: String::new(),
        non_agent_namespaces: String::new(),
        args: Vec::new(),
        ..Default::default()
    };
    let restart_res = crate::cli::bus_identity::bus_restart(&env.ctx, &rargs, &|_| false);
    let err = format!(
        "{:#}",
        restart_res.expect_err("bus restart must fail when agent-busd stays on a deleted binary")
    );
    assert!(
        err.contains("4242") && err.contains("deleted binary"),
        "expected stale binary error on bus restart, got: {err}"
    );
}

#[test]
fn serve_bus_data_plane_status_hub_leaf_and_disabled() {
    let Some(busd) = busd_binary() else {
        eprintln!(
            "skipping: no agent-busd binary (run `cargo build -p agent-busd` or `make test`)"
        );
        return;
    };

    struct ReadyNotifyWriter(Option<std::sync::mpsc::SyncSender<()>>);
    impl std::io::Write for ReadyNotifyWriter {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            if !buf.is_empty()
                && let Some(tx) = self.0.take()
            {
                let _ = tx.try_send(());
            }
            Ok(buf.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    let cases = [
        ("hub-dp", "127.0.0.1:0", "127.0.0.1:0", false, true, true),
        ("leaf-dp", "", "", false, true, false),
        ("dp-disabled", "", "", true, false, false),
    ];

    for (label, listen, dp_listen, dp_disabled, want_enabled, want_listening) in cases {
        let env = TestEnv::new();
        env.ctx.set_termd(Arc::new(NoTerm));
        env.ctx.set_caller_chain(|| Ok(Vec::new()));
        let cfg = env.ctx.cfg().clone();
        agent_bus::init_identity(cfg.bus_dir(), "local").unwrap();

        let (ready_tx, ready_rx) = std::sync::mpsc::sync_channel::<()>(1);
        let mut serve_ctx = Ctx::new(
            Box::new(ReadyNotifyWriter(Some(ready_tx))),
            Box::new(std::io::sink()),
        );
        serve_ctx.base_cfg = Some(cfg.clone());
        serve_ctx.set_cfg(cfg);
        serve_ctx.set_termd(Arc::new(NoTerm));
        serve_ctx.set_caller_chain(|| Ok(Vec::new()));

        let args = BusRunArgs {
            listen: listen.into(),
            remote_ops: agent_bus::DEFAULT_REMOTE_OPS
                .iter()
                .map(|s| (*s).to_string())
                .collect(),
            dp_listen: dp_listen.into(),
            dp_disabled,
            ..Default::default()
        };
        let stop = BusStop::new().unwrap();
        let busd_cl = busd.clone();
        std::thread::scope(|s| {
            let stop_ref = &stop;
            let args_ref = &args;
            let run = s.spawn(move || serve_bus(&serve_ctx, args_ref, Some(busd_cl), stop_ref));
            let _stop_on_panic = StopOnDrop(&stop);

            let ready_timeout = Duration::from_secs(10);
            ready_rx
                .recv_timeout(ready_timeout)
                .unwrap_or_else(|e| panic!("{label}: serve_bus ready timeout: {e}"));

            let nc = env.ctx.bus_connect().expect("connecting to local bus");
            let alive_key = agent_bus::subject_alive("local");
            let mut alive = nc
                .follow_alive(&alive_key)
                .expect("following rmux/local/alive");
            let deadline = Instant::now() + ready_timeout;
            loop {
                let left = deadline.saturating_duration_since(Instant::now());
                assert!(!left.is_zero(), "{label}: timed out waiting for {alive_key}");
                let msg = alive
                    .next_msg(left)
                    .unwrap_or_else(|e| panic!("{label}: alive wait failed: {e:#}"));
                if !msg.is_delete() && msg.subject == alive_key {
                    break;
                }
            }
            drop(alive);
            nc.close();

            env.take_out();
            bus_status(&env.ctx, false).unwrap();
            let text = env.take_out();
            bus_status(&env.ctx, true).unwrap();
            let json: serde_json::Value = serde_json::from_str(&env.take_out()).unwrap();

            assert_eq!(
                json["data_plane"]["enabled"],
                serde_json::json!(want_enabled),
                "{label}: {json}"
            );
            assert_eq!(
                json["data_plane"]["listening"],
                serde_json::json!(want_listening),
                "{label}: {json}"
            );
            assert_eq!(
                json["data_plane"]["fallback_count"],
                serde_json::json!(0),
                "{label}: {json}"
            );
            let expected_data =
                agent_bus::dp::data_socket_path(std::path::Path::new(&env.ctx.cfg().bus_dir()));
            let control_path = super::super::bus_control::control_socket_path(std::path::Path::new(
                &env.ctx.cfg().bus_dir(),
            ));
            {
                use std::io::{BufRead, BufReader, Write};
                let mut cs = std::os::unix::net::UnixStream::connect(&control_path).unwrap();
                cs.write_all(br#"{"id":1,"op":"hello","client":"dp-test"}"#)
                    .unwrap();
                cs.write_all(b"\n").unwrap();
                let mut line = String::new();
                BufReader::new(&cs).read_line(&mut line).unwrap();
                let resp: agent_wire::ControlResponse = serde_json::from_str(line.trim()).unwrap();
                assert!(resp.ok, "{label}: {line}");
                let hello: agent_wire::ControlHelloData =
                    serde_json::from_str(resp.data.unwrap().get()).unwrap();
                if want_enabled {
                    assert_eq!(
                        hello.data_socket,
                        Some(expected_data.clone()),
                        "{label}: hello must advertise data_socket"
                    );
                    assert!(
                        expected_data.exists(),
                        "{label}: data.sock must exist when DP enabled"
                    );
                } else {
                    assert_eq!(
                        hello.data_socket, None,
                        "{label}: hello must omit data_socket when DP disabled"
                    );
                    assert!(
                        !expected_data.exists(),
                        "{label}: data.sock must not exist when DP disabled"
                    );
                }
            }

            if !want_enabled {
                assert!(
                    text.contains("  data plane: disabled\n"),
                    "{label}: {text}"
                );
            } else if want_listening {
                let addr = json["data_plane"]["listen_addr"]
                    .as_str()
                    .expect("listen_addr");
                assert!(addr.starts_with("127.0.0.1:"), "{label}: addr={addr}");
                assert!(
                    text.contains(&format!("  data plane: enabled (listening on {addr};")),
                    "{label}: {text}"
                );
            } else {
                assert!(
                    text.contains("  data plane: enabled (outbound-only;"),
                    "{label}: {text}"
                );
            }

            stop.stop();
            run.join().unwrap().expect("serve_bus");
        });
    }
}

#[test]
fn format_data_plane_status_includes_channels_and_listeners_when_active() {
    let idle = BusDataPlaneStatus {
        enabled: true,
        listening: true,
        listen_addr: "[::]:7423".into(),
        active_conns: 1,
        active_streams: 2,
        active_streams_in: 1,
        active_streams_out: 1,
        ..Default::default()
    };
    let idle_s = format_data_plane_status(&idle);
    assert!(
        !idle_s.contains("channels:"),
        "idle channels/listeners should stay compact: {idle_s}"
    );

    let active = BusDataPlaneStatus {
        active_channels: 3,
        active_channels_in: 2,
        active_channels_out: 1,
        active_listeners: 4,
        ..idle
    };
    let active_s = format_data_plane_status(&active);
    assert!(
        active_s.contains("channels: 3 (2 in, 1 out); listeners: 4"),
        "expected channel & listener counts in status: {active_s}"
    );
}

#[test]
fn serve_bus_symbolic_default_resolves_ops_and_preserves_mode_in_status_and_restart() {
    let Some(busd) = busd_binary() else {
        eprintln!("skipping: no agent-busd binary (run `cargo build -p agent-busd` or `make test`)");
        return;
    };
    let env = TestEnv::new();
    env.ctx.set_termd(Arc::new(NoTerm));
    env.ctx.set_caller_chain(|| Ok(Vec::new()));
    let cfg = env.ctx.cfg().clone();
    agent_bus::init_identity(cfg.bus_dir(), "local").unwrap();

    struct ReadyWriter(Option<std::sync::mpsc::SyncSender<()>>);
    impl std::io::Write for ReadyWriter {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            if let Some(tx) = self.0.take() {
                let _ = tx.send(());
            }
            Ok(buf.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    let (ready_tx, ready_rx) = std::sync::mpsc::sync_channel::<()>(1);
    let mut serve_ctx = Ctx::new(
        Box::new(ReadyWriter(Some(ready_tx))),
        Box::new(std::io::sink()),
    );
    serve_ctx.base_cfg = Some(cfg.clone());
    serve_ctx.set_cfg(cfg);
    serve_ctx.set_termd(Arc::new(NoTerm));
    serve_ctx.set_caller_chain(|| Ok(Vec::new()));

    let stop = BusStop::new().unwrap();
    let args = BusRunArgs {
        remote_ops: vec![agent_bus::REMOTE_OPS_DEFAULT.to_string()],
        dp_disabled: true,
        ..Default::default()
    };

    std::thread::scope(|s| {
        let stop_ref = &stop;
        let args_ref = &args;
        let run = s.spawn(move || serve_bus(&serve_ctx, args_ref, Some(busd), stop_ref));
        let _stop_on_panic = StopOnDrop(&stop);

        ready_rx
            .recv_timeout(Duration::from_secs(10))
            .expect("serve_bus ready");

        let info = query_bus(&env.ctx, Duration::from_secs(2)).expect("query local bus");
        assert_eq!(info.remote_ops_mode, "default");
        assert_eq!(info.remote_ops, agent_bus::DEFAULT_REMOTE_OPS);

        let live = super::super::bus_identity::running_bus_settings(&env.ctx)
            .unwrap()
            .expect("running bus settings");
        assert_eq!(live.remote_ops, ["default"]);

        env.take_out();
        bus_status(&env.ctx, false).unwrap();
        let text = env.take_out();
        assert!(
            text.contains("  remote ops allowed: default (status, capture,"),
            "text status should show symbolic mode + resolved ops:\n{text}"
        );
        assert!(
            !text.contains("not served to peers"),
            "symbolic default must not report missing ops:\n{text}"
        );

        bus_status(&env.ctx, true).unwrap();
        let json: serde_json::Value = serde_json::from_str(&env.take_out()).unwrap();
        assert_eq!(json["remote_ops_mode"], serde_json::json!("default"));
        assert_eq!(
            json["remote_ops"].as_array().unwrap().len(),
            agent_bus::DEFAULT_REMOTE_OPS.len()
        );

        stop.stop();
        run.join().unwrap().unwrap();
    });
}
