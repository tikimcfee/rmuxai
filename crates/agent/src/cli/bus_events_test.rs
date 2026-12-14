//! What this host publishes for `agent events --all-kinds`: an agent's terminal closing
//! (bus run's gone watcher), store changes after a command, and the hook's session events.

use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use agent_backend::EndReason;
use agent_bus::{StatusEvent, Subscription, decode_status_event};
use agent_service::{AGENT_STATUS_ENDED, EVENT_TERMINAL_CLOSED, StatusReport};
use agent_store::{Agent, Time};

use super::bus_gone::{GoneWatcher, GoneWatchers};
use super::testenv::{TestBus, TestEnv};

/// The changed events (`what`) published on host's key within `within`.
fn changed(sub: &mut Subscription, within: Duration) -> Vec<String> {
    let end = Instant::now() + within;
    let mut got = Vec::new();
    while Instant::now() < end {
        if let Ok(m) = sub.next_msg(Duration::from_millis(50)) {
            let ev = agent_bus::decode_changed_event(&m).unwrap();
            assert_eq!(ev.host, "local");
            got.push(ev.what);
        }
    }
    got
}

/// Runs words as the CLI would, recording the run's command log row (which env.run
/// leaves out), as execute_ctx does.
fn run_recorded(env: &mut TestEnv, words: &[&str]) {
    let start = std::time::SystemTime::now();
    let (_, res) = env.run(words);
    res.unwrap_or_else(|e| panic!("agent {}: {e:#}", words.join(" ")));
    let args: Vec<String> = words.iter().map(|s| s.to_string()).collect();
    super::history::record_command(&env.ctx, &args, start, None);
}

/// A command that writes friction or the roster publishes that, and history; a read
/// publishes nothing (and doesn't dial the bus).
#[test]
fn test_store_changes_are_published() {
    // First: starting it isolates the environment, which reads_env's lock would refuse.
    let bus = crate::require_bus!(TestBus::start());
    let mut env = TestEnv::reads_env();
    // roster note checks its session against this host's Claude transcripts.
    let projects = env.dir.path().join("projects");
    std::fs::create_dir_all(projects.join("-work")).unwrap();
    std::fs::write(
        projects.join("-work").join("3f3a9c00-1111.jsonl"),
        "{\"type\":\"user\",\"sessionId\":\"3f3a9c00-1111\",\"cwd\":\"/work\",\"message\":{\"role\":\"user\",\"content\":\"hi\"}}\n",
    )
    .unwrap();
    let mut cfg = env.cfg.clone();
    cfg.claude_projects_dir = Some(projects.to_string_lossy().into_owned());
    cfg.agy_brain_dir = Some(String::new());
    cfg.kimi_sessions_dir = Some(String::new());
    env.cfg = cfg.clone();
    env.ctx.base_cfg = Some(cfg.clone());
    env.ctx.set_cfg(cfg);

    std::fs::create_dir_all(env.ctx.cfg().bus_dir()).unwrap();
    super::bus_identity::save_bus_settings(
        &env.ctx,
        &super::bus_identity::BusSettings {
            listen: "127.0.0.1:0".into(),
            remote_ops: agent_bus::DEFAULT_REMOTE_OPS
                .iter()
                .map(|s| (*s).to_string())
                .collect(),
            task_store: Some(true),
            non_agent_namespaces: None,
        },
    )
    .unwrap();

    let dials = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let (dir, host, n) = (
        bus.dir.path().to_path_buf(),
        bus.host.clone(),
        Arc::clone(&dials),
    );
    env.ctx.set_bus_connect(move || {
        n.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        agent_bus::connect_local(&dir, &host)
    });
    let mut sub = bus
        .conn
        .subscribe(&agent_bus::subject_changed("local"))
        .unwrap();
    bus.conn.flush().unwrap();

    run_recorded(&mut env, &["version"]);
    run_recorded(&mut env, &["config"]);
    run_recorded(&mut env, &["roster", "list"]);
    assert_eq!(
        changed(&mut sub, Duration::from_millis(300)),
        Vec::<String>::new()
    );
    assert_eq!(
        dials.load(std::sync::atomic::Ordering::SeqCst),
        0,
        "a local read dialed the bus"
    );

    run_recorded(&mut env, &["friction", "list"]);
    assert_eq!(
        changed(&mut sub, Duration::from_millis(300)),
        Vec::<String>::new()
    );

    run_recorded(
        &mut env,
        &["friction", "add", "events lack a kind", "--kind", "missing"],
    );
    let got = changed(&mut sub, Duration::from_secs(2));
    assert_eq!(got, ["tasks", "history"], "friction add");

    run_recorded(&mut env, &["roster", "set", "sh/m", "--tasks", "edit"]);
    run_recorded(
        &mut env,
        &[
            "roster",
            "note",
            "sh/m",
            "--task",
            "edit",
            "--verdict",
            "good",
            "--session",
            "claude:3f3a",
            "--by",
            "lead",
            "renamed it cleanly",
        ],
    );
    let got = changed(&mut sub, Duration::from_secs(2));
    assert_eq!(
        got,
        ["roster", "history", "roster", "history"],
        "roster set, note"
    );
}

/// Spawn and cleanup publish the agent's lifecycle once the store has it: spawned, then
/// removed.
#[test]
fn test_spawn_and_cleanup_publish_lifecycle() {
    crate::require_termd!();
    let bus = crate::require_bus!(TestBus::start());
    // setup_spawn_cli's, without its worker: reporting that one would settle this run's
    // publisher on no bus before the test bus is in.
    let mut env = TestEnv::with_termd_private();
    let (dir, host) = (bus.dir.path().to_path_buf(), bus.host.clone());
    env.ctx
        .set_bus_connect(move || agent_bus::connect_local(&dir, &host));
    env.set_env("AGENT_NAME", "");
    let catty = super::testenv::temp_dir("agent-cli-catty-");
    let path = catty.path().join("catty.json");
    std::fs::write(
        &path,
        r#"{"name": "catty", "launch_command": "cat", "init_message_format": "read %s"}"#,
    )
    .unwrap();
    env.ctx
        .backends()
        .load_from_file(&path.to_string_lossy())
        .unwrap();
    env.change_cfg(|c| c.backend = "catty".into());
    let mut sub = bus
        .conn
        .subscribe(&agent_bus::subject_lifecycle("local", "*"))
        .unwrap();
    bus.conn.flush().unwrap();

    let (_, res) = env.run(&["spawn", "life"]);
    res.unwrap_or_else(|e| panic!("spawn: {e:#}"));
    let (_, res) = env.run(&["cleanup", "life"]);
    res.unwrap_or_else(|e| panic!("cleanup: {e:#}"));
    env.ctx.close_bus_publisher();
    let mut got = Vec::new();
    for _ in 0..2 {
        let m = sub
            .next_msg(Duration::from_secs(5))
            .expect("no lifecycle event");
        assert_eq!(m.subject, "rmux/local/agent/life/lifecycle");
        let ev = agent_bus::decode_agent_change(&m).unwrap();
        assert_eq!((ev.host.as_str(), ev.agent.as_str()), ("local", "life"));
        if ev.change == agent_bus::AGENT_CHANGE_SPAWNED {
            let raw: serde_json::Value = serde_json::from_slice(&m.data).unwrap();
            assert!(
                raw.get("reason").is_none(),
                "spawned must omit reason: {raw}"
            );
        }
        got.push((ev.change, ev.reason));
    }
    assert_eq!(
        got,
        [
            ("spawned".to_string(), String::new()),
            (
                "removed".to_string(),
                agent_bus::AGENT_CHANGE_REASON_CLEANUP.to_string(),
            ),
        ]
    );
}

/// The global hook publishes a session event for SessionStart (a session no agent owns
/// names none), and never dials the bus for a PreToolUse.
#[test]
fn test_hook_publishes_session_events_and_skips_tool_calls() {
    crate::require_termd!();
    let env = TestEnv::with_termd();
    let bus = crate::require_bus!(TestBus::start());
    let dials = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let (dir, host, n) = (
        bus.dir.path().to_path_buf(),
        bus.host.clone(),
        Arc::clone(&dials),
    );
    env.ctx.set_bus_connect(move || {
        n.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        agent_bus::connect_local(&dir, &host)
    });
    let mut sub = bus
        .conn
        .subscribe(&agent_bus::subject_session("local"))
        .unwrap();
    bus.conn.flush().unwrap();
    let hs = agent_service::HookSession::default();

    let p = br#"{"hook_event_name":"PreToolUse","session_id":"s-1","tool_name":"Bash","tool_input":{"command":"ls"}}"#;
    let (_, res) = env.service().handle_claude_hook(&hs, p, Time::now());
    res.unwrap();
    assert_eq!(
        dials.load(std::sync::atomic::Ordering::SeqCst),
        0,
        "PreToolUse dialed the bus"
    );
    assert!(
        env.service().session_reports().unwrap().contains_key("s-1"),
        "PreToolUse's report is still recorded"
    );

    let p = br#"{"hook_event_name":"SessionStart","session_id":"s-1","source":"startup"}"#;
    let (_, res) = env.service().handle_claude_hook(&hs, p, Time::now());
    res.unwrap();
    env.ctx.close_bus_publisher();
    let m = sub
        .next_msg(Duration::from_secs(5))
        .expect("no session event");
    let ev = agent_bus::decode_session_event(&m).unwrap();
    assert_eq!(
        (
            ev.host.as_str(),
            ev.harness.as_str(),
            ev.session_id.as_str(),
            ev.event.as_str(),
            ev.agent.as_str()
        ),
        ("local", "claude", "s-1", "SessionStart", ""),
        "{ev:?}"
    );
    assert!(!ev.status.is_empty(), "{ev:?}");
    let v: serde_json::Value = serde_json::from_slice(&m.data).unwrap();
    assert!(v.get("agent").is_none(), "{v}");
}

/// A session no agent owns is a person's own: its events go out only when this host's bus
/// serves manage to linked hosts (its saved --remote-ops; with none saved, the default,
/// which does). An agent's session's always go.
#[test]
fn test_unowned_session_events_follow_the_manage_op() {
    crate::require_termd!();
    let env = TestEnv::with_termd();
    let bus = crate::require_bus!(TestBus::start());
    let dials = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let (dir, host, n) = (
        bus.dir.path().to_path_buf(),
        bus.host.clone(),
        Arc::clone(&dials),
    );
    env.ctx.set_bus_connect(move || {
        n.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        agent_bus::connect_local(&dir, &host)
    });
    let mut sub = bus
        .conn
        .subscribe(&agent_bus::subject_session("local"))
        .unwrap();
    bus.conn.flush().unwrap();
    let bus_dir = std::path::PathBuf::from(env.ctx.cfg().bus_dir());
    std::fs::create_dir_all(&bus_dir).unwrap();
    let settings = bus_dir.join("settings.json");
    let start = |sid: &str, owner: &str| {
        let hs = agent_service::HookSession {
            owner: owner.into(),
            ..Default::default()
        };
        let p = format!(r#"{{"hook_event_name":"SessionStart","session_id":"{sid}"}}"#);
        let _ = env
            .service()
            .handle_claude_hook(&hs, p.as_bytes(), Time::now());
    };
    let next = |sub: &mut Subscription| {
        sub.next_msg(Duration::from_millis(700))
            .ok()
            .map(|m| agent_bus::decode_session_event(&m).unwrap().session_id)
    };

    std::fs::write(&settings, r#"{"remote_ops":["fleet","status","send"]}"#).unwrap();
    start("person-1", "");
    assert_eq!(
        dials.load(std::sync::atomic::Ordering::SeqCst),
        0,
        "a person's session dialed the bus"
    );
    env.store().create_agent(&live("owned")).unwrap();
    start("agent-1", "owned");
    assert_eq!(next(&mut sub).as_deref(), Some("agent-1"));
    assert_eq!(next(&mut sub), None, "a person's session went out");

    std::fs::write(&settings, r#"{"remote_ops":["fleet","manage"]}"#).unwrap();
    start("person-2", "");
    assert_eq!(next(&mut sub).as_deref(), Some("person-2"));
    std::fs::remove_file(&settings).unwrap();
    start("person-3", "");
    assert_eq!(
        next(&mut sub).as_deref(),
        Some("person-3"),
        "no settings: the default ops"
    );
}

/// events --all-kinds --json: with this host's bus run not up, a waiting line (and a hint
/// on stderr), and no connected; when it comes up, connected (start) then its alive line;
/// one line per kind, each with its kind; when it goes, its down line and waiting again.
/// The plain form: one readable line each.
#[test]
fn test_events_all_kinds_prints_each_kind() {
    crate::require_termd!();
    let _serial = super::signals::INTERRUPT_TESTS
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    let env = TestEnv::with_termd();
    // The bus is this env's own host's (local), as a host's bus run is.
    let bus = crate::require_bus!(TestBus::start_as("local"));
    let (dir, host) = (bus.dir.path().to_path_buf(), bus.host.clone());
    env.ctx
        .set_bus_connect(move || agent_bus::connect_local(&dir, &host));
    let at = agent_bus::time_now();
    let publish_all = || {
        let c = &bus.conn;
        agent_bus::publish_status(
            c,
            &StatusEvent {
                host: "local".into(),
                agent: "worker".into(),
                status: "idle".into(),
                at,
                ..Default::default()
            },
        )
        .unwrap();
        agent_bus::publish_agent_change(
            c,
            &agent_bus::AgentChangeEvent {
                host: "local".into(),
                agent: "worker".into(),
                change: "spawned".into(),
                reason: String::new(),
                at,
                ..Default::default()
            },
        )
        .unwrap();
        agent_bus::publish_session(
            c,
            &agent_bus::SessionEvent {
                host: "local".into(),
                harness: "claude".into(),
                session_id: "s-1".into(),
                event: "Stop".into(),
                status: "idle".into(),
                agent: "worker".into(),
                at,
            },
        )
        .unwrap();
        agent_bus::publish_changed(
            c,
            &agent_bus::ChangedEvent {
                host: "local".into(),
                what: "roster".into(),
                id: String::new(),
                at,
            },
        )
        .unwrap();
        let _ = c.flush();
    };
    for (json, want) in [
        (
            true,
            [
                r#"{"kind":"waiting","for":"bus","host":"local","at":"#,
                r#"{"kind":"connected","reason":"start","at":"#,
                r#"{"kind":"alive","host":"local","up":true,"at":"#,
                r#"{"kind":"status","host":"local","agent":"worker","status":"idle","#,
                r#"{"kind":"agent","host":"local","agent":"worker","change":"spawned","at":"#,
                r#"{"kind":"session","host":"local","harness":"claude","session_id":"s-1","event":"Stop","status":"idle","agent":"worker","at":"#,
                r#"{"kind":"changed","host":"local","what":"roster","at":"#,
            ],
        ),
        (
            false,
            [
                " waiting for this host's agent bus run (host local)",
                " connected start",
                " alive local up",
                " status worker@local idle",
                " agent worker@local spawned",
                " session claude:s-1@local Stop idle agent=worker",
                " changed local roster",
            ],
        ),
    ] {
        let holder = bus.connect();
        let (out, err) = (
            super::root::SharedBuf::default(),
            super::root::SharedBuf::default(),
        );
        let share = env.ctx.share().unwrap();
        let (o, e) = (out.clone(), err.clone());
        let words: Vec<String> = if json {
            vec!["events".into(), "--all-kinds".into(), "--json".into()]
        } else {
            vec!["events".into(), "--all-kinds".into()]
        };
        let h = std::thread::spawn(move || {
            let mut ctx = share.ctx(o.writer(), e.writer());
            let words: Vec<&str> = words.iter().map(String::as_str).collect();
            crate::cli::root::run_words(&mut ctx, &words)
        });
        let deadline = Instant::now() + Duration::from_secs(20);
        // No bus run here yet: it says it waits, and claims nothing more.
        while out.contents().lines().count() < 1 {
            assert!(
                Instant::now() < deadline,
                "no waiting line: {:?} {:?}",
                out.contents(),
                err.contents()
            );
            std::thread::sleep(Duration::from_millis(20));
        }
        std::thread::sleep(Duration::from_millis(500));
        assert_eq!(out.contents().lines().count(), 1, "{}", out.contents());
        // This host's bus run comes up.
        let token = holder
            .declare_alive(&agent_bus::subject_alive("local"))
            .unwrap();
        while out.contents().lines().count() < 3 {
            assert!(
                Instant::now() < deadline,
                "no connected and alive lines: {:?}",
                out.contents()
            );
            std::thread::sleep(Duration::from_millis(20));
        }
        while out.contents().lines().count() < 7 {
            assert!(Instant::now() < deadline, "only {:?}", out.contents());
            publish_all();
            std::thread::sleep(Duration::from_millis(100));
        }
        drop(token);
        let deadline = Instant::now() + Duration::from_secs(20);
        let down = if json {
            r#"{"kind":"alive","host":"local","up":false,"at":"#
        } else {
            " alive local down"
        };
        // Its down line, then waiting again.
        let waits = |s: &str| s.lines().filter(|l| l.contains(want[0])).count();
        while !(out.contents().contains(down) && waits(&out.contents()) == 2) {
            assert!(
                Instant::now() < deadline,
                "no down and waiting lines: {:?}",
                out.contents()
            );
            std::thread::sleep(Duration::from_millis(20));
        }
        super::signals::interrupt_until(|| h.is_finished());
        h.join().unwrap().expect("events' result");
        let hint = "This host's agent bus run isn't up: waiting for it (host local; agent bus start starts it).\n";
        assert_eq!(
            err.contents(),
            format!(
                "Watching every kind of event of every agent and host local. Ctrl-C stops.\n{hint}{hint}"
            )
        );
        let out = out.contents();
        let lines: Vec<&str> = out.lines().collect();
        for (i, w) in want.iter().enumerate() {
            let hit = if json {
                lines.iter().position(|l| l.starts_with(w))
            } else {
                lines.iter().position(|l| l.contains(w))
            };
            assert!(hit.is_some(), "no line like {w:?} in {out}");
            if i < 3 {
                assert_eq!(hit, Some(i), "{w:?} is line {i}: {out}");
            }
        }
        let n = lines.len();
        assert!(
            lines[n - 2].contains(down.trim_end_matches(r#","at":"#)),
            "{out}"
        );
        assert!(
            lines[n - 1].contains(want[0].trim_end_matches(r#","at":"#)),
            "{out}"
        );
    }
}

/// The gone tests need a termd of 1.8 or later, named by G3D_TERMD_BIN (the one on PATH
/// may be older). Without one they skip, and say so; with an older one they fail
/// (assert_follows). It asks whether the run was given G3D_TERMD_BIN, not whether the
/// variable is set now: the first test to isolate sets it for the whole process, to the
/// termd on PATH, so reading it here skipped the gone tests that started before that and
/// ran the later ones against the termd on PATH.
fn termd_18_given() -> bool {
    if !super::testenv::isolate().termd_bin_given {
        eprintln!(
            "skipping: no G3D_TERMD_BIN; the gone tests need a g3d-termd of protocol 1.8 or later"
        );
        return false;
    }
    super::testenv::termd_available()
}

/// Fails unless namespace ns's termd serves terminals_follow.
fn assert_follows(ns: &str) {
    match agent_termd::follow_terminals(ns).unwrap() {
        agent_termd::FollowStart::Following(..) => {}
        agent_termd::FollowStart::Unsupported { proto } => panic!(
            "G3D_TERMD_BIN names a g3d-termd of protocol {proto}: the gone tests need 1.8 (terminals_follow)"
        ),
        agent_termd::FollowStart::NotRunning => panic!("the namespace isn't running"),
    }
}

/// A watcher of the env's namespace whose log lines are kept.
fn watcher(env: &TestEnv, reply: Duration) -> (GoneWatcher, Arc<Mutex<Vec<String>>>) {
    let log = Arc::new(Mutex::new(Vec::<String>::new()));
    let lines = Arc::clone(&log);
    let w = GoneWatcher::with_reply_timeout(
        &env.ctx.cfg().termd_namespace,
        Arc::clone(env.service()),
        Arc::new(move |l: &str| lines.lock().unwrap().push(l.to_string())),
        reply,
    );
    (w, log)
}

/// Waits until cond holds (20s at most).
fn eventually(what: &str, cond: impl Fn() -> bool) {
    let end = Instant::now() + Duration::from_secs(20);
    while !cond() {
        assert!(Instant::now() < end, "never: {what}");
        std::thread::sleep(Duration::from_millis(20));
    }
}

/// Whether agent's stored status is ended (gone) by a closed terminal.
fn closed_gone(env: &TestEnv, agent: &str) -> bool {
    env.service().status_info(agent).is_ok_and(|i| {
        i.reported_status == AGENT_STATUS_ENDED
            && i.end_reason.as_str() == "gone"
            && i.event == EVENT_TERMINAL_CLOSED
    })
}

/// A follow waits for changes with no timeout: quiet past the reply timeout (here 300ms,
/// termd's is 30s), the raw follow and the watcher still follow, and say nothing, and the
/// next change still comes.
#[test]
fn test_a_quiet_follow_outlives_the_reply_timeout() {
    if !termd_18_given() {
        return;
    }
    let env = TestEnv::with_termd();
    env.create_live_agent(&live("idler"));
    let ns = env.ctx.cfg().termd_namespace.clone();
    assert_follows(&ns);
    let reply = Duration::from_millis(300);
    let agent_termd::FollowStart::Following(mut f, set) =
        agent_termd::follow_terminals_with(&ns, reply).unwrap()
    else {
        panic!("not following");
    };
    assert!(set.contains("rpc-cli-idler"), "{set:?}");
    let reader = std::thread::spawn(move || f.next_change().map_err(|e| format!("{e:#}")));
    let (w, log) = watcher(&env, reply);
    w.ensure();
    std::thread::sleep(Duration::from_millis(1500));
    assert!(!reader.is_finished(), "the raw follow ended while quiet");
    assert!(
        w.following(),
        "the watcher stopped following: {:?}",
        log.lock().unwrap()
    );
    assert_eq!(w.dials(), 1);
    assert!(log.lock().unwrap().is_empty(), "{:?}", log.lock().unwrap());
    env.termd_ops()
        .create_session("rpc-cli-late", &std::collections::HashMap::new())
        .unwrap();
    let got = reader.join().unwrap();
    assert_eq!(
        got,
        Ok(agent_termd::SetChange::Created("rpc-cli-late".into()))
    );
    w.stop();
}

/// The namespace killed outright (kill -9 of its holder and brain: no Leaving, no closed
/// events): the follow ends, the namespace is found not running, and every agent it had is
/// recorded gone.
#[test]
fn test_a_namespace_killed_outright_records_gone() {
    if !termd_18_given() {
        return;
    }
    let env = TestEnv::with_termd();
    env.create_live_agent(&live("victim"));
    env.create_live_agent(&live("bystander"));
    let ns = env.ctx.cfg().termd_namespace.clone();
    assert_follows(&ns);
    let (w, log) = watcher(&env, Duration::from_secs(5));
    w.ensure();
    assert!(w.following());
    let killed = std::process::Command::new("pkill")
        .args(["-9", "-f", "--", &format!("--ns {ns}( |$)")])
        .status()
        .unwrap();
    assert!(killed.success(), "pkill found no daemon for {ns}");
    let end = Instant::now() + Duration::from_secs(20);
    while !(closed_gone(&env, "victim") && closed_gone(&env, "bystander")) {
        if Instant::now() > end {
            let info = env.service().status_info("victim");
            panic!(
                "not gone: following {}, dials {}, victim {:?}, log {:?}",
                w.following(),
                w.dials(),
                info.map(|i| (i.status, i.reported_status, i.event)),
                log.lock().unwrap()
            );
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    assert!(!w.following(), "{:?}", log.lock().unwrap());
    w.stop();
}

/// Only termd's brain killed (the holder keeps the terminals and starts another): the follow
/// ends, is followed again at once, records nothing for terminals still there, and a close
/// after that is recorded.
#[test]
fn test_a_brain_restart_is_followed_again() {
    if !termd_18_given() {
        return;
    }
    let env = TestEnv::with_termd();
    env.create_live_agent(&live("survivor"));
    let ns = env.ctx.cfg().termd_namespace.clone();
    assert_follows(&ns);
    let (w, log) = watcher(&env, Duration::from_secs(10));
    w.ensure();
    let killed = std::process::Command::new("pkill")
        .args(["-9", "-f", "--", &format!("--brain .*--ns {ns}( |$)")])
        .status()
        .unwrap();
    assert!(killed.success(), "pkill found no brain for {ns}");
    eventually("a second follow", || w.dials() >= 2 && w.following());
    assert!(!closed_gone(&env, "survivor"), "{:?}", log.lock().unwrap());
    env.termd_ops().kill_session("rpc-cli-survivor").unwrap();
    eventually("the close after the restart", || {
        closed_gone(&env, "survivor")
    });
    w.stop();
}

/// A terminal id reused within one follow (killed, then created again under the same id
/// before its close is handled): the close finds a terminal of that id running and records
/// nothing; the follow goes on holding it, and closing it then records gone.
#[test]
fn test_a_reused_terminal_id_is_not_gone() {
    if !termd_18_given() {
        return;
    }
    let env = TestEnv::with_termd();
    env.create_live_agent(&live("reuse"));
    let ns = env.ctx.cfg().termd_namespace.clone();
    assert_follows(&ns);
    let (w, log) = watcher(&env, Duration::from_secs(5));
    w.ensure();
    {
        let _held = w.hold_closes();
        env.termd_ops().kill_session("rpc-cli-reuse").unwrap();
        env.termd_ops()
            .create_session("rpc-cli-reuse", &std::collections::HashMap::new())
            .unwrap();
    }
    std::thread::sleep(Duration::from_millis(500));
    assert!(!closed_gone(&env, "reuse"), "{:?}", log.lock().unwrap());
    env.termd_ops().kill_session("rpc-cli-reuse").unwrap();
    eventually("the reused terminal's close", || closed_gone(&env, "reuse"));
    w.stop();
}

/// The first follow reconciles: an agent whose terminal is gone and whose last report isn't
/// ended is recorded gone (a reboot); one with a terminal, and one whose report says it
/// ended, are left as they are.
#[test]
fn test_the_first_follow_reconciles() {
    if !termd_18_given() {
        return;
    }
    let env = TestEnv::with_termd();
    env.create_live_agent(&live("alive"));
    for name in ["rebooted", "quit"] {
        env.store().create_agent(&live(name)).unwrap();
    }
    env.service()
        .report(
            "quit",
            StatusReport {
                status: AGENT_STATUS_ENDED,
                end_reason: EndReason::from("quit"),
                event: "SessionEnd".into(),
                ..Default::default()
            },
        )
        .unwrap();
    let ns = env.ctx.cfg().termd_namespace.clone();
    assert_follows(&ns);
    let (w, log) = watcher(&env, Duration::from_secs(5));
    w.ensure();
    assert!(closed_gone(&env, "rebooted"), "{:?}", log.lock().unwrap());
    assert!(!closed_gone(&env, "alive"));
    let q = env.service().status_info("quit").unwrap();
    assert_eq!(q.end_reason.as_str(), "quit");
    w.stop();
}

/// A termd before 1.8: said once and not followed; a status event doesn't dial it again,
/// a spawn does (a newer termd may have started). Runs with the g3d-termd on PATH when it
/// is older than 1.8.
#[test]
fn test_an_old_termd_is_redialed_only_on_a_spawn() {
    let Some(old) = std::env::var_os("PATH").and_then(|p| {
        std::env::split_paths(&p)
            .map(|d| d.join("g3d-termd"))
            .find(|b| b.is_file())
    }) else {
        eprintln!("skipping: no g3d-termd on PATH");
        return;
    };
    let mut env = TestEnv::with_termd_private();
    env.set_env("G3D_TERMD_BIN", &old);
    env.create_live_agent(&live("old"));
    let ns = env.ctx.cfg().termd_namespace.clone();
    if let agent_termd::FollowStart::Following(..) = agent_termd::follow_terminals(&ns).unwrap() {
        eprintln!("skipping: the g3d-termd on PATH serves terminals_follow");
        return;
    }
    let (w, log) = watcher(&env, Duration::from_secs(5));
    w.ensure();
    w.ensure(); // a status event
    assert_eq!(w.dials(), 1, "a status event dialed an old termd again");
    w.ensure_spawned();
    assert_eq!(w.dials(), 2, "a spawn didn't dial it again");
    assert!(!w.following());
    let log = log.lock().unwrap();
    assert_eq!(log.len(), 1, "{log:?}");
    assert!(log[0].contains("before terminals_follow (1.8)"), "{log:?}");
}

/// Every command is classified for history's changed events: a read, a write, or one its
/// flags decide; a group that only prints help reads. A new command fails here until it
/// chooses. Every dream read-only command is a read.
#[test]
fn test_every_command_is_classified_read_or_write() {
    use super::history::{Class, DEPENDS, READS, WRITES, class_of};
    let paths = include_str!("../../testdata/help/paths.txt");
    let mut missing = Vec::new();
    for path in paths.lines().map(str::trim).filter(|p| !p.is_empty()) {
        if class_of(path).is_none() {
            missing.push(path);
        }
        let lists = [READS, WRITES, DEPENDS]
            .iter()
            .filter(|l| l.contains(&path))
            .count();
        assert!(lists <= 1, "{path} is in {lists} lists");
    }
    assert!(
        missing.is_empty(),
        "not classified read or write: {missing:?}"
    );
    for p in agent_service::DREAM_READ_COMMANDS {
        assert_eq!(class_of(p), Some(Class::Read), "{p}");
    }
}

fn live(name: &str) -> Agent {
    Agent {
        name: name.into(),
        session_name: format!("rpc-cli-{name}"),
        backend: "claude".into(),
        created_at: Time::now(),
        ..Default::default()
    }
}

/// The status events on sub within `within`.
fn statuses(sub: &mut Subscription, within: Duration) -> Vec<StatusEvent> {
    let end = Instant::now() + within;
    let mut got = Vec::new();
    while Instant::now() < end {
        if let Ok(m) = sub.next_msg(Duration::from_millis(50))
            && let Ok(ev) = decode_status_event(&m)
        {
            got.push(ev);
        }
    }
    got
}

/// Waits until sub has a status event for agent, returning it.
fn status_of(sub: &mut Subscription, agent: &str) -> StatusEvent {
    let end = Instant::now() + Duration::from_secs(20);
    while Instant::now() < end {
        if let Ok(m) = sub.next_msg(Duration::from_millis(100))
            && let Ok(ev) = decode_status_event(&m)
            && ev.agent == agent
        {
            return ev;
        }
    }
    panic!("no status event for {agent}");
}

fn assert_gone(env: &TestEnv, ev: &StatusEvent, agent: &str) {
    assert_eq!(
        (
            ev.agent.as_str(),
            ev.status.as_str(),
            ev.end_reason.as_str(),
            ev.event.as_str()
        ),
        (agent, "ended", "gone", EVENT_TERMINAL_CLOSED),
        "{ev:?}"
    );
    // The stored status agrees with the event.
    let info = env.service().status_info(agent).unwrap();
    assert_eq!(
        (
            info.status,
            info.end_reason.as_str(),
            info.reported_status.as_str()
        ),
        (AGENT_STATUS_ENDED, "gone", "ended"),
        "{agent}'s stored status"
    );
}

/// A scratch termd namespace (the env's own, in its own termd dir), agents recorded with
/// terminals there: killing one's terminal records and publishes it ended (gone,
/// TerminalClosed); one whose last report already said it ended (a SessionEnd) gets
/// nothing new; the namespace stopping records gone for each agent left.
#[test]
fn test_terminal_closed_records_and_publishes_gone() {
    if !termd_18_given() {
        return;
    }
    let env = TestEnv::with_termd();
    let bus = crate::require_bus!(TestBus::start());
    let (dir, host) = (bus.dir.path().to_path_buf(), bus.host.clone());
    env.ctx
        .set_bus_connect(move || agent_bus::connect_local(&dir, &host));
    for name in ["worker", "quitter", "one", "two"] {
        env.create_live_agent(&live(name));
    }
    let ns = env.ctx.cfg().termd_namespace.clone();
    assert_follows(&ns);
    let mut sub = bus
        .conn
        .subscribe(&agent_bus::subject_all_status("*"))
        .unwrap();
    bus.conn.flush().unwrap();

    let log = Arc::new(Mutex::new(Vec::<String>::new()));
    let lines = Arc::clone(&log);
    let watcher = GoneWatcher::new(
        &ns,
        Arc::clone(env.service()),
        Arc::new(move |l: &str| lines.lock().unwrap().push(l.to_string())),
    );
    watcher.ensure();
    assert!(
        watcher.following(),
        "not following: {:?}",
        log.lock().unwrap()
    );

    // The quitter's SessionEnd was recorded: its status is that, not gone.
    env.service()
        .report(
            "quitter",
            StatusReport {
                status: AGENT_STATUS_ENDED,
                end_reason: EndReason::from("quit"),
                event: "SessionEnd".into(),
                ..Default::default()
            },
        )
        .unwrap();
    assert_eq!(status_of(&mut sub, "quitter").end_reason, "quit");

    env.termd_ops().kill_session("rpc-cli-quitter").unwrap();
    env.termd_ops().kill_session("rpc-cli-worker").unwrap();
    let ev = status_of(&mut sub, "worker");
    assert_gone(&env, &ev, "worker");
    // Closed events come in order: the quitter's was handled before the worker's.
    let later = statuses(&mut sub, Duration::from_millis(500));
    assert!(
        !later
            .iter()
            .any(|e| e.agent == "quitter" || e.agent == "worker"),
        "{later:?}"
    );
    let q = env.service().status_info("quitter").unwrap();
    assert_eq!(q.end_reason.as_str(), "quit", "the quitter's report stands");

    // The namespace leaves: every agent still there is gone.
    let termd = agent_termd::Client::new(agent_termd::Options {
        namespace: ns.clone(),
        ..Default::default()
    })
    .unwrap();
    let was = termd.status().unwrap().daemon;
    termd.stop_daemon().unwrap();
    let mut seen = Vec::new();
    for _ in 0..2 {
        let end = Instant::now() + Duration::from_secs(20);
        let ev = loop {
            let m = sub.next_msg(Duration::from_millis(100));
            if let Ok(m) = m
                && let Ok(ev) = decode_status_event(&m)
            {
                break ev;
            }
            assert!(Instant::now() < end, "only {seen:?} went");
        };
        assert_gone(&env, &ev, &ev.agent.clone());
        seen.push(ev.agent);
    }
    seen.sort();
    assert_eq!(seen, ["one", "two"]);
    // Nothing follows a namespace that left; nothing polls it.
    let end = Instant::now() + Duration::from_secs(5);
    while watcher.following() {
        assert!(
            Instant::now() < end,
            "still following a namespace that left"
        );
        std::thread::sleep(Duration::from_millis(20));
    }
    // Once no holder answers its socket. Until then a follow is still answered (PROTOCOL.md:
    // a terminals_follow sent as the namespace leaves gets an empty set, then the namespace
    // event), and the watcher would follow it until that event. A namespace still answering
    // as the same instance, not exiting, after 20s didn't leave: its log says why (a termd
    // whose holder reaps the leaving brain before it reads the brain's exit_namespace takes
    // the stop for a crash and starts another brain).
    let end = Instant::now() + Duration::from_secs(20);
    loop {
        let answer = match agent_termd::follow_terminals(&ns) {
            Ok(agent_termd::FollowStart::NotRunning) => break,
            Ok(agent_termd::FollowStart::Following(_, set)) => format!("following {set:?}"),
            Ok(agent_termd::FollowStart::Unsupported { proto }) => format!("unsupported {proto}"),
            Err(e) => format!("error: {e:#}"),
        };
        if Instant::now() >= end {
            let now = termd
                .status()
                .map(|s| (s.daemon.instance, s.daemon.exiting, s.terminals.len()));
            let termd_log = std::fs::read_to_string(&was.log).unwrap_or_default();
            let mut tail: Vec<&str> = termd_log.lines().rev().take(20).collect();
            tail.reverse();
            panic!(
                "the namespace never stopped answering ({answer}): instance {} before the stop, now (instance, exiting, terminals) {now:?}; watcher log {:?}; the end of termd's log {}:\n{}",
                was.instance,
                log.lock().unwrap(),
                was.log,
                tail.join("\n")
            );
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    watcher.ensure();
    assert!(
        !watcher.following(),
        "followed a namespace that isn't running"
    );
    watcher.stop();
}

/// `agent bus announce usage` publishes this host's changed event of kind usage (what
/// `agent events --all-kinds` reads back as a `changed` line) and leaves no command log
/// row; another kind is refused.
#[test]
fn test_bus_announce_usage() {
    let bus = crate::require_bus!(TestBus::start());
    let mut env = TestEnv::new();
    let (dir, host) = (bus.dir.path().to_path_buf(), bus.host.clone());
    env.ctx
        .set_bus_connect(move || agent_bus::connect_local(&dir, &host));
    // What `agent events --all-kinds` subscribes to for this host.
    let mut sub = agent_bus::subscribe_all_kinds(&bus.conn, "local", "*").unwrap();
    bus.conn.flush().unwrap();

    let start = std::time::SystemTime::now();
    let words = ["bus", "announce", "usage"];
    let (out, res) = env.run(&words);
    res.unwrap_or_else(|e| panic!("bus announce usage: {e:#}"));
    assert_eq!(out, "Announced on host local's bus: usage changed\n");
    assert_eq!(env.take_err(), "");
    let args: Vec<String> = words.iter().map(|s| s.to_string()).collect();
    super::history::record_command(&env.ctx, &args, start, None);
    env.ctx.close_bus_publisher();

    let ev = loop {
        match sub.next(Duration::from_secs(5)).unwrap() {
            Some(Ok(agent_bus::BusEvent::Changed(ev))) => break ev,
            Some(Ok(_)) => continue, // the stream's own connected/alive lines
            Some(Err(e)) => panic!("decoding: {e:#}"),
            None => panic!("no changed event published"),
        }
    };
    assert_eq!(
        (ev.host.as_str(), ev.what.as_str(), ev.id.as_str()),
        ("local", agent_bus::CHANGED_USAGE, "")
    );
    let rows = env
        .ctx
        .store()
        .unwrap()
        .list_commands(&agent_store::CommandFilter {
            limit: 10,
            ..Default::default()
        })
        .unwrap();
    assert!(rows.is_empty(), "bus announce was recorded: {rows:?}");

    // Only usage: another kind is refused.
    let (_, res) = env.run(&["bus", "announce", "tasks"]);
    let err = format!("{:#}", res.unwrap_err());
    assert!(err.contains("doesn't announce \"tasks\""), "{err}");
    assert!(err.contains("the kinds it takes are usage"), "{err}");
}

/// With no bus running, `agent bus announce usage` publishes nothing, says so in a hint
/// (which -q drops), and succeeds: the publisher runs it after every write.
#[test]
fn test_bus_announce_without_a_bus_hints_and_succeeds() {
    let mut env = TestEnv::new();
    env.no_bus();
    let (out, res) = env.run(&["bus", "announce", "usage"]);
    res.unwrap_or_else(|e| panic!("bus announce usage with no bus: {e:#}"));
    assert_eq!(out, "");
    assert_eq!(
        env.take_err(),
        "hint: no bus runs on host local, so nothing was announced (agent bus start starts one)\n"
    );
    let (out, res) = env.run(&["-q", "bus", "announce", "usage"]);
    res.unwrap();
    assert_eq!((out.as_str(), env.take_err().as_str()), ("", ""));
}

/// `agent bus probe` talks to this host's `agent-busd` on `rmux/<host>/local/probe`,
/// supports `--reason` and `--json`, refuses unknown reasons, and reports cleanly when
/// no bus is running.
#[test]
fn test_bus_probe_cli_and_no_bus() {
    let mut env = TestEnv::new();
    env.no_bus();

    // Unknown reason fails before dialing the bus.
    let (_, res) = env.run(&["bus", "probe", "--reason", "bogus"]);
    let err = format!("{:#}", res.unwrap_err());
    assert!(err.contains("invalid --reason \"bogus\""), "{err}");

    // No bus running returns a clear error.
    let (_, res) = env.run(&["bus", "probe"]);
    let err = format!("{:#}", res.unwrap_err());
    assert!(err.contains("no bus runs on host local"), "{err}");

    // Against a live scratch agent-busd, both plain and --json outputs succeed.
    let bus = crate::require_bus!(TestBus::start());
    let (dir, host) = (bus.dir.path().to_path_buf(), bus.host.clone());
    env.ctx
        .set_bus_connect(move || agent_bus::connect_local(&dir, &host));

    let (out, res) = env.run(&["bus", "probe", "--reason", "wake"]);
    res.unwrap_or_else(|e| panic!("bus probe: {e:#}"));
    assert!(
        out.contains("Probed bus on host local (wake): linked=0, closed=0, transmitted=false, redial_woken=false"),
        "unexpected plain output: {out:?}"
    );

    let (json_out, res) = env.run(&["bus", "probe", "--reason", "network", "--json"]);
    res.unwrap_or_else(|e| panic!("bus probe --json: {e:#}"));
    let reply: agent_bus::ProbeResponse = serde_json::from_str(json_out.trim())
        .unwrap_or_else(|e| panic!("invalid probe json {json_out:?}: {e}"));
    assert_eq!(reply.linked, 0);
    assert_eq!(reply.closed, 0);
    assert!(!reply.transmitted);
    assert!(!reply.redial_woken);
}

/// N1 regression: `GoneWatchers` starts following a non-default `--termd-ns` on
/// spawn, keeps watching while another agent remains there, removes and stops
/// the watcher when the last agent in that namespace is cleaned up, and never
/// starts a watcher on `AGENT_CHANGE_REMOVED`. Zero sleeps: synchronized on the
/// lifecycle callback channel.
#[test]
fn test_gone_watchers_prunes_alt_ns_on_cleanup_and_never_starts_on_removed() {
    crate::require_termd!();
    let bus = crate::require_bus!(TestBus::start());
    let mut env = TestEnv::with_termd();
    let (dir, host) = (bus.dir.path().to_path_buf(), bus.host.clone());
    env.ctx
        .set_bus_connect(move || agent_bus::connect_local(&dir, &host));
    let svc = Arc::clone(env.service());

    let default_ns = env.ctx.cfg().termd_namespace.clone();
    let alt_ns = format!("{default_ns}-prune");
    let alt_client = agent_termd::testing::new_test_client(&alt_ns);
    // Start the alt_ns daemon by creating and killing a probe session.
    alt_client
        .create_session("probe-init", &std::collections::HashMap::new())
        .unwrap();
    alt_client.kill_session("probe-init").unwrap();
    match agent_termd::follow_terminals(&alt_ns).unwrap() {
        agent_termd::FollowStart::Following(..) => {}
        agent_termd::FollowStart::Unsupported { proto } => {
            eprintln!("skipping: scratch g3d-termd speaks protocol {proto} (< 1.8)");
            return;
        }
        agent_termd::FollowStart::NotRunning => panic!("scratch alt_ns daemon isn't running"),
    }

    let log = Arc::new(Mutex::new(Vec::<String>::new()));
    let lines = Arc::clone(&log);
    let watchers = GoneWatchers::new(
        &default_ns,
        Arc::clone(&svc),
        Arc::new(move |l: &str| lines.lock().unwrap().push(l.to_string())),
    );
    watchers.ensure_all();
    assert!(watchers.has_watcher(&default_ns));
    assert!(!watchers.has_watcher(&alt_ns));

    // Never start a watcher on a removed agent's namespace.
    watchers.handle_agent_change(&agent_bus::AgentChangeEvent {
        host: env.ctx.cfg().host.clone(),
        agent: "ghost".into(),
        change: agent_bus::AGENT_CHANGE_REMOVED.into(),
        reason: agent_bus::AGENT_CHANGE_REASON_CLEANUP.into(),
        namespace: alt_ns.clone(),
        session: "rpc-cli-ghost".into(),
        at: Default::default(),
    });
    assert!(
        !watchers.has_watcher(&alt_ns),
        "AGENT_CHANGE_REMOVED must never start a watcher for {alt_ns}"
    );

    // Wire `GoneWatchers::handle_agent_change` to the real scratch bus
    // lifecycle subject and signal after each callback completes (zero sleeps).
    let (ev_tx, ev_rx) = std::sync::mpsc::channel::<(String, String, String)>();
    let w_cb = watchers.clone();
    let _sub = bus
        .conn
        .subscribe_callback(
            &agent_bus::subject_lifecycle(&env.ctx.cfg().host, "*"),
            move |m| {
                if let Ok(ev) = agent_bus::decode_agent_change(&m) {
                    w_cb.handle_agent_change(&ev);
                    let _ = ev_tx.send((ev.agent, ev.change, ev.namespace));
                }
            },
        )
        .unwrap();
    bus.conn.flush().unwrap();

    let wait_change = |want_agent: &str, want_change: &str| {
        let deadline = Instant::now() + Duration::from_secs(20);
        loop {
            let rem = deadline
                .checked_duration_since(Instant::now())
                .unwrap_or_else(|| panic!("timed out waiting for {want_change} of {want_agent}"));
            let (ag, ch, ns) = ev_rx
                .recv_timeout(rem)
                .unwrap_or_else(|_| panic!("timed out waiting for {want_change} of {want_agent}"));
            if ag == want_agent && ch == want_change {
                return ns;
            }
        }
    };

    // Build a second `AgentService` configured for `alt_ns` (as a separate
    // `agent --termd-ns <alt_ns> spawn` invocation does), sharing the same
    // store and scratch bus publisher.
    let mut alt_cfg = env.ctx.cfg().clone();
    alt_cfg.termd_namespace = alt_ns.clone();
    let alt_ops: Arc<dyn agent_termd::Ops> = Arc::new(
        agent_termd::Client::new(agent_termd::Options {
            namespace: alt_ns.clone(),
            ..Default::default()
        })
        .unwrap(),
    );
    let mut alt_svc = agent_service::AgentService::new(
        alt_cfg,
        Arc::clone(svc.storage()),
        alt_ops,
        Arc::clone(svc.backends()),
        svc.build_id(),
    );
    let (pub_dir, pub_host) = (bus.dir.path().to_path_buf(), bus.host.clone());
    alt_svc.set_event_publisher(Some(Box::new(super::root::WarnPublisher(Arc::new(
        agent_bus::Publisher::new(move || agent_bus::connect_local(&pub_dir, &pub_host)),
    )))));

    // Spawn two agents in alt_ns: watcher starts and follows alt_ns.
    let spawn_in_alt = |name: &str| {
        alt_svc
            .spawn(
                &agent_bus::Context::background(),
                agent_service::SpawnOptions {
                    name: name.into(),
                    backend: "shell".into(),
                    cwd: env.dir.path().to_string_lossy().into_owned(),
                    ..Default::default()
                },
            )
            .unwrap_or_else(|e| panic!("spawn {name}: {e:#}"));
    };
    spawn_in_alt("a1");
    assert_eq!(wait_change("a1", agent_bus::AGENT_CHANGE_SPAWNED), alt_ns);
    assert!(watchers.has_watcher(&alt_ns));
    assert!(
        watchers.following_ns(&alt_ns),
        "watcher should follow {alt_ns}; log={:?}",
        log.lock().unwrap()
    );

    spawn_in_alt("a2");
    assert_eq!(wait_change("a2", agent_bus::AGENT_CHANGE_SPAWNED), alt_ns);
    assert!(watchers.has_watcher(&alt_ns));
    assert!(watchers.following_ns(&alt_ns));

    // Clean up a1 while a2 still lives in alt_ns: watcher must stay active.
    let (_, res) = env.run(&["cleanup", "a1"]);
    res.unwrap_or_else(|e| panic!("cleanup a1: {e:#}"));
    assert_eq!(wait_change("a1", agent_bus::AGENT_CHANGE_REMOVED), alt_ns);
    assert!(
        watchers.has_watcher(&alt_ns) && watchers.following_ns(&alt_ns),
        "watcher for {alt_ns} must remain while a2 still lives there"
    );

    // Clean up a2 (last agent in alt_ns): watcher is removed and stopped,
    // closing its follow connection while leaving the default ns watcher alone.
    let (_, res) = env.run(&["cleanup", "a2"]);
    res.unwrap_or_else(|e| panic!("cleanup a2: {e:#}"));
    assert_eq!(wait_change("a2", agent_bus::AGENT_CHANGE_REMOVED), alt_ns);
    assert!(
        !watchers.has_watcher(&alt_ns),
        "watcher entry for {alt_ns} must be pruned after last agent cleanup"
    );
    assert!(
        !watchers.following_ns(&alt_ns),
        "follow thread for {alt_ns} must be stopped after last agent cleanup"
    );
    assert!(
        watchers.has_watcher(&default_ns),
        "default namespace watcher must never be pruned"
    );

    // Confirm the alt_ns daemon stayed up (cleanup design) and the follow
    // socket was closed (only our status connection remains).
    let st = alt_client.status().unwrap();
    assert_eq!(
        st.daemon.connections, 1,
        "expected only our status connection on {alt_ns} after watcher prune, got {:?}",
        st.daemon
    );

    watchers.stop();
    drop(alt_client);
}
