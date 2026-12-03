//! What this host publishes for `agent events --all-kinds`: an agent's terminal closing
//! (bus run's gone watcher), store changes after a command, and the hook's session events.

use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use agent_backend::EndReason;
use agent_bus::{StatusEvent, Subscription, decode_status_event};
use agent_service::{AGENT_STATUS_ENDED, EVENT_TERMINAL_CLOSED, StatusReport};
use agent_store::{Agent, Time};

use super::bus_gone::GoneWatcher;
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

    run_recorded(&mut env, &["history"]);
    run_recorded(&mut env, &["statuses"]);
    run_recorded(&mut env, &["friction", "list"]);
    assert_eq!(
        changed(&mut sub, Duration::from_millis(300)),
        Vec::<String>::new()
    );
    assert_eq!(
        dials.load(std::sync::atomic::Ordering::SeqCst),
        0,
        "a read dialed the bus"
    );

    run_recorded(
        &mut env,
        &["friction", "add", "events lack a kind", "--kind", "missing"],
    );
    let got = changed(&mut sub, Duration::from_secs(2));
    assert_eq!(got, ["friction", "history"], "friction add");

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
        got.push(ev.change);
    }
    assert_eq!(got, ["spawned", "removed"]);
}

/// The global hook publishes a session event for SessionStart (a session no agent owns
/// names none), and never dials the bus for a PreToolUse.
#[test]
fn test_hook_publishes_session_events_and_skips_tool_calls() {
    let env = TestEnv::new();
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

/// events --all-kinds --json: connected first, then one line per kind, each with its
/// kind; the plain form one readable line per kind.
#[test]
fn test_events_all_kinds_prints_each_kind() {
    let _serial = super::watch::INTERRUPT_TESTS
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    let env = TestEnv::new();
    let bus = crate::require_bus!(TestBus::start());
    let (dir, host) = (bus.dir.path().to_path_buf(), bus.host.clone());
    env.ctx
        .set_bus_connect(move || agent_bus::connect_local(&dir, &host));
    let at = agent_bus::Time::now();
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
                at,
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
                r#"{"kind":"connected"}"#,
                r#"{"kind":"alive","host":"local","up":true}"#,
                r#"{"kind":"status","host":"local","agent":"worker","status":"idle","#,
                r#"{"kind":"agent","host":"local","agent":"worker","change":"spawned","at":"#,
                r#"{"kind":"session","host":"local","harness":"claude","session_id":"s-1","event":"Stop","status":"idle","agent":"worker","at":"#,
                r#"{"kind":"changed","host":"local","what":"roster","at":"#,
            ],
        ),
        (
            false,
            [
                " connected",
                " alive local up",
                " status worker@local idle",
                " agent worker@local spawned",
                " session claude:s-1@local Stop idle agent=worker",
                " changed local roster",
            ],
        ),
    ] {
        // This host's bus run holds its alive token.
        let holder = bus.connect();
        let token = holder
            .declare_alive(&agent_bus::subject_alive("local"))
            .unwrap();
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
        while out.contents().lines().count() < 2 {
            assert!(
                Instant::now() < deadline,
                "no alive line: {:?} {:?}",
                out.contents(),
                err.contents()
            );
            std::thread::sleep(Duration::from_millis(20));
        }
        while out.contents().lines().count() < 6 {
            assert!(Instant::now() < deadline, "only {:?}", out.contents());
            publish_all();
            std::thread::sleep(Duration::from_millis(100));
        }
        drop(token);
        let deadline = Instant::now() + Duration::from_secs(20);
        let down = if json {
            r#"{"kind":"alive","host":"local","up":false}"#
        } else {
            " alive local down"
        };
        while !out.contents().contains(down) {
            assert!(
                Instant::now() < deadline,
                "no down line: {:?}",
                out.contents()
            );
            std::thread::sleep(Duration::from_millis(20));
        }
        super::watch::interrupt_until(|| h.is_finished());
        h.join().unwrap().expect("events' result");
        assert_eq!(
            err.contents(),
            "Watching every kind of event of every agent and host local. Ctrl-C stops.\n"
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
            if i < 2 {
                assert_eq!(hit, Some(i), "{w:?} is line {i}: {out}");
            }
        }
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
    crate::require_termd!();
    let env = TestEnv::with_termd();
    let bus = crate::require_bus!(TestBus::start());
    let (dir, host) = (bus.dir.path().to_path_buf(), bus.host.clone());
    env.ctx
        .set_bus_connect(move || agent_bus::connect_local(&dir, &host));
    for name in ["worker", "quitter", "one", "two"] {
        env.create_live_agent(&live(name));
    }
    let ns = env.ctx.cfg().termd_namespace.clone();
    match agent_termd::follow_terminals(&ns).unwrap() {
        agent_termd::FollowStart::Following(..) => {}
        agent_termd::FollowStart::Unsupported { proto } => {
            // A termd before 1.8: said once, never followed, nothing published.
            let log = Arc::new(Mutex::new(Vec::<String>::new()));
            let lines = Arc::clone(&log);
            let watcher = GoneWatcher::new(
                &ns,
                Arc::clone(env.service()),
                Arc::new(move |l: &str| lines.lock().unwrap().push(l.to_string())),
            );
            watcher.ensure();
            watcher.ensure();
            assert!(!watcher.following());
            let log = log.lock().unwrap();
            assert_eq!(log.len(), 1, "{log:?}");
            assert!(log[0].contains("before terminals_follow (1.8)"), "{log:?}");
            eprintln!(
                "skipping the rest: g3d-termd {proto} predates terminals_follow (set G3D_TERMD_BIN to a 1.8 build)"
            );
            return;
        }
        agent_termd::FollowStart::NotRunning => panic!("the namespace isn't running"),
    }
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
    agent_termd::Client::new(agent_termd::Options {
        namespace: ns.clone(),
        ..Default::default()
    })
    .unwrap()
    .stop_daemon()
    .unwrap();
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
    watcher.ensure();
    assert!(
        !watcher.following(),
        "followed a namespace that isn't running"
    );
    watcher.stop();
}
