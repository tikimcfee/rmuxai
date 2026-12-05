//! Go: internal/cli/bus_test.go, and a test of bus run (the Go had none: its
//! bus ran in-process; this one runs agent-busd).

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use super::*;
use crate::cli::friction_links::friction_links_test::NoTerm;
use crate::cli::testenv::{TestBus, TestEnv, busd_binary};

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

/// Sets its flag when dropped, so a bus thread told to stop by it stops when
/// the test panics too, and the test fails instead of waiting on it forever.
struct StopOnDrop<'a>(&'a AtomicBool);

impl Drop for StopOnDrop<'_> {
    fn drop(&mut self) {
        self.0.store(true, Ordering::SeqCst);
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
        remote_ops: [
            "list", "status", "capture", "send", "respond", "friction", "logs",
        ]
        .map(String::from)
        .to_vec(),
        task_store: String::new(),
        args: Vec::new(),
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
    bus_status(&env.ctx, false).unwrap();
    assert_eq!(env.take_out(), "local: bus not running\n");
    assert_eq!(
        env.take_err(),
        "hint: start it: agent bus start (add --listen 0.0.0.0:7422 on the hub)\n"
    );
    bus_status(&env.ctx, true).unwrap();
    let v: serde_json::Value = serde_json::from_str(&env.take_out()).unwrap();
    assert_eq!(
        v,
        serde_json::json!({"host": "local", "set_up": true, "running": false, "linked_peers": 0,
            "trusted": [], "remote_ops": [], "ssh": {}})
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
        remote_ops: vec!["list".into(), "status".into()],
        task_store: String::new(),
        saved: false,
        args: Vec::new(),
    };
    let stop = AtomicBool::new(false);
    let locator = agent_bus::zconfig::local_locator(std::path::Path::new(&cfg.bus_dir()));
    std::thread::scope(|s| {
        let ctx = &env.ctx;
        let run = s.spawn(|| serve_bus(ctx, &args, Some(busd), &|| stop.load(Ordering::SeqCst)));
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
        assert_eq!(info.remote_ops, ["list", "status"]);
        assert!(info.trusted.is_empty());

        // Its RPC ops answer for this host.
        let nc = ctx.bus_connect().unwrap();
        let agents = agent_bus::RpcClient::new(nc, Duration::from_secs(5))
            .list(&agent_bus::Context::background(), "local")
            .expect("list over the bus");
        assert!(agents.is_empty());

        bus_status(ctx, false).unwrap();
        stop.store(true, Ordering::SeqCst);
        run.join().unwrap().expect("bus run");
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
        out.contains("  remote ops allowed: list, status\n"),
        "{out}"
    );
    // The ops the default serves that the list leaves out, and how to add them.
    assert!(
        out.contains("  not served to peers (the default serves them): capture, send, ")
            && out.contains(", cleanup; to serve every op: agent bus restart --remote-ops list,status,capture,"),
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
fn bus_run_command_line() {
    let env = TestEnv::new();
    let mut cfg = env.ctx.cfg().clone();
    agent_bus::init_identity(cfg.bus_dir(), "local").unwrap();
    cfg.agent_binary = "/opt/my agent/agent".into();
    let ctx = Ctx::new(Box::new(std::io::sink()), Box::new(std::io::sink()));
    ctx.set_cfg(cfg);
    let s = BusSettings {
        listen: "0.0.0.0:7422".into(),
        remote_ops: vec!["list".into(), "send".into()],
        task_store: None,
    };
    assert_eq!(
        bus_run_command(&ctx, "local", &s).unwrap(),
        "env AGENT_HOST='local' '/opt/my agent/agent' bus run --remote-ops 'list,send' --listen '0.0.0.0:7422'"
    );
    let e = bus_run_command(&ctx, "elsewhere", &s).unwrap_err();
    assert!(
        agent_bus::is_no_identity(&e) || format!("{e:#}").contains("elsewhere"),
        "{e:#}"
    );
}

/// Short timing for wait_for_bus's own tests.
fn quick_timing() -> BusWaitTiming {
    BusWaitTiming {
        timeout: Duration::from_millis(600),
        note_after: Duration::from_millis(200),
        unseen_grace: Duration::from_millis(300),
        poll: Duration::from_millis(10),
    }
}

// The wait returns as soon as the bus answers, says once that it's still
// starting when it goes past note_after, and tells a bus that exited (seen
// running, then not; done, as the screen shows; or never seen within the
// grace) from one that still runs, or one whose processes can't be read, at
// the timeout.
#[test]
fn wait_for_bus_outcomes() {
    use std::cell::Cell;
    let t = quick_timing();
    let long = BusWaitTiming {
        unseen_grace: Duration::from_secs(5),
        timeout: Duration::from_secs(5),
        ..t
    };

    // Up at once: no note.
    let notes = Cell::new(0);
    let got = wait_for_bus(t, &|| true, &|| BusProc::Running, &mut || {
        notes.set(notes.get() + 1)
    });
    assert_eq!((got, notes.get()), (BusWait::Up, 0));

    // Up after note_after: one note, however many polls pass after it.
    let start = Instant::now();
    let got = wait_for_bus(
        BusWaitTiming {
            timeout: Duration::from_secs(5),
            ..t
        },
        &|| start.elapsed() > Duration::from_millis(450),
        &|| BusProc::Running,
        &mut || notes.set(notes.get() + 1),
    );
    assert_eq!((got, notes.get()), (BusWait::Up, 1));
    assert!(
        start.elapsed() < Duration::from_secs(1),
        "{:?}",
        start.elapsed()
    );

    // Seen running, then gone: exited, at once (well before the grace).
    let polls = Cell::new(0);
    let start = Instant::now();
    let got = wait_for_bus(
        long,
        &|| false,
        &|| {
            polls.set(polls.get() + 1);
            if polls.get() < 3 {
                BusProc::Running
            } else {
                BusProc::NotSeen
            }
        },
        &mut || {},
    );
    assert_eq!(got, BusWait::Exited);
    assert!(
        start.elapsed() < Duration::from_millis(200),
        "{:?}",
        start.elapsed()
    );

    // Never seen running, but done (the shell is back at its prompt): exited,
    // at once.
    let polls = Cell::new(0);
    let start = Instant::now();
    let got = wait_for_bus(
        long,
        &|| false,
        &|| {
            polls.set(polls.get() + 1);
            if polls.get() < 3 {
                BusProc::NotSeen
            } else {
                BusProc::Done
            }
        },
        &mut || {},
    );
    assert_eq!(got, BusWait::Exited);
    assert!(
        start.elapsed() < Duration::from_millis(200),
        "{:?}",
        start.elapsed()
    );

    // Never seen: exited once the grace has passed, not before.
    let start = Instant::now();
    let got = wait_for_bus(t, &|| false, &|| BusProc::NotSeen, &mut || {});
    assert_eq!(got, BusWait::Exited);
    let took = start.elapsed();
    assert!(took >= t.unseen_grace && took < t.timeout, "{took:?}");

    // Never seen, but up by the time it's found gone: up.
    let got = wait_for_bus(
        t,
        &{
            let start = Instant::now();
            move || start.elapsed() >= Duration::from_millis(300)
        },
        &|| BusProc::NotSeen,
        &mut || {},
    );
    assert_eq!(got, BusWait::Up);

    // Still running at the timeout: still starting, after one note.
    notes.set(0);
    let start = Instant::now();
    let got = wait_for_bus(t, &|| false, &|| BusProc::Running, &mut || {
        notes.set(notes.get() + 1)
    });
    assert_eq!((got, notes.get()), (BusWait::StillStarting, 1));
    assert!(start.elapsed() >= t.timeout);

    // Can't tell: waits the whole timeout, and says it can't tell.
    let got = wait_for_bus(t, &|| false, &|| BusProc::Unknown, &mut || {});
    assert_eq!(got, BusWait::NoAnswer);
}

// The shell is back at its prompt after the command: its echo line, after
// the prompt, is new since it was typed, and the prompt alone is last. Not
// while it runs, nor before the shell has read it, nor on a restarted
// session's last run, nor with a prompt that changed.
#[test]
fn shell_back_after_the_command() {
    let run = "env AGENT_HOST='hub' '/opt/agent' bus run --remote-ops 'list'";
    let before = "[me@box work]$ ";
    let ran = format!(
        "{run}\n[me@box work]$ {run}\nError: listen tcp: address already in\nuse\n[me@box work]$\n\n"
    );
    assert!(shell_back_after(&ran, before, run));
    assert!(shell_back_after(&ran, "", run));

    let running = format!("[me@box work]$ {run}\nagent bus for \"hub\": clients on ...\n");
    assert!(!shell_back_after(&running, before, run));
    let unread = format!("{run}\n");
    assert!(!shell_back_after(&unread, "", run));
    let echoed = format!("[me@box work]$ {run}\n");
    assert!(!shell_back_after(&echoed, before, run));
    // Restart: the screen still shows the last run, ended; the new one isn't
    // read yet.
    assert!(!shell_back_after(&ran, &ran, run));
    let restarted = format!("{ran}[me@box work]$ {run}\nError: x\n[me@box work]$\n");
    assert!(shell_back_after(&restarted, &ran, run));
    // A prompt that changed (an exit status in it): not recognized.
    let changed = format!("0 $ {run}\nError: x\n1 $\n");
    assert!(!shell_back_after(&changed, "", run));
    assert!(!shell_back_after(&ran, before, ""));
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
        "env AGENT_HOST=local /opt/agent bus run --remote-ops list"
    )));
    assert!(is_bus_run_args(&words("/opt/agent bus run")));
    assert!(!is_bus_run_args(&words("/opt/agent bus status")));
    assert!(!is_bus_run_args(&words("-zsh")));
    assert!(!is_bus_run_args(&words("agent-busd --dir /x --host local")));
}

// run_bus_in in a real termd session, with stand-ins for agent bus run (a
// command line with the words "bus run"): one that fails after a moment, as
// a taken port does, is reported at once with the session's output, saying
// it exited; one that keeps starting is reported, after one "still
// starting..." line, as still starting, with how to see whether it came up.
#[test]
fn run_bus_in_tells_exited_from_still_starting() {
    crate::require_termd!();
    let env = TestEnv::with_termd();
    let _name = SessionName::set("wait-cli-rmux-bus");
    env.no_bus();
    let termd = env.termd_ops();

    termd
        .create_session(&bus_session(), &HashMap::new())
        .unwrap();
    let start = Instant::now();
    let err = run_bus_in(
        &env.ctx,
        "local",
        "sh -c 'sleep 1; echo listen tcp 127.0.0.1:7422: address already in use; exit 1' bus run",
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
    assert_eq!(env.take_err(), "");

    termd.respawn_pane(&bus_session()).unwrap();
    let timing = BusWaitTiming {
        timeout: Duration::from_secs(3),
        note_after: Duration::from_secs(1),
        ..BusWaitTiming::default()
    };
    // (": done" keeps sh from exec'ing sleep, which would drop "bus run".)
    let err = run_bus_in_with(
        &env.ctx,
        "local",
        "sh -c 'echo starting; sleep 60; : done' bus run",
        timing,
    )
    .unwrap_err();
    let err = format!("{err:#}");
    assert!(
        err.starts_with("the bus hasn't answered within 3s, but it is still starting in session wait-cli-rmux-bus: it may yet come up (agent bus status shows whether it has); session output:\n"),
        "{err}"
    );
    assert!(err.contains("\nstarting"), "{err}");
    assert_eq!(env.take_err(), "still starting...\n");
    assert_eq!(bus_runs_in(termd.as_ref(), &bus_session()), Some(true));
    termd.kill_session(&bus_session()).unwrap();
    assert_eq!(bus_runs_in(termd.as_ref(), &bus_session()), Some(false));

    // A bad flag exits in milliseconds, between two looks for the process:
    // the shell back at its prompt after it says it ran (well before the 5s
    // grace for a prompt that changes between commands).
    termd
        .create_session(&bus_session(), &HashMap::new())
        .unwrap();
    let start = Instant::now();
    let err = run_bus_in(
        &env.ctx,
        "local",
        "sh -c 'echo unknown flag --bogus; exit 2' bus run",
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
            saved: false,
            args: Vec::new(),
        };
        let stop = AtomicBool::new(false);
        std::thread::scope(|s| {
            let ctx = &env.ctx;
            let busd = busd.clone();
            let run =
                s.spawn(|| serve_bus(ctx, &args, Some(busd), &|| stop.load(Ordering::SeqCst)));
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

            stop.store(true, Ordering::SeqCst);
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
                install_watcher_status: "stopped: subscription closed: bus gone".into(),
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
            remote_ops: vec!["list".into(), "status".into()],
            task_store: Some(false),
        },
    )
    .unwrap();
    let args = run_settings(
        &env.ctx,
        &BusRunArgs {
            listen: String::new(),
            remote_ops: Vec::new(),
            task_store: String::new(),
            saved: true,
            args: Vec::new(),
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

    let stop = AtomicBool::new(false);
    std::thread::scope(|s| {
        let stop_ref = &stop;
        let args_ref = &args;
        let run = s.spawn(move || {
            serve_bus(&serve_ctx, args_ref, Some(busd), &|| {
                stop_ref.load(Ordering::SeqCst)
            })
        });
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

        stop.store(true, Ordering::SeqCst);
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
    let old: Vec<String> = all.iter().filter(|o| *o != "cleanup").cloned().collect();
    let line = left_out_ops(&old).unwrap();
    assert!(
        line.starts_with("  not served to peers (the default serves them): cleanup; ")
            && line.ends_with(&format!("--remote-ops {}\n", all.join(","))),
        "{line}"
    );
}
