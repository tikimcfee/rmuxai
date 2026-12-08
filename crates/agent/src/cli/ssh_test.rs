//! Go: internal/cli/ssh_test.go and termd_attach_test.go.
//!
//! Not ported here: TestAttachLocal_ExecsG3DUnderTermd (a stand-in termd
//! attacher: test_attach_local_execs_g3d covers the exec through the real
//! client's attach command) and TestTermdLogsAndExportDeps (logs and
//! export, group C's commands).

use agent_store::CommandFilter;

use super::attach::{self, gone_attach_error};
use super::exec::ExecCall;
use super::resume;
use super::root::Ctx;
use super::ssh::{self, ssh_dest_for};
use super::testenv::{TestEnv, parse_args};

fn call(path: &str, argv: &[&str]) -> ExecCall {
    ExecCall {
        path: path.into(),
        argv: argv.iter().map(|s| s.to_string()).collect(),
    }
}

fn attach_args(target: &str) -> attach::Args {
    parse_args("attach", &[target])
}

/// Serves h1 (every op) with a service whose agent binary is bin (Go:
/// serveAsH1, then cfg.AgentBinary = bin).
fn serve_h1_with_binary(env: &mut TestEnv, bin: &str) -> bool {
    let bin = bin.to_string();
    let svc = env.service_with(move |c| c.agent_binary = bin);
    let mut ops = vec![agent_bus::OP_KEYS];
    ops.extend_from_slice(agent_bus::DEFAULT_REMOTE_OPS);
    env.serve_svc_as("h1", svc, &ops).is_some()
}

// agent attach name@host runs ssh to the host's destination, running the
// binary the host names in its list reply, quoted, with attach <name>.
#[test]
fn test_attach_remote_runs_ssh() {
    crate::require_termd!();
    let mut env = TestEnv::setup_cli();
    if !serve_h1_with_binary(&mut env, "/home/me/.local/bin/agent") {
        eprintln!("skipping: no agent-busd");
        return;
    }
    let calls = env.stub_exec();

    attach::run(&env.ctx, &attach_args("worker@h1")).unwrap_or_else(|e| panic!("{e:#}"));
    assert_eq!(
        *calls.lock().unwrap(),
        vec![call(
            "/usr/bin/ssh",
            &[
                "ssh",
                "-t",
                "--",
                "h1",
                "'/home/me/.local/bin/agent' attach 'worker'"
            ]
        )]
    );
    let hints = env.take_err();
    assert!(
        hints.contains(r#"it needs "ssh h1" to work from here"#),
        "no word that this is ssh, not the bus: {hints:?}"
    );

    // A destination set for the host replaces its name.
    ssh::run_bus_ssh(&env.ctx, &parse_args("bus ssh", &["h1", "me@h1.lan"])).unwrap();
    calls.lock().unwrap().clear();
    attach::run(&env.ctx, &attach_args("worker@h1")).unwrap();
    {
        let c = calls.lock().unwrap();
        assert!(
            c.len() == 1 && c[0].argv[3] == "me@h1.lan",
            "exec = {c:?}, want ssh to me@h1.lan"
        );
    }

    // resume --attach runs that host's own resume --attach.
    calls.lock().unwrap().clear();
    resume::run(&env.ctx, &parse_args("resume", &["worker@h1", "--attach"])).unwrap();
    {
        let c = calls.lock().unwrap();
        assert!(
            c.len() == 1 && c[0].argv[4] == "'/home/me/.local/bin/agent' resume 'worker' --attach",
            "exec = {c:?}, want ssh running resume 'worker' --attach"
        );
    }
    // The permission flags are still refused for another host's agent.
    let err = resume::run(
        &env.ctx,
        &parse_args("resume", &["worker@h1", "--attach", "--skip-permissions"]),
    )
    .expect_err("refused");
    assert!(
        format!("{err:#}").contains("--skip-permissions works only for an agent on this host"),
        "resume --attach --skip-permissions: {err:#}"
    );
}

// Attach over ssh refuses, without running ssh: no terminal to hand over,
// an agent the host doesn't have, a host that doesn't say where its binary
// is (older), or a path that isn't safe to put on a command line.
#[test]
fn test_attach_remote_refusals() {
    crate::require_termd!();
    let mut env = TestEnv::setup_cli();
    let calls = env.stub_exec();

    for (name, binary, agent, want, terminal) in [
        (
            "no terminal",
            "/opt/agent",
            "worker",
            "needs one: run it in a terminal (agent capture worker@h1",
            false,
        ),
        (
            "no such agent",
            "/opt/agent",
            "ghost",
            r#"agent "ghost" not found on host h1 (1 agent there: agent list --host h1)"#,
            true,
        ),
        (
            "older host",
            "",
            "worker",
            "h1's agent predates attach over ssh and doesn't say where its binary is",
            true,
        ),
        (
            "unsafe path",
            "/opt/my agent;rm -rf ~",
            "worker",
            "won't run h1's agent over ssh",
            true,
        ),
        (
            "relative path",
            "bin/agent",
            "worker",
            "isn't an absolute path",
            true,
        ),
    ] {
        if !serve_h1_with_binary(&mut env, binary) {
            eprintln!("skipping: no agent-busd");
            return;
        }
        env.ctx.attach_terminal = Some(terminal);
        let err = attach::run(&env.ctx, &attach_args(&format!("{agent}@h1"))).expect_err("refused");
        assert!(
            format!("{err:#}").contains(want),
            "{name}: err = {err:#}, want {want:?}"
        );
    }
    assert!(
        calls.lock().unwrap().is_empty(),
        "ran {:?} despite refusing",
        calls.lock().unwrap()
    );
}

// Local attach becomes g3d rather than running it as a child, and the
// command-log row is written first, since nothing runs after.
#[test]
fn test_attach_local_execs_g3d() {
    crate::require_termd!();
    let mut env = TestEnv::setup_cli();
    env.forbid_bus();
    let calls = env.stub_exec();
    let (bin, argv) = match env.termd_ops().attach_command(
        "rpc-cli-worker",
        agent_termd::AttachMode::Transient { force: false },
    ) {
        Ok(agent_termd::AttachPlan::Exec { bin, argv, .. }) => (bin, argv),
        Ok(other) => panic!("expected Exec for vacant terminal, got {other:?}"),
        Err(e) => {
            eprintln!("skipping: {e:#}");
            return;
        }
    };
    assert_eq!(&argv[..2], ["g3d", "--ns"]);
    assert_eq!(
        &argv[3..],
        [
            "attach",
            "--take",
            "--restore",
            "--if-vacant",
            "rpc-cli-worker"
        ]
    );

    attach::run(&env.ctx, &attach_args("worker")).unwrap_or_else(|e| panic!("{e:#}"));
    assert_eq!(*calls.lock().unwrap(), vec![ExecCall { path: bin, argv }]);
    let rows = env
        .store()
        .list_commands(&CommandFilter::default())
        .unwrap();
    assert!(
        env.ctx
            .run_recorded
            .load(std::sync::atomic::Ordering::Relaxed)
            && !rows.is_empty(),
        "{} command-log rows: want the run written before the exec",
        rows.len()
    );
}

#[test]
fn test_bus_ssh() {
    crate::require_termd!();
    let env = TestEnv::setup_cli();
    let show = || {
        ssh::run_bus_ssh(&env.ctx, &parse_args("bus ssh", &["hub"])).unwrap();
        env.take_out()
    };
    assert_eq!(show(), "hub: ssh to hub (the default: its host name)\n");
    ssh::run_bus_ssh(&env.ctx, &parse_args("bus ssh", &["hub", "me@hub.lan"])).unwrap();
    env.take_out();
    assert_eq!(show(), "hub: ssh to me@hub.lan\n");
    assert_eq!(ssh_dest_for(&env.ctx, "hub"), "me@hub.lan");
    ssh::run_bus_ssh(&env.ctx, &parse_args("bus ssh", &["hub", "--clear"])).unwrap();
    env.take_out();
    assert_eq!(ssh_dest_for(&env.ctx, "hub"), "hub", "after --clear");

    // Never something ssh would read as an option, or a second word.
    for bad in ["-oProxyCommand=sh", "me@hub lan", "hub;ls", "", "hub\n"] {
        let args = ssh::BusSshArgs {
            clear: false,
            args: vec!["hub".into(), bad.into()],
        };
        assert!(
            ssh::run_bus_ssh(&env.ctx, &args).is_err(),
            "destination {bad:?} accepted"
        );
    }
    let err =
        ssh::run_bus_ssh(&env.ctx, &parse_args("bus ssh", &["local", "x"])).expect_err("this host");
    assert!(
        format!("{err:#}").contains("is this host"),
        "this host: {err:#}"
    );
}

#[test]
fn test_validate_agent_binary() {
    for (path, ok) in [
        ("/home/me/.local/bin/agent", true),
        ("/Users/me/src/rmuxai/bin/agent", true),
        ("/opt/rmux-1.2_rc+3/agent", true),
        ("bin/agent", false),
        ("", false),
        ("/opt/my agent", false),
        ("/opt/agent';rm -rf ~;'", false),
        ("/opt/$(id)/agent", false),
        ("/opt/`id`", false),
        ("/opt/agent\nrm", false),
        ("/opt/agent\x1b]0;x\x07", false),
        ("/home/me/agent\"", false),
        ("/home/é/agent", false),
        ("/home/me/../me/.local/bin/agent", true), // quoted; the shell doesn't treat .. specially
        ("/home/me/.local/bin/agent --no-bus", false),
    ] {
        assert_eq!(
            agent_bus::validate_agent_binary(path).is_ok(),
            ok,
            "validate_agent_binary({path:?})"
        );
    }
}

// Attach to an agent whose session is gone (a reboot ended it) says so, here
// or over ssh, instead of handing g3d a session it can't find; resume
// --attach over ssh still runs, since it starts the session first.
#[test]
fn test_attach_session_gone() {
    crate::require_termd!();
    let mut env = TestEnv::setup_cli();
    if !serve_h1_with_binary(&mut env, "/opt/agent") {
        eprintln!("skipping: no agent-busd");
        return;
    }
    let calls = env.stub_exec();
    env.termd_ops().kill_session("rpc-cli-worker").unwrap();

    for target in ["worker", "worker@h1"] {
        let err = format!(
            "{:#}",
            attach::run(&env.ctx, &attach_args(target)).expect_err("gone")
        );
        for want in [
            format!("{target} has ended (gone)"),
            "its session rpc-cli-worker is gone".to_string(),
            format!("agent logs {target}"),
        ] {
            assert!(
                err.contains(&want),
                "attach {target}: {err}, want it to say {want:?}"
            );
        }
    }
    assert!(
        calls.lock().unwrap().is_empty(),
        "exec = {:?}, want none for a gone session",
        calls.lock().unwrap()
    );

    resume::run(&env.ctx, &parse_args("resume", &["worker@h1", "--attach"]))
        .unwrap_or_else(|e| panic!("{e:#}"));
    let c = calls.lock().unwrap();
    assert!(
        c.len() == 1 && c[0].path == "/usr/bin/ssh",
        "resume --attach exec = {c:?}, want ssh"
    );
}

// An agent resume can continue gets the command that brings it back.
#[test]
fn test_gone_attach_error_resumable() {
    let err = gone_attach_error("bot@mac", "agent-bot", "gone", true);
    assert_eq!(
        err.to_string(),
        "bot@mac has ended (gone): its session agent-bot is gone, so there is nothing to attach to. agent resume bot@mac --attach starts it again on its last session and opens it"
    );
    let err = gone_attach_error("bot", "agent-bot", "", false).to_string();
    assert!(
        !err.contains("()") && err.contains("bot has ended: "),
        "no reason: {err:?}"
    );
}

#[test]
fn test_format_owned_error() {
    use g3d_wire::OwnerInfo;

    assert_eq!(
        attach::format_owned_error(
            "worker",
            Some(&OwnerInfo {
                conn: 7,
                client: "wall-workstation".into(),
                transient: false,
            })
        ),
        "worker is owned by wall-workstation (durable)"
    );
    assert_eq!(
        attach::format_owned_error(
            "worker",
            Some(&OwnerInfo {
                conn: 8,
                client: "phone".into(),
                transient: true,
            })
        ),
        "worker is owned by phone (transient)"
    );
    assert_eq!(
        attach::format_owned_error(
            "worker",
            Some(&OwnerInfo {
                conn: 9,
                client: "\x07\u{202e}".into(),
                transient: false,
            })
        ),
        "worker is owned by <unnamed> (durable)"
    );
    assert_eq!(
        attach::format_owned_error("worker", None),
        "worker is already owned by another client"
    );
}

#[test]
fn test_attach_flags_mutually_exclusive() {
    let mut env = TestEnv::new();
    for pair in [
        &["attach", "worker", "--no-take", "--watch"][..],
        &["attach", "worker", "--no-take", "--force"][..],
        &["attach", "worker", "--watch", "--force"][..],
        &["attach", "worker", "--no-take", "--watch", "--force"][..],
    ] {
        let err = super::root::run_words(&mut env.ctx, pair)
            .expect_err("exclusive flags must be refused");
        assert!(
            format!("{err:#}").contains("if any flags in the group [no-take watch force] are set"),
            "{pair:?}: {err:#}"
        );
    }
}

#[test]
fn test_attach_session_owned_precheck_and_note_with_mock_ops() {
    use agent_termd::{AttachMode, AttachPlan, Ops, Session};
    use g3d_wire::OwnerInfo;
    use std::collections::HashMap;
    use std::sync::Arc;

    struct StubAttachTerm {
        plan: AttachPlan,
        seen_mode: std::sync::Mutex<Option<AttachMode>>,
    }

    impl Ops for StubAttachTerm {
        fn create_session(&self, _: &str, _: &HashMap<String, String>) -> anyhow::Result<()> {
            unreachable!()
        }
        fn create_session_in(
            &self,
            _: &str,
            _: &str,
            _: &HashMap<String, String>,
        ) -> anyhow::Result<()> {
            unreachable!()
        }
        fn kill_session(&self, _: &str) -> anyhow::Result<()> {
            unreachable!()
        }
        fn respawn_pane(&self, _: &str) -> anyhow::Result<()> {
            unreachable!()
        }
        fn session_exists(&self, _: &str) -> anyhow::Result<bool> {
            Ok(true)
        }
        fn list_sessions(&self) -> anyhow::Result<Vec<Session>> {
            Ok(Vec::new())
        }
        fn send_keys(&self, _: &str, _: &str) -> anyhow::Result<()> {
            unreachable!()
        }
        fn paste_text(&self, _: &str, _: &str) -> anyhow::Result<()> {
            unreachable!()
        }
        fn send_special_key(&self, _: &str, _: &str) -> anyhow::Result<()> {
            unreachable!()
        }
        fn capture(&self, _: &str, _: i32) -> anyhow::Result<String> {
            unreachable!()
        }
        fn capture_styled(&self, _: &str, _: i32) -> anyhow::Result<String> {
            unreachable!()
        }
        fn pane_pids(&self) -> anyhow::Result<HashMap<i32, String>> {
            Ok(HashMap::new())
        }
        fn attach_command(&self, _session: &str, mode: AttachMode) -> anyhow::Result<AttachPlan> {
            *self.seen_mode.lock().unwrap() = Some(mode);
            Ok(self.plan.clone())
        }
    }

    // 1. Owned pre-check (1.9 g3d): exits 4 with owner details + hint (carried
    //    on ExitError so execute_ctx prints Error BEFORE hint), never execs.
    let mut env = TestEnv::new();
    let calls = env.stub_exec();
    let stub = Arc::new(StubAttachTerm {
        plan: AttachPlan::Owned {
            owner: Some(OwnerInfo {
                conn: 12,
                client: "rmuxai-input/laptop-2".into(),
                transient: false,
            }),
            restores: true,
        },
        seen_mode: std::sync::Mutex::new(None),
    });
    env.ctx.set_termd(Arc::clone(&stub) as Arc<dyn Ops>);

    let err = attach::attach_session(
        &env.ctx,
        "worker",
        "agent-worker",
        AttachMode::Transient { force: false },
    )
    .expect_err("owned must fail with exit 4");
    assert_eq!(super::exit::exit_code(&err), attach::ATTACH_OWNED_EXIT_CODE);
    assert_eq!(
        format!("{err:#}"),
        "worker is owned by rmuxai-input/laptop-2 (durable)"
    );
    let hint = super::exit::error_hint(&err).expect("owned ExitError must carry hint");
    assert!(
        hint.contains("agent attach --force worker")
            && hint.contains("puts the size and owner back on detach")
            && hint.contains("agent attach --no-take worker"),
        "unexpected owned hint: {hint:?}"
    );
    assert!(
        env.take_err().is_empty(),
        "hint must be deferred to execute_ctx so Error prints first"
    );
    assert!(calls.lock().unwrap().is_empty(), "must not exec when owned");
    assert_eq!(
        *stub.seen_mode.lock().unwrap(),
        Some(AttachMode::Transient { force: false })
    );

    // 2. Owned pre-check with stale pre-1.9 g3d (restores: false): still exits
    //    4 without exec'ing, and hint accurately says size won't be restored.
    let mut env_old = TestEnv::new();
    let calls_old = env_old.stub_exec();
    let stub_old = Arc::new(StubAttachTerm {
        plan: AttachPlan::Owned {
            owner: Some(OwnerInfo {
                conn: 12,
                client: "rmuxai-input/laptop-2".into(),
                transient: false,
            }),
            restores: false,
        },
        seen_mode: std::sync::Mutex::new(None),
    });
    env_old.ctx.set_termd(stub_old);
    let err_old = attach::attach_session(
        &env_old.ctx,
        "worker",
        "agent-worker",
        AttachMode::Transient { force: false },
    )
    .expect_err("owned must still fail with exit 4 on pre-1.9 g3d");
    assert_eq!(super::exit::exit_code(&err_old), 4);
    let hint_old = super::exit::error_hint(&err_old).expect("missing hint");
    assert!(
        hint_old.contains("predates --restore")
            && hint_old.contains("will not be restored on detach")
            && hint_old.contains("agent attach --no-take worker"),
        "stale-g3d owned hint: {hint_old:?}"
    );
    assert!(calls_old.lock().unwrap().is_empty());

    // 3. Through execute_ctx: Error prints BEFORE hint, and -q suppresses hint.
    let mut env_exec = TestEnv::new();
    env_exec.forbid_bus();
    let _calls_exec = env_exec.stub_exec();
    env_exec
        .store()
        .create_agent(&agent_store::Agent {
            name: "worker".into(),
            session_name: "agent-worker".into(),
            backend: "shell".into(),
            ..Default::default()
        })
        .unwrap();
    env_exec.ctx.set_termd(Arc::clone(&stub) as Arc<dyn Ops>);
    let argv = |words: &[&str]| words.iter().map(|s| (*s).to_string()).collect::<Vec<_>>();
    let err = super::root::execute_ctx(&mut env_exec.ctx, &argv(&["attach", "worker"]))
        .expect_err("execute_ctx owned");
    assert_eq!(super::exit::exit_code(&err), 4);
    let stderr = env_exec.take_err();
    let err_pos = stderr
        .find("Error: worker is owned by rmuxai-input/laptop-2 (durable)")
        .unwrap_or_else(|| panic!("missing Error line: {stderr:?}"));
    let hint_pos = stderr
        .find("hint: agent attach --force worker")
        .unwrap_or_else(|| panic!("missing hint line: {stderr:?}"));
    assert!(
        err_pos < hint_pos,
        "Error line must print before hint: {stderr:?}"
    );

    env_exec
        .ctx
        .hinted
        .store(false, std::sync::atomic::Ordering::Relaxed);
    let err_q = super::root::execute_ctx(&mut env_exec.ctx, &argv(&["-q", "attach", "worker"]))
        .expect_err("execute_ctx -q owned");
    assert_eq!(super::exit::exit_code(&err_q), 4);
    let stderr_q = env_exec.take_err();
    assert!(
        stderr_q.contains("Error: worker is owned by rmuxai-input/laptop-2 (durable)")
            && !stderr_q.contains("hint:"),
        "-q must print Error and drop hint: {stderr_q:?}"
    );

    // 4. Exec with restore-unavailable note prints notice on stderr and execs.
    let mut env2 = TestEnv::new();
    let calls2 = env2.stub_exec();
    let stub2 = Arc::new(StubAttachTerm {
        plan: AttachPlan::Exec {
            bin: "/opt/old/g3d".into(),
            argv: vec![
                "g3d".into(),
                "--ns".into(),
                "agents".into(),
                "attach".into(),
                "--take".into(),
                "agent-worker".into(),
            ],
            note: Some("g3d (/opt/old/g3d) predates --restore".into()),
        },
        seen_mode: std::sync::Mutex::new(None),
    });
    env2.ctx.set_termd(stub2);
    attach::attach_session(
        &env2.ctx,
        "worker",
        "agent-worker",
        AttachMode::Transient { force: false },
    )
    .unwrap();
    assert!(
        env2.take_err().contains("predates --restore"),
        "missing pre-1.9 g3d notice"
    );
    assert_eq!(
        *calls2.lock().unwrap(),
        vec![call(
            "/opt/old/g3d",
            &["g3d", "--ns", "agents", "attach", "--take", "agent-worker"]
        )]
    );
}

#[test]
fn test_attach_local_modes_and_durable_spawn() {
    crate::require_termd!();
    let mut env = TestEnv::setup_cli();
    env.forbid_bus();
    let calls = env.stub_exec();
    let ns = env.termd_ops().namespace().to_owned();

    // --no-take, --watch, --force on existing agent.
    for (flag, tail) in [
        ("--no-take", &["attach", "rpc-cli-worker"][..]),
        ("--watch", &["watch", "rpc-cli-worker"][..]),
        (
            "--force",
            &["attach", "--take", "--restore", "rpc-cli-worker"][..],
        ),
    ] {
        calls.lock().unwrap().clear();
        let args: attach::Args = parse_args("attach", &["worker", flag]);
        attach::run(&env.ctx, &args).unwrap_or_else(|e| panic!("{flag}: {e:#}"));
        let c = calls.lock().unwrap();
        assert_eq!(c.len(), 1, "{flag}: {c:?}");
        assert_eq!(&c[0].argv[..3], ["g3d", "--ns", ns.as_str()], "{flag}");
        assert_eq!(&c[0].argv[3..], tail, "{flag}");
    }

    // spawn --attach stays Durable (plain --take, no --restore or --if-vacant).
    calls.lock().unwrap().clear();
    super::root::run_words(
        &mut env.ctx,
        &["spawn", "durable-w", "--backend", "shell", "--attach"],
    )
    .unwrap_or_else(|e| panic!("spawn --attach: {e:#}"));
    {
        let c = calls.lock().unwrap();
        assert_eq!(c.len(), 1, "spawn --attach: {c:?}");
        assert_eq!(
            &c[0].argv[3..],
            ["attach", "--take", "rpc-cli-durable-w"],
            "spawn --attach must stay durable"
        );
    }

    // Durable attach_session directly (used by resume --attach too).
    calls.lock().unwrap().clear();
    attach::attach_session(
        &env.ctx,
        "worker",
        "rpc-cli-worker",
        agent_termd::AttachMode::Durable,
    )
    .unwrap();
    {
        let c = calls.lock().unwrap();
        assert_eq!(c.len(), 1);
        assert_eq!(&c[0].argv[3..], ["attach", "--take", "rpc-cli-worker"]);
    }
}

#[test]
fn test_attach_remote_flag_forwarding_and_legacy_refusal() {
    use agent_bus::{AgentInfo, Context, Handler, ListRequest, ListResponse, OP_LIST};
    use std::sync::Arc;

    struct LegacyAttachHost;

    impl Handler for LegacyAttachHost {
        fn list(&self, _ctx: &Context, _req: ListRequest) -> anyhow::Result<ListResponse> {
            Ok(ListResponse {
                agents: vec![AgentInfo {
                    name: "worker".into(),
                    session: "agent-worker".into(),
                    backend: "claude".into(),
                    status: "idle".into(),
                    attached: Some(true),
                    ..Default::default()
                }],
                agent_binary: "/opt/legacy/agent".into(),
                attach_flags: Vec::new(),
                ..Default::default()
            })
        }
        fn status(
            &self,
            _: &Context,
            _: agent_bus::StatusRequest,
        ) -> anyhow::Result<agent_bus::StatusResponse> {
            anyhow::bail!("unused")
        }
        fn capture(
            &self,
            _: &Context,
            _: agent_bus::CaptureRequest,
        ) -> anyhow::Result<agent_bus::CaptureResponse> {
            anyhow::bail!("unused")
        }
        fn send(
            &self,
            _: &Context,
            _: agent_bus::SendRequest,
        ) -> anyhow::Result<Option<agent_bus::SendResponse>> {
            anyhow::bail!("unused")
        }
        fn respond(&self, _: &Context, _: agent_bus::RespondRequest) -> anyhow::Result<()> {
            anyhow::bail!("unused")
        }
        fn deliver(
            &self,
            _: &Context,
            _: agent_bus::RespondRequest,
        ) -> anyhow::Result<agent_bus::DeliverResponse> {
            anyhow::bail!("unused")
        }
        fn keys(&self, _: &Context, _: agent_bus::KeysRequest) -> anyhow::Result<()> {
            anyhow::bail!("unused")
        }
        fn spawn(
            &self,
            _: &Context,
            _: agent_bus::SpawnRequest,
        ) -> anyhow::Result<agent_bus::SpawnResponse> {
            anyhow::bail!("unused")
        }
        fn friction(
            &self,
            _: &Context,
            _: agent_bus::FrictionRequest,
        ) -> anyhow::Result<agent_bus::FrictionResponse> {
            anyhow::bail!("unused")
        }
        fn logs(
            &self,
            _: &Context,
            _: agent_bus::LogsRequest,
        ) -> anyhow::Result<agent_bus::LogsResponse> {
            anyhow::bail!("unused")
        }
        fn resume(
            &self,
            _: &Context,
            _: agent_bus::ResumeRequest,
        ) -> anyhow::Result<agent_bus::ResumeResponse> {
            anyhow::bail!("unused")
        }
    }

    crate::require_termd!();
    let mut env = TestEnv::setup_cli();
    if !serve_h1_with_binary(&mut env, "/home/user/.local/bin/agent") {
        eprintln!("skipping: no agent-busd");
        return;
    }
    let calls = env.stub_exec();

    // Modern host h1 advertises attach_flags: every flag forwards over ssh.
    for flag in ["--no-take", "--watch", "--force"] {
        calls.lock().unwrap().clear();
        let args: attach::Args = parse_args("attach", &["worker@h1", flag]);
        attach::run(&env.ctx, &args).unwrap_or_else(|e| panic!("{flag}: {e:#}"));
        assert_eq!(
            *calls.lock().unwrap(),
            vec![call(
                "/usr/bin/ssh",
                &[
                    "ssh",
                    "-t",
                    "--",
                    "h1",
                    &format!("'/home/user/.local/bin/agent' attach 'worker' {flag}"),
                ]
            )]
        );
    }

    // Legacy host h2 has agent_binary but empty attach_flags:
    // - bare `agent attach worker@h2` succeeds and forwards nothing;
    // - any new flag is refused before ssh with a clear predates error.
    env.serve_handler("h2", Arc::new(LegacyAttachHost), &[OP_LIST])
        .expect("serve legacy h2");
    calls.lock().unwrap().clear();
    attach::run(&env.ctx, &attach_args("worker@h2")).unwrap_or_else(|e| panic!("{e:#}"));
    assert_eq!(
        *calls.lock().unwrap(),
        vec![call(
            "/usr/bin/ssh",
            &[
                "ssh",
                "-t",
                "--",
                "h2",
                "'/opt/legacy/agent' attach 'worker'"
            ]
        )]
    );

    calls.lock().unwrap().clear();
    for flag in ["--no-take", "--watch", "--force"] {
        let args: attach::Args = parse_args("attach", &["worker@h2", flag]);
        let err = attach::run(&env.ctx, &args).expect_err("legacy host must refuse new flag");
        let text = format!("{err:#}");
        assert!(
            text.contains(&format!("h2's agent predates {flag} on attach")),
            "{flag}: {text}"
        );
    }
    assert!(
        calls.lock().unwrap().is_empty(),
        "must not exec ssh when remote host predates flag"
    );

    // -q is forwarded before the verb on remote attach (with or without mode
    // flags) and remote resume --attach, and works against legacy hosts too.
    for (words, want_remote) in [
        (
            &["-q", "attach", "worker@h1"][..],
            "'/home/user/.local/bin/agent' -q attach 'worker'",
        ),
        (
            &["attach", "worker@h1", "-q", "--watch"][..],
            "'/home/user/.local/bin/agent' -q attach 'worker' --watch",
        ),
        (
            &["-q", "attach", "worker@h2"][..],
            "'/opt/legacy/agent' -q attach 'worker'",
        ),
        (
            &["-q", "resume", "worker@h1", "--attach"][..],
            "'/home/user/.local/bin/agent' -q resume 'worker' --attach",
        ),
    ] {
        calls.lock().unwrap().clear();
        super::root::run_words(&mut env.ctx, words).unwrap_or_else(|e| panic!("{words:?}: {e:#}"));
        let c = calls.lock().unwrap();
        assert_eq!(c.len(), 1, "{words:?}: {c:?}");
        assert_eq!(c[0].argv[4], want_remote, "{words:?}");
    }
}

// termd_attach_test.go

#[test]
fn test_setup_refuses_reserved_termd_namespace() {
    let mut guard = agent_termd::testing::EnvGuard::lock();
    for reserved in ["default", "wall"] {
        guard.set("RMUXAI_TERMD_NS", reserved);
        for path in ["list", "adopt"] {
            let (mut ctx, _, _) = Ctx::for_test();
            let err = ctx
                .setup(&super::root::command(path))
                .expect_err("a reserved namespace");
            assert!(
                format!("{err:#}").contains("reserved"),
                "setup({path}) with RMUXAI_TERMD_NS={reserved} = {err:#}, want reserved refusal"
            );
        }
    }
}
