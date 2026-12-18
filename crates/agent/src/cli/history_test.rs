//! The command log (Go: internal/cli/history_test.go).

use std::time::SystemTime;

use agent_store::{CommandFilter, CommandRecord};

use super::exit::ExitError;
use super::history::{self, record_command};
use super::root::{Ctx, SharedBuf, execute_ctx};
use super::testenv::{TestEnv, temp_dir, test_config};

fn commands(env: &TestEnv) -> Vec<CommandRecord> {
    env.store()
        .list_commands(&CommandFilter::default())
        .unwrap()
}

fn words(s: &[&str]) -> Vec<String> {
    s.iter().map(|w| w.to_string()).collect()
}

#[test]
fn record_command_test() {
    let mut env = TestEnv::new();
    let mut vars = agent_termd::testing::EnvGuard::lock();
    vars.set("AGENT_NAME", "lead");
    let long = "x".repeat(400);
    let run_err = anyhow::Error::new(ExitError::new(2, anyhow::anyhow!("timed out\nmore")));
    env.ctx.path = "send".to_string();
    record_command(
        &env.ctx,
        &words(&["send", "helper", &long]),
        SystemTime::now(),
        Some(&run_err),
    );
    drop(vars);

    let recs = commands(&env);
    assert_eq!(recs.len(), 1, "recorded {} commands, want 1", recs.len());
    let r = &recs[0];
    assert!(
        r.agent == "lead"
            && r.host == "local"
            && r.exit_code == 2
            && r.error == "timed out"
            && !r.build.is_empty()
            && !r.cwd.is_empty(),
        "recorded {r:?}"
    );
    let want = format!("{}…[+100 bytes]", "x".repeat(300));
    assert!(
        r.args.len() == 3 && r.args[2] == want,
        "args = {:?}, want the long one capped",
        r.args
    );
}

#[test]
fn record_command_skips_hooks_and_the_bus_daemon() {
    let env = TestEnv::new();
    // Through whole lines, so report's --hook is parsed as the run sees it.
    // How each one ends isn't this test's: only whether it is recorded.
    for line in [
        &["report", "--hook", "--as", "x"][..],
        &["bus", "run"],
        &["hook"],
        &["report", "idle"],
    ] {
        let mut ctx = Ctx::new(SharedBuf::default().writer(), SharedBuf::default().writer());
        ctx.base_cfg = Some(env.cfg.clone());
        let _ = execute_ctx(&mut ctx, &words(line));
    }
    let recs = commands(&env);
    assert!(
        recs.len() == 1 && recs[0].args == ["report", "idle"],
        "recorded {recs:?}, want only the plain report"
    );
    assert!(!history::recorded("bus run", false));
    assert!(!history::recorded("report", true));
    assert!(history::recorded("report", false));
}

// Help, and commands that never asked for the store, never opened it.
#[test]
fn record_command_opens_the_store_itself() {
    let env = TestEnv::new();
    let mut ctx = Ctx::new(SharedBuf::default().writer(), SharedBuf::default().writer());
    ctx.base_cfg = Some(env.cfg.clone());
    execute_ctx(&mut ctx, &words(&["help", "wait"])).unwrap();
    let recs = commands(&env);
    assert!(
        recs.len() == 1 && recs[0].args == ["help", "wait"],
        "recorded {recs:?}, want help"
    );

    // A database that can't be opened: nothing recorded, nothing said.
    let missing = temp_dir("agent-cli-");
    let (out, err) = (SharedBuf::default(), SharedBuf::default());
    let mut ctx = Ctx::new(out.writer(), err.writer());
    ctx.base_cfg = Some(test_config(&missing.path().join("missing")));
    ctx.path = "fleet".to_string();
    record_command(&ctx, &words(&["fleet"]), SystemTime::now(), None);
    assert_eq!(out.contents() + &err.contents(), "");
    assert!(!missing.path().join("missing").exists());
}

// Setup opens the store for every command but help and version, as Go's
// does, even one that needs none (`bus ops`): a fresh install's first
// commands then have a database to be recorded in (review 5, finding 5).
#[test]
fn setup_opens_the_store() {
    let dir = temp_dir("agent-cli-");
    let cfg = test_config(&dir.path().join("data"));
    let mut ctx = Ctx::new(SharedBuf::default().writer(), SharedBuf::default().writer());
    ctx.base_cfg = Some(cfg.clone());
    let cmd = super::root::command("bus ops");
    ctx.setup(&cmd).unwrap();
    assert_eq!(ctx.cfg().host, "local");
    assert!(ctx.opened_store().is_some(), "setup opened no store");
    assert!(
        std::path::Path::new(&cfg.database_path).exists(),
        "setup created no database"
    );
}

// A fresh install's first commands go in the command log, whatever they
// are: hooks, statuses, one for another host that fails (Go records all
// three; the store used to be opened only by commands that read it).
#[test]
fn fresh_install_records_its_first_commands() {
    let dir = temp_dir("agent-cli-");
    let cfg = test_config(&dir.path().join("data"));
    assert!(!dir.path().join("data").exists());
    for line in [
        &["bus", "ops"][..],
        &[
            "hooks",
            "status",
            "--settings",
            "/nonexistent/settings.json",
        ],
        &["status", "worker@hub"],
    ] {
        let mut ctx = Ctx::new(SharedBuf::default().writer(), SharedBuf::default().writer());
        ctx.base_cfg = Some(cfg.clone());
        ctx.set_bus_connect(|| Err(agent_bus::ErrNoBus.into()));
        let _ = execute_ctx(&mut ctx, &words(line));
    }
    let store = agent_store::Store::open(&cfg.database_path).expect("the data dir setup made");
    let recs = store.list_commands(&CommandFilter::default()).unwrap();
    // Newest first.
    let args: Vec<Vec<String>> = recs.iter().map(|r| r.args.clone()).collect();
    assert_eq!(
        args,
        vec![
            words(&["status", "worker@hub"]),
            words(&[
                "hooks",
                "status",
                "--settings",
                "/nonexistent/settings.json"
            ]),
            words(&["bus", "ops"]),
        ],
        "recorded {recs:?}"
    );
    assert_eq!(recs[0].exit_code, 1, "status worker@hub failed: {recs:?}");
}

// A data dir under a file fails every command in setup, as Go's EnsureDirs
// does, the ones that read nothing there included (hooks status, a command
// for another host).
#[test]
fn a_bad_data_dir_fails_every_command() {
    let dir = temp_dir("agent-cli-");
    let file = dir.path().join("not_a_dir");
    std::fs::write(&file, "x").unwrap();
    let cfg = test_config(&file.join("data"));
    for line in [
        &[
            "hooks",
            "status",
            "--settings",
            "/nonexistent/settings.json",
        ][..],
        &["status", "w@hub"],
        &["bus", "ops"],
    ] {
        let mut ctx = Ctx::new(SharedBuf::default().writer(), SharedBuf::default().writer());
        ctx.base_cfg = Some(cfg.clone());
        ctx.set_bus_connect(|| Err(agent_bus::ErrNoBus.into()));
        let err = format!(
            "{:#}",
            execute_ctx(&mut ctx, &words(line)).expect_err("bad data dir")
        );
        assert!(
            err.starts_with("creating directories: ") && err.ends_with("not a directory"),
            "{line:?}: err = {err}"
        );
    }
}

#[test]
fn wait_timeout_returns_exit_code() {
    let env = TestEnv::new();
    env.no_bus();
    // No termd to ask: an agent is gone only if termd says its session is.
    env.ctx
        .set_termd(std::sync::Arc::new(super::testenv::NoTerm));
    env.store()
        .create_agent(&agent_store::Agent {
            name: "worker".into(),
            session_name: "rpc-cli-worker".into(),
            backend: "claude".into(),
            created_at: agent_store::Time::now(),
            ..Default::default()
        })
        .unwrap();
    env.service()
        .report(
            "worker",
            agent_service::StatusReport {
                status: agent_service::AGENT_STATUS_WAITING,
                detail: "permission: Bash: ls".into(),
                tool: "Bash".into(),
                ..Default::default()
            },
        )
        .unwrap();
    let err = super::wait::run(
        &env.ctx,
        &super::wait::Args {
            any: false,
            follow: false,
            for_: "idle".to_string(),
            interval: std::time::Duration::from_millis(5),
            json: false,
            next: false,
            store: String::new(),
            task: Vec::new(),
            timeout: std::time::Duration::from_millis(100),
            args: words(&["worker"]),
        },
    )
    .unwrap_err();
    assert_eq!(
        super::exit::exit_code(&err),
        super::wait::WAIT_TIMEOUT_EXIT_CODE,
        "err = {err:#}"
    );
    assert_eq!(
        format!("{err:#}"),
        "timed out after 100ms waiting for worker to be idle (last status: waiting)"
    );
}
