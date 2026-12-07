//! Integration tests for Phase 2c (`docs/TASKS.md` sections 8.4–8.5):
//! - `agent spawn --task-id <id>` artifact registration and brief-on-spawn (`instructions.md`),
//!   locally and over the bus (`SpawnRequest.task_item`)
//! - failed spawns register zero artifacts
//! - unreachable task store lets spawn succeed with a one-line briefing note
//! - `agent revive` re-brief appends non-terminal tasks (including `in_progress` held across
//!   `ended (gone)`) and decisions answered while stopped; `--no-brief` skips it
//! - `agent task artifacts --landed --uncleaned [--host H] [--source S] [--kind K] [--json]`
//! - `agent cleanup NAME` marks matching `agent` artifacts cleaned in one best-effort store call
//!   (locally, over the bus, and without failing when the store is down).

use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use agent_backend::EndReason;
use agent_bus::{
    DaemonConfig, Handler, OP_SPAWN, OP_TASKS, SpawnTaskStatus, TaskAction, TaskArtifact,
    TaskArtifactKind, TaskReply, TaskRequest, start_daemon, subject_serves,
};
use agent_service::{
    AGENT_STATUS_ENDED, BRIEF_DATA_CLOSE, BRIEF_DATA_OPEN, RpcExtras, SpawnRegisterOutput,
    StatusReport, new_rpc_handler, new_rpc_handler_with,
};
use agent_store::task_items::{DecisionAnswerUpdate, NewDecision, NewTaskArtifact, NewTaskItem};
use agent_store::{Agent, StateEntry, Time};

use super::bus_identity::{BusSettings, save_bus_settings};
use super::friction_links::friction_links_test::NoTerm;
use super::remote_ops::bus_handler;
use super::resume_all_test::gone_agent;
use super::revive;
use super::root::{Ctx, SharedBuf, execute_ctx};
use super::spawn_continue_test::{claude_transcript, setup_continue};
use super::testenv::{TestEnv, busd_binary, temp_dir, test_config};

const HOUR: Duration = Duration::from_secs(3600);

fn words(a: &[&str]) -> Vec<String> {
    a.iter().map(|s| s.to_string()).collect()
}

fn enable_local_task_store(ctx: &Ctx) {
    std::fs::create_dir_all(ctx.cfg().bus_dir()).unwrap();
    save_bus_settings(
        ctx,
        &BusSettings {
            listen: "127.0.0.1:7422".into(),
            remote_ops: agent_bus::DEFAULT_REMOTE_OPS
                .iter()
                .map(|s| s.to_string())
                .collect(),
            task_store: None,
            non_agent_namespaces: None,
        },
    )
    .unwrap();
}

fn run_git(dir: &Path, args: &[&str]) -> String {
    let out = Command::new("git")
        .arg("-C")
        .arg(dir)
        .args(args)
        .env("GIT_AUTHOR_NAME", "Test")
        .env("GIT_AUTHOR_EMAIL", "test@example.invalid")
        .env("GIT_COMMITTER_NAME", "Test")
        .env("GIT_COMMITTER_EMAIL", "test@example.invalid")
        .output()
        .expect("git");
    assert!(
        out.status.success(),
        "git {} failed: stdout={} stderr={}",
        args.join(" "),
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8_lossy(&out.stdout).trim().to_string()
}

fn init_checkout(line: &str) -> (tempfile::TempDir, PathBuf, String) {
    let root = temp_dir("agent-task-brief-git-");
    let work = root.path().join("demo");
    std::fs::create_dir_all(&work).unwrap();
    run_git(&work, &["init", "-b", line]);
    std::fs::write(work.join("README.md"), "hello\n").unwrap();
    run_git(&work, &["add", "README.md"]);
    run_git(&work, &["commit", "-m", "initial revision"]);
    let sha = run_git(&work, &["rev-parse", "HEAD"]);
    (root, work, sha)
}

/// Creates a bare remote (`origin`) with default line `default_line`, a main
/// checkout on `default_line`, and a linked secondary worktree on `wt_line`.
fn init_repo_with_worktree(
    default_line: &str,
    wt_line: &str,
) -> (tempfile::TempDir, PathBuf, PathBuf, String) {
    let root = temp_dir("agent-task-brief-wt-");
    let bare = root.path().join("origin.git");
    let main_work = root.path().join("demo-main");
    let sec_work = root.path().join("demo-wt");
    std::fs::create_dir_all(&bare).unwrap();
    std::fs::create_dir_all(&main_work).unwrap();
    run_git(&bare, &["init", "--bare", "-b", default_line]);
    run_git(&main_work, &["init", "-b", default_line]);
    run_git(
        &main_work,
        &["remote", "add", "origin", bare.to_str().unwrap()],
    );
    std::fs::write(main_work.join("README.md"), "hello\n").unwrap();
    run_git(&main_work, &["add", "README.md"]);
    run_git(&main_work, &["commit", "-m", "initial revision"]);
    run_git(&main_work, &["push", "-u", "origin", default_line]);
    run_git(&main_work, &["remote", "set-head", "origin", default_line]);
    run_git(
        &main_work,
        &[
            "worktree",
            "add",
            "-b",
            wt_line,
            sec_work.to_str().unwrap(),
            default_line,
        ],
    );
    let sha = run_git(&sec_work, &["rev-parse", "HEAD"]);
    (root, main_work, sec_work, sha)
}

fn assert_neutral_assigned_work(doc: &str) {
    let start = doc
        .find("## Assigned work")
        .unwrap_or_else(|| panic!("missing ## Assigned work in:\n{doc}"));
    // The block runs to the next heading (the core text follows it in a
    // briefing) or the end.
    let rest = &doc[start..];
    let end = rest[1..].find("\n#").map_or(rest.len(), |i| i + 1);
    let section = &rest[..end];
    let lower = section.to_ascii_lowercase();
    for forbidden in ["git", "commit", "branch", "worktree", "repo"] {
        assert!(
            !lower.contains(forbidden),
            "forbidden VCS word {forbidden:?} in Assigned work section:\n{section}"
        );
    }
}

fn read_instructions(env: &TestEnv, agent_name: &str) -> String {
    let path = PathBuf::from(env.ctx.cfg().agent_dir(agent_name)).join("instructions.md");
    std::fs::read_to_string(&path).unwrap_or_else(|e| panic!("reading {}: {e}", path.display()))
}

/// Sets caller identity env vars hermetically on a private `TestEnv` so
/// inherited `AGENT_NAME`, `AI_AGENT`, or `CLAUDECODE` never leak into a test.
fn set_caller_env(env: &mut TestEnv, agent_name: &str) {
    env.set_env("AGENT_NAME", agent_name);
    env.set_env("AI_AGENT", "");
    env.set_env("CLAUDECODE", "");
}

/// Acquires the process env lock and sets caller identity env vars hermetically
/// for tests that do not hold a private `TestEnv`.
fn lock_caller_env(agent_name: &str) -> agent_termd::testing::EnvGuard {
    let mut vars = agent_termd::testing::EnvGuard::lock();
    if agent_name.is_empty() {
        vars.remove("AGENT_NAME");
    } else {
        vars.set("AGENT_NAME", agent_name);
    }
    vars.remove("AI_AGENT");
    vars.remove("CLAUDECODE");
    vars
}

#[test]
fn spawn_with_task_id_registers_artifacts_and_writes_assigned_work_briefing() {
    crate::require_termd!();
    let mut env = TestEnv::setup_cli_private();
    env.change_cfg(|c| c.host = "hub".into());
    env.no_bus();
    enable_local_task_store(&env.ctx);
    set_caller_env(&mut env, "lead");

    let (_git_root, main_work, sec_work, head_sha) = init_repo_with_worktree("main", "feat-brief");
    let main_str = std::fs::canonicalize(&main_work)
        .unwrap()
        .to_string_lossy()
        .into_owned();
    let sec_canon = std::fs::canonicalize(&sec_work).unwrap();
    let work_str = sec_canon.to_string_lossy().into_owned();
    let sec_sub = sec_canon.join("subdir");
    std::fs::create_dir_all(&sec_sub).unwrap();
    let sec_sub_str = sec_sub.to_string_lossy().into_owned();

    // Parent task + primary task with head ref, answered verbatim decision, and open decision.
    let parent = env
        .store()
        .create_task_item(
            "hub",
            &NewTaskItem {
                title: "Phase 2 umbrella".into(),
                source: "demo".into(),
                created_by: "lead@hub".into(),
                ..Default::default()
            },
        )
        .unwrap();
    let primary = env
        .store()
        .create_task_item(
            "hub",
            &NewTaskItem {
                title: "Wire spawn briefing".into(),
                parent_id: parent.id.clone(),
                source: "demo".into(),
                created_by: "lead@hub".into(),
                ..Default::default()
            },
        )
        .unwrap();
    env.store()
        .mutate_task_item(&primary.id, None, |m| {
            m.attach_ref(&agent_store::task_items::NewTaskRef {
                source: "demo".into(),
                line: "feat-brief".into(),
                revision: head_sha.clone(),
                subject: "initial revision".into(),
                published: false,
                source_url: String::new(),
                verified_on: "hub".into(),
            })?;
            Ok(())
        })
        .unwrap();
    let d_ans = env
        .store()
        .create_decision(
            "hub",
            &NewDecision {
                item_id: primary.id.clone(),
                kind: "design".into(),
                blocking: false,
                question: "Keep wording neutral?".into(),
                question_sha256: "aa".into(),
                needs: "relay".into(),
                asked_by: "lead@hub".into(),
                ..Default::default()
            },
        )
        .unwrap();
    env.store()
        .answer_decision(
            &d_ans.id,
            &DecisionAnswerUpdate {
                answer_verbatim: "Yes, always say revision and line.".into(),
                chosen_option: "A".into(),
                answered_by: "person@hub".into(),
                answered_host: "hub".into(),
                proof_kind: "cli_unverified_person".into(),
                ..Default::default()
            },
        )
        .unwrap();
    let d_open = env
        .store()
        .create_decision(
            "hub",
            &NewDecision {
                item_id: primary.id.clone(),
                kind: "design".into(),
                blocking: true,
                question: "Emit event on cleanup?".into(),
                question_sha256: "bb".into(),
                needs: "relay".into(),
                asked_by: "lead@hub".into(),
                recommendation: "Yes".into(),
                ..Default::default()
            },
        )
        .unwrap();

    // Owned blocked task (should appear in brief-worker's spawn briefing).
    let owned_blocked = env
        .store()
        .create_task_item(
            "hub",
            &NewTaskItem {
                title: "Follow-up task".into(),
                owner: "brief-worker@hub".into(),
                source: "demo".into(),
                created_by: "lead@hub".into(),
                ..Default::default()
            },
        )
        .unwrap();
    env.store()
        .mutate_task_item(&owned_blocked.id, None, |m| {
            m.item.state = "blocked".into();
            m.item.blocked_reason = "waiting on choice".into();
            Ok(())
        })
        .unwrap();

    // Owned landed task (must NOT appear in spawn's active-owned list).
    let owned_landed = env
        .store()
        .create_task_item(
            "hub",
            &NewTaskItem {
                title: "Already shipped task".into(),
                owner: "brief-worker@hub".into(),
                source: "demo".into(),
                created_by: "lead@hub".into(),
                ..Default::default()
            },
        )
        .unwrap();
    env.store()
        .mutate_task_item(&owned_landed.id, None, |m| {
            m.item.state = "landed".into();
            Ok(())
        })
        .unwrap();

    // 1. Spawn inside a subdirectory of a secondary checkout on a named non-default line.
    let (out, res) = env.run(&[
        "spawn",
        "brief-worker",
        "--backend",
        "claude",
        "--task-id",
        &primary.id,
        "--cwd",
        &sec_sub_str,
    ]);
    res.unwrap_or_else(|e| panic!("spawn brief-worker failed: {e:#}\n{out}"));
    assert!(
        out.contains(&format!(
            "Linked to task {} (registered artifacts: agent, checkout, line)",
            primary.id
        )),
        "spawn stdout missing task link:\n{out}"
    );

    let instr = read_instructions(&env, "brief-worker");
    let short_rev = &head_sha[..12];
    for want in [
        "## Assigned work",
        "agent task update <id>",
        "replaces status messages",
        BRIEF_DATA_OPEN,
        BRIEF_DATA_CLOSE,
        &format!("**{}** [open]: \"Wire spawn briefing\"", primary.id),
        &format!("parent: {}", parent.id),
        &format!("source: \"demo\", line: \"feat-brief\", revision: {short_rev}"),
        &d_ans.id,
        "Yes, always say revision and line.",
        &d_open.id,
        "Emit event on cleanup?",
        &format!("**{}** [blocked]: \"Follow-up task\"", owned_blocked.id),
        "blocked: \"waiting on choice\"",
    ] {
        assert!(
            instr.contains(want),
            "instructions.md lacks {want:?}:\n{instr}"
        );
    }
    assert!(
        !instr.contains(&owned_landed.id),
        "landed task should not appear in spawn briefing:\n{instr}"
    );
    assert_neutral_assigned_work(&instr);

    let (art_json, res) = env.run(&["task", "artifacts", &primary.id, "--json"]);
    res.unwrap();
    let arts: Vec<TaskArtifact> = serde_json::from_str(&art_json).unwrap();
    assert_eq!(arts.len(), 3, "expected agent + checkout + line: {arts:?}");
    assert!(arts.iter().any(|a| {
        a.kind == TaskArtifactKind::Agent && a.host == "hub" && a.ref_value == "brief-worker@hub"
    }));
    assert!(arts.iter().any(|a| {
        a.kind == TaskArtifactKind::Checkout && a.host == "hub" && a.ref_value == work_str
    }));
    assert!(arts.iter().any(|a| {
        a.kind == TaskArtifactKind::Line && a.host == "hub" && a.ref_value == "feat-brief"
    }));

    // 2. Main checkout (on default line OR on a feature line) NEVER registers checkout or line.
    let main_task = env
        .store()
        .create_task_item(
            "hub",
            &NewTaskItem {
                title: "Main checkout task".into(),
                created_by: "lead@hub".into(),
                ..Default::default()
            },
        )
        .unwrap();
    let (_, res) = env.run(&[
        "spawn",
        "main-default-worker",
        "--backend",
        "claude",
        "--task-id",
        &main_task.id,
        "--cwd",
        &main_str,
    ]);
    res.unwrap();
    run_git(&main_work, &["checkout", "-b", "feat-on-main-checkout"]);
    let (_, res) = env.run(&[
        "spawn",
        "main-feat-worker",
        "--backend",
        "claude",
        "--task-id",
        &main_task.id,
        "--cwd",
        &main_str,
    ]);
    res.unwrap();
    let (main_json, res) = env.run(&["task", "artifacts", &main_task.id, "--json"]);
    res.unwrap();
    let main_arts: Vec<TaskArtifact> = serde_json::from_str(&main_json).unwrap();
    assert_eq!(
        main_arts.len(),
        2,
        "main checkout must register agent only (never checkout or line): {main_arts:?}"
    );
    assert!(main_arts.iter().all(|a| a.kind == TaskArtifactKind::Agent));

    // 3. Secondary worktree on the source's default published line (custom `origin/trunk`)
    // registers agent + checkout, NEVER the default published line.
    let (_trunk_root, trunk_main, trunk_sec, _) = init_repo_with_worktree("trunk", "temp-line");
    run_git(&trunk_main, &["checkout", "-b", "other-main-line"]);
    run_git(&trunk_sec, &["checkout", "trunk"]);
    let trunk_sec_str = std::fs::canonicalize(&trunk_sec)
        .unwrap()
        .to_string_lossy()
        .into_owned();
    let default_line_task = env
        .store()
        .create_task_item(
            "hub",
            &NewTaskItem {
                title: "Secondary on default published line".into(),
                created_by: "lead@hub".into(),
                ..Default::default()
            },
        )
        .unwrap();
    let (_, res) = env.run(&[
        "spawn",
        "trunk-worker",
        "--backend",
        "claude",
        "--task-id",
        &default_line_task.id,
        "--cwd",
        &trunk_sec_str,
    ]);
    res.unwrap();
    let (trunk_json, res) = env.run(&["task", "artifacts", &default_line_task.id, "--json"]);
    res.unwrap();
    let trunk_arts: Vec<TaskArtifact> = serde_json::from_str(&trunk_json).unwrap();
    assert_eq!(
        trunk_arts.len(),
        2,
        "secondary worktree on default published line must register agent + checkout only: {trunk_arts:?}"
    );
    assert!(trunk_arts.iter().any(|a| a.kind == TaskArtifactKind::Agent));
    assert!(
        trunk_arts
            .iter()
            .any(|a| a.kind == TaskArtifactKind::Checkout && a.ref_value == trunk_sec_str)
    );
    assert!(!trunk_arts.iter().any(|a| a.kind == TaskArtifactKind::Line));

    // 4. Secondary worktree on detached HEAD registers agent + checkout, no line.
    let (_det_root, _det_main, det_work, det_sha) = init_repo_with_worktree("main", "det-line");
    run_git(&det_work, &["checkout", "--detach", &det_sha]);
    let det_canon = std::fs::canonicalize(&det_work)
        .unwrap()
        .to_string_lossy()
        .into_owned();
    let detached_task = env
        .store()
        .create_task_item(
            "hub",
            &NewTaskItem {
                title: "Detached checkout task".into(),
                created_by: "lead@hub".into(),
                ..Default::default()
            },
        )
        .unwrap();
    let (_, res) = env.run(&[
        "spawn",
        "det-worker",
        "--backend",
        "claude",
        "--task-id",
        &detached_task.id,
        "--cwd",
        &det_canon,
    ]);
    res.unwrap();
    let (det_json, res) = env.run(&["task", "artifacts", &detached_task.id, "--json"]);
    res.unwrap();
    let det_arts: Vec<TaskArtifact> = serde_json::from_str(&det_json).unwrap();
    assert_eq!(
        det_arts.len(),
        2,
        "detached HEAD must not add line: {det_arts:?}"
    );
    assert!(det_arts.iter().any(|a| a.kind == TaskArtifactKind::Agent));
    assert!(
        det_arts
            .iter()
            .any(|a| a.kind == TaskArtifactKind::Checkout && a.ref_value == det_canon)
    );
    assert!(!det_arts.iter().any(|a| a.kind == TaskArtifactKind::Line));

    // 5. Plain non-checkout directory registers only the agent artifact.
    let plain_dir = temp_dir("agent-plain-cwd-");
    let plain_str = plain_dir.path().to_string_lossy().into_owned();
    let plain_task = env
        .store()
        .create_task_item(
            "hub",
            &NewTaskItem {
                title: "Plain dir task".into(),
                created_by: "lead@hub".into(),
                ..Default::default()
            },
        )
        .unwrap();
    let (_, res) = env.run(&[
        "spawn",
        "plain-worker",
        "--backend",
        "claude",
        "--task-id",
        &plain_task.id,
        "--cwd",
        &plain_str,
    ]);
    res.unwrap();
    let (plain_json, res) = env.run(&["task", "artifacts", &plain_task.id, "--json"]);
    res.unwrap();
    let plain_arts: Vec<TaskArtifact> = serde_json::from_str(&plain_json).unwrap();
    assert_eq!(
        plain_arts.len(),
        1,
        "plain dir must register agent only: {plain_arts:?}"
    );
    assert_eq!(plain_arts[0].kind, TaskArtifactKind::Agent);
    assert_eq!(plain_arts[0].ref_value, "plain-worker@hub");
}

#[test]
fn remote_spawn_with_task_id_carries_task_item_briefs_and_registers_over_bus() {
    crate::require_termd!();
    let Some(busd) = busd_binary() else {
        eprintln!("skipping remote spawn bus test: no agent-busd binary");
        return;
    };

    // Leaf host (`laptop`) owns the private termd + stand-in CLIs where the agent spawns.
    let mut leaf_env = TestEnv::setup_cli_private();
    leaf_env.change_cfg(|c| c.host = "laptop".into());
    set_caller_env(&mut leaf_env, "lead");

    // Hub host (`hub`) holds the task store (uses NoTerm, serves OP_TASKS + serves/tasks).
    let hub_root = super::testenv::socket_temp_dir("thb-", "data/bus/bus.sock");
    let mut hub_cfg = test_config(&hub_root.path().join("data"));
    hub_cfg.host = "hub".into();
    hub_cfg.ensure_dirs().unwrap();
    let (hub_out, hub_err) = (SharedBuf::default(), SharedBuf::default());
    let mut hub_ctx = Ctx::new(hub_out.writer(), hub_err.writer());
    hub_ctx.base_cfg = Some(hub_cfg.clone());
    hub_ctx.set_cfg(hub_cfg.clone());
    hub_ctx.set_termd(Arc::new(NoTerm));
    hub_ctx.set_caller_chain(|| Ok(Vec::new()));
    enable_local_task_store(&hub_ctx);

    // Link hub <-> laptop over real Zenoh TLS bus daemons.
    let hub_id = agent_bus::init_identity(hub_cfg.bus_dir(), "hub").unwrap();
    let leaf_id = agent_bus::init_identity(leaf_env.ctx.cfg().bus_dir(), "laptop").unwrap();
    agent_bus::trust_peer(hub_cfg.bus_dir(), leaf_id.public_bundle("")).unwrap();

    let hub_d = start_daemon(DaemonConfig {
        dir: hub_cfg.bus_dir().into(),
        host: "hub".into(),
        leaf_listen: "127.0.0.1:-1".into(),
        remote_ops: Some(
            agent_bus::DEFAULT_REMOTE_OPS
                .iter()
                .map(|s| s.to_string())
                .collect(),
        ),
        busd_path: Some(busd.clone()),
    })
    .expect("hub daemon");
    let hub_url = format!("tls://{}", hub_d.leaf_addr());
    agent_bus::trust_peer(leaf_env.ctx.cfg().bus_dir(), hub_id.public_bundle(&hub_url)).unwrap();

    let _leaf_d = start_daemon(DaemonConfig {
        dir: leaf_env.ctx.cfg().bus_dir().into(),
        host: "laptop".into(),
        leaf_listen: String::new(),
        remote_ops: Some(
            agent_bus::DEFAULT_REMOTE_OPS
                .iter()
                .map(|s| s.to_string())
                .collect(),
        ),
        busd_path: Some(busd),
    })
    .expect("leaf daemon");

    agent_base::await_::until("laptop linked to hub", || {
        let n = hub_d.linked_peers();
        (format!("{n} peers"), n == 1)
    });

    let hub_bus_dir = hub_cfg.bus_dir().to_string();
    let leaf_bus_dir = leaf_env.ctx.cfg().bus_dir().to_string();
    let hub_dir_for_ctx = hub_bus_dir.clone();
    hub_ctx.set_bus_connect(move || agent_bus::connect_local(&hub_dir_for_ctx, "hub"));
    let leaf_dir_for_ctx = leaf_bus_dir.clone();
    leaf_env
        .ctx
        .set_bus_connect(move || agent_bus::connect_local(&leaf_dir_for_ctx, "laptop"));

    let hub_conn = agent_bus::connect_local(&hub_bus_dir, "hub").unwrap();
    let leaf_conn = agent_bus::connect_local(&leaf_bus_dir, "laptop").unwrap();

    // Serve OP_TASKS on hub + advertise serves/tasks.
    let hub_handler = Arc::new(new_rpc_handler(Arc::clone(hub_ctx.service().unwrap())));
    let _hub_rpc = agent_bus::serve_rpc(&hub_conn, "hub", hub_handler, &[OP_TASKS]).unwrap();
    let mut live_sub = leaf_conn
        .follow_alive(&subject_serves("*", OP_TASKS))
        .unwrap();
    let _serves = hub_conn
        .declare_alive(&subject_serves("hub", OP_TASKS))
        .unwrap();
    hub_conn.flush().unwrap();
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        let rem = deadline.saturating_duration_since(Instant::now());
        assert!(!rem.is_zero(), "serves/tasks did not cross link");
        let msg = live_sub.next_msg(rem).unwrap();
        if !msg.is_delete() && msg.subject == subject_serves("hub", OP_TASKS) {
            break;
        }
    }

    // Serve OP_SPAWN on laptop via real bus_handler (wires spawn_brief + spawn_register).
    let leaf_handler = Arc::new(bus_handler(&leaf_env.ctx).unwrap());
    let _leaf_rpc = agent_bus::serve_rpc(&leaf_conn, "laptop", leaf_handler, &[OP_SPAWN]).unwrap();
    leaf_conn.flush().unwrap();

    // Seed tasks in hub's store, using a secondary worktree on laptop.
    let (_wt_root, _wt_main, wt, wt_sha) = init_repo_with_worktree("main", "laptop-line");
    let wt_canon = std::fs::canonicalize(&wt)
        .unwrap()
        .to_string_lossy()
        .into_owned();
    let hub_store = hub_ctx.store().unwrap();
    let t_primary = hub_store
        .create_task_item(
            "hub",
            &NewTaskItem {
                title: "Remote build work".into(),
                source: "demo".into(),
                created_by: "lead@hub".into(),
                ..Default::default()
            },
        )
        .unwrap();
    hub_store
        .mutate_task_item(&t_primary.id, None, |m| {
            m.attach_ref(&agent_store::task_items::NewTaskRef {
                source: "demo".into(),
                line: "laptop-line".into(),
                revision: wt_sha.clone(),
                subject: "initial revision".into(),
                published: false,
                source_url: String::new(),
                verified_on: "hub".into(),
            })?;
            Ok(())
        })
        .unwrap();
    let d1 = hub_store
        .create_decision(
            "hub",
            &NewDecision {
                item_id: t_primary.id.clone(),
                kind: "design".into(),
                blocking: false,
                question: "Run on laptop?".into(),
                question_sha256: "cc".into(),
                needs: "relay".into(),
                asked_by: "lead@hub".into(),
                ..Default::default()
            },
        )
        .unwrap();
    hub_store
        .answer_decision(
            &d1.id,
            &DecisionAnswerUpdate {
                answer_verbatim: "Yes, build on laptop.".into(),
                answered_by: "person@hub".into(),
                answered_host: "hub".into(),
                proof_kind: "cli_unverified_person".into(),
                ..Default::default()
            },
        )
        .unwrap();
    let t_owned = hub_store
        .create_task_item(
            "hub",
            &NewTaskItem {
                title: "Pre-assigned laptop item".into(),
                owner: "remote-worker@laptop".into(),
                source: "demo".into(),
                created_by: "lead@hub".into(),
                ..Default::default()
            },
        )
        .unwrap();

    // Run `agent spawn remote-worker@laptop --backend agy --task-id <t_primary> --cwd <wt>` from hub.
    let run_hub = |args: &[&str]| -> anyhow::Result<String> {
        let (out, err) = (SharedBuf::default(), SharedBuf::default());
        let mut ctx = Ctx::new(out.writer(), err.writer());
        ctx.base_cfg = Some(hub_cfg.clone());
        ctx.set_termd(Arc::new(NoTerm));
        ctx.set_caller_chain(|| Ok(Vec::new()));
        let dir = hub_bus_dir.clone();
        ctx.set_bus_connect(move || agent_bus::connect_local(&dir, "hub"));
        execute_ctx(&mut ctx, &words(args))?;
        Ok(out.contents())
    };

    let spawn_out = run_hub(&[
        "spawn",
        "remote-worker@laptop",
        "--backend",
        "agy",
        "--task-id",
        &t_primary.id,
        "--cwd",
        &wt_canon,
    ])
    .unwrap();
    assert!(
        spawn_out.contains(&format!(
            "Linked to task {} (registered artifacts: agent, checkout, line)",
            t_primary.id
        )),
        "remote spawn stdout:\n{spawn_out}"
    );

    // Inspect instructions.md written on laptop.
    let instr = read_instructions(&leaf_env, "remote-worker");
    for want in [
        "## Assigned work",
        BRIEF_DATA_OPEN,
        BRIEF_DATA_CLOSE,
        &format!("**{}** [open]: \"Remote build work\"", t_primary.id),
        &format!("line: \"laptop-line\", revision: {}", &wt_sha[..12]),
        "Yes, build on laptop.",
        &format!("**{}** [open]: \"Pre-assigned laptop item\"", t_owned.id),
    ] {
        assert!(
            instr.contains(want),
            "remote instructions.md lacks {want:?}:\n{instr}"
        );
    }
    assert_neutral_assigned_work(&instr);

    // Inspect artifacts recorded in hub's store over the bus from laptop.
    // Provenance must record the vouched requester (`lead@hub`), not the newly spawned agent.
    let art_json = run_hub(&["task", "artifacts", &t_primary.id, "--json"]).unwrap();
    let arts: Vec<TaskArtifact> = serde_json::from_str(&art_json).unwrap();
    assert_eq!(arts.len(), 3, "remote artifacts: {arts:?}");
    assert!(
        arts.iter().all(|a| a.created_by == "lead@hub"),
        "remote spawn artifacts must record vouched requester lead@hub, got: {arts:?}"
    );
    assert!(arts.iter().any(|a| {
        a.kind == TaskArtifactKind::Agent
            && a.host == "laptop"
            && a.ref_value == "remote-worker@laptop"
    }));
    assert!(arts.iter().any(|a| {
        a.kind == TaskArtifactKind::Checkout && a.host == "laptop" && a.ref_value == wt_canon
    }));
    assert!(arts.iter().any(|a| {
        a.kind == TaskArtifactKind::Line && a.host == "laptop" && a.ref_value == "laptop-line"
    }));

    // Person-initiated remote spawn records `created_by = "person@hub"`.
    leaf_env.set_env("AGENT_NAME", "");
    let plain_cwd = temp_dir("agent-remote-person-");
    let plain_cwd_str = plain_cwd.path().to_string_lossy().into_owned();
    let person_task = hub_store
        .create_task_item(
            "hub",
            &NewTaskItem {
                title: "Person remote spawn task".into(),
                created_by: "lead@hub".into(),
                ..Default::default()
            },
        )
        .unwrap();
    run_hub(&[
        "spawn",
        "person-worker@laptop",
        "--backend",
        "agy",
        "--task-id",
        &person_task.id,
        "--cwd",
        &plain_cwd_str,
    ])
    .unwrap();
    let person_arts: Vec<TaskArtifact> =
        serde_json::from_str(&run_hub(&["task", "artifacts", &person_task.id, "--json"]).unwrap())
            .unwrap();
    assert_eq!(person_arts.len(), 1);
    assert_eq!(person_arts[0].created_by, "person@hub");
    leaf_env.set_env("AGENT_NAME", "lead");

    // Failed remote spawns (duplicate agent name or missing task-id) register nothing new.
    let dup_err = run_hub(&[
        "spawn",
        "remote-worker@laptop",
        "--backend",
        "agy",
        "--task-id",
        &t_owned.id,
        "--cwd",
        &wt_canon,
    ])
    .unwrap_err();
    assert!(
        format!("{dup_err:#}").contains("already exists"),
        "dup remote err = {dup_err:#}"
    );
    let missing_err = run_hub(&[
        "spawn",
        "never-born@laptop",
        "--backend",
        "agy",
        "--task-id",
        "hub-t999",
        "--cwd",
        &wt_canon,
    ])
    .unwrap_err();
    assert!(
        format!("{missing_err:#}").contains("not found"),
        "missing task remote err = {missing_err:#}"
    );
    assert!(
        leaf_env.store().get_agent("never-born").unwrap().is_none(),
        "failed remote spawn left agent record"
    );
    let owned_arts: Vec<TaskArtifact> =
        serde_json::from_str(&run_hub(&["task", "artifacts", &t_owned.id, "--json"]).unwrap())
            .unwrap();
    assert!(
        owned_arts.is_empty(),
        "failed duplicate remote spawn registered artifacts: {owned_arts:?}"
    );
}

#[test]
fn failed_spawn_registers_no_artifacts() {
    crate::require_termd!();
    let mut env = TestEnv::setup_cli_private();
    env.change_cfg(|c| c.host = "hub".into());
    env.no_bus();
    enable_local_task_store(&env.ctx);
    set_caller_env(&mut env, "lead");

    let (_git_root, work, _) = init_checkout("feat-fail");
    let work_str = work.to_string_lossy().into_owned();
    let task = env
        .store()
        .create_task_item(
            "hub",
            &NewTaskItem {
                title: "Failure path task".into(),
                created_by: "lead@hub".into(),
                ..Default::default()
            },
        )
        .unwrap();

    // Seed an existing agent so duplicate-name spawn fails inside AgentService::spawn.
    let (_, res) = env.run(&["spawn", "taken", "--backend", "claude", "--cwd", &work_str]);
    res.unwrap();

    let bad_cwd = work.join("does-not-exist").to_string_lossy().into_owned();
    let cases: &[&[&str]] = &[
        // Missing positional task file.
        &[
            "spawn",
            "w1",
            "missing-file.md",
            "--backend",
            "claude",
            "--task-id",
            &task.id,
            "--cwd",
            &work_str,
        ],
        // Nonexistent --cwd.
        &[
            "spawn",
            "w2",
            "--backend",
            "claude",
            "--task-id",
            &task.id,
            "--cwd",
            &bad_cwd,
        ],
        // Unknown backend.
        &[
            "spawn",
            "w3",
            "--backend",
            "no-such-backend",
            "--task-id",
            &task.id,
            "--cwd",
            &work_str,
        ],
        // Duplicate agent name (fails inside AgentService::spawn after brief fetch).
        &[
            "spawn",
            "taken",
            "--backend",
            "claude",
            "--task-id",
            &task.id,
            "--cwd",
            &work_str,
        ],
        // Control character and malformed task IDs in --task-id.
        &[
            "spawn",
            "w4",
            "--backend",
            "claude",
            "--task-id",
            "hub-t1\n",
            "--cwd",
            &work_str,
        ],
        &[
            "spawn",
            "w5",
            "--backend",
            "claude",
            "--task-id",
            "not-an-id",
            "--cwd",
            &work_str,
        ],
        &[
            "spawn",
            "w6",
            "--backend",
            "claude",
            "--task-id",
            "hub-t0",
            "--cwd",
            &work_str,
        ],
        &[
            "spawn",
            "w7",
            "--backend",
            "claude",
            "--task-id",
            "hub-d1",
            "--cwd",
            &work_str,
        ],
    ];

    for argv in cases {
        let (_, res) = env.run(argv);
        assert!(res.is_err(), "expected failure for {argv:?}");
    }

    let (art_json, res) = env.run(&["task", "artifacts", &task.id, "--json"]);
    res.unwrap();
    let arts: Vec<TaskArtifact> = serde_json::from_str(&art_json).unwrap();
    assert!(
        arts.is_empty(),
        "failed spawns must register zero artifacts, got: {arts:?}"
    );
}

#[test]
fn store_down_spawn_succeeds_and_briefing_notes_unreachable_store() {
    crate::require_termd!();
    let mut env = TestEnv::setup_cli_private();
    env.change_cfg(|c| c.host = "laptop".into());
    // Leaf host: no local task store, and bus is down.
    env.no_bus();
    set_caller_env(&mut env, "");

    let dir = temp_dir("agent-offline-spawn-");
    let dir_str = dir.path().to_string_lossy().into_owned();

    // 1. With --task-id and store unreachable: spawn succeeds, briefing notes it.
    let (out, res) = env.run(&[
        "spawn",
        "offline-a",
        "--backend",
        "claude",
        "--task-id",
        "hub-t42",
        "--cwd",
        &dir_str,
    ]);
    res.unwrap_or_else(|e| panic!("offline spawn with --task-id failed: {e:#}\n{out}"));
    assert!(
        env.store().get_agent("offline-a").unwrap().is_some(),
        "offline-a was not created"
    );
    let instr_a = read_instructions(&env, "offline-a");
    assert!(
        instr_a.contains("## Assigned work")
            && instr_a.contains("No task store was reachable")
            && instr_a.contains("agent task show hub-t42"),
        "offline-a instructions:\n{instr_a}"
    );
    assert_neutral_assigned_work(&instr_a);

    // 2. Without --task-id and store unreachable: spawn succeeds with NO task noise in briefing.
    let (out, res) = env.run(&[
        "spawn",
        "offline-b",
        "--backend",
        "claude",
        "--cwd",
        &dir_str,
    ]);
    res.unwrap_or_else(|e| panic!("offline spawn without --task-id failed: {e:#}\n{out}"));
    let instr_b = read_instructions(&env, "offline-b");
    assert!(
        !instr_b.contains("## Assigned work") && !instr_b.contains("No task store was reachable"),
        "offline spawn without --task-id must not add task-store noise:\n{instr_b}"
    );
}

#[test]
fn revive_rebrief_includes_in_progress_held_across_gone_and_decisions_answered_while_stopped() {
    crate::require_termd!();
    let mut c = setup_continue(None);
    c.env.change_cfg(|cfg| cfg.host = "hub".into());
    c.env.no_bus();
    enable_local_task_store(&c.env.ctx);
    set_caller_env(&mut c.env, "");
    let (home, dir) = (c.home.clone(), c.a.clone());
    let env = &mut c.env;

    let gone = StatusReport {
        status: AGENT_STATUS_ENDED,
        end_reason: EndReason::from("gone"),
        ..Default::default()
    };

    let id1 = "33333333-0000-0000-0000-000000000001";
    let id2 = "33333333-0000-0000-0000-000000000002";
    let tr1 = claude_transcript(&home, id1, &dir, "", HOUR);
    let tr2 = claude_transcript(&home, id2, &dir, "", HOUR);
    gone_agent(env, "lead", "", "claude", &tr1, "", gone.clone());
    gone_agent(env, "lead2", "", "claude", &tr2, "", gone);

    let lane = format!("{dir}/docs/lanes/lead.md");
    std::fs::create_dir_all(format!("{dir}/docs/lanes")).unwrap();
    std::fs::write(&lane, "# lead\nCurrent lane.\n").unwrap();

    // 1. In-progress task held across `ended (gone)`, with head ref, one older answered
    // decision (answered at/before the agent went gone), and one decision answered AFTER.
    let held_task = env
        .store()
        .create_task_item(
            "hub",
            &NewTaskItem {
                title: "Keep working across reboot".into(),
                source: "demo".into(),
                owner: "lead@hub".into(),
                created_by: "lead@hub".into(),
                ..Default::default()
            },
        )
        .unwrap();
    env.store()
        .mutate_task_item(&held_task.id, None, |m| {
            m.item.state = "in_progress".into();
            m.attach_ref(&agent_store::task_items::NewTaskRef {
                source: "demo".into(),
                line: "feat-revive".into(),
                revision: "abcdef0123456789abcdef0123456789abcdef01".into(),
                subject: "checkpoint".into(),
                published: true,
                source_url: String::new(),
                verified_on: "hub".into(),
            })?;
            Ok(())
        })
        .unwrap();

    let d_old = env
        .store()
        .create_decision(
            "hub",
            &NewDecision {
                item_id: held_task.id.clone(),
                kind: "design".into(),
                blocking: false,
                question: "Older choice?".into(),
                question_sha256: "11".into(),
                needs: "relay".into(),
                asked_by: "lead@hub".into(),
                ..Default::default()
            },
        )
        .unwrap();
    let (d_old_ans, _) = env
        .store()
        .answer_decision(
            &d_old.id,
            &DecisionAnswerUpdate {
                answer_verbatim: "Use option old.".into(),
                answered_by: "person@hub".into(),
                answered_host: "hub".into(),
                proof_kind: "cli_unverified_person".into(),
                ..Default::default()
            },
        )
        .unwrap();

    // Record the agent's ended(gone) timestamp at d_old's answer time, so d_old is NOT
    // "answered while stopped" while subsequent answers are strictly after t_stopped.
    let t_stopped = d_old_ans.answered_at;
    for name in ["lead", "lead2"] {
        env.store()
            .set_state(&StateEntry {
                agent_name: name.into(),
                key: "_status".into(),
                value: AGENT_STATUS_ENDED.as_str().into(),
                updated_at: t_stopped,
            })
            .unwrap();
    }

    let d_new = env
        .store()
        .create_decision(
            "hub",
            &NewDecision {
                item_id: held_task.id.clone(),
                kind: "design".into(),
                blocking: false,
                question: "Answered while lead was down?".into(),
                question_sha256: "22".into(),
                needs: "relay".into(),
                asked_by: "lead@hub".into(),
                ..Default::default()
            },
        )
        .unwrap();
    let (d_new_ans, _) = env
        .store()
        .answer_decision(
            &d_new.id,
            &DecisionAnswerUpdate {
                answer_verbatim: "Proceed with option B.".into(),
                answered_by: "person@hub".into(),
                answered_host: "hub".into(),
                proof_kind: "cli_unverified_person".into(),
                ..Default::default()
            },
        )
        .unwrap();
    assert!(d_new_ans.answered_at.0 > t_stopped.0);

    // 2. Standalone decision asked by lead@hub and answered while stopped.
    let d_extra = env
        .store()
        .create_decision(
            "hub",
            &NewDecision {
                item_id: String::new(),
                kind: "install".into(),
                blocking: false,
                question: "Restart hub bus tonight?".into(),
                question_sha256: "33".into(),
                needs: "person".into(),
                asked_by: "lead@hub".into(),
                ..Default::default()
            },
        )
        .unwrap();
    let (d_extra_ans, _) = env
        .store()
        .answer_decision(
            &d_extra.id,
            &DecisionAnswerUpdate {
                answer_verbatim: "Wait until morning.".into(),
                answered_by: "person@hub".into(),
                answered_host: "hub".into(),
                proof_kind: "cli_unverified_person".into(),
                ..Default::default()
            },
        )
        .unwrap();
    assert!(d_extra_ans.answered_at.0 > t_stopped.0);

    // 3. Terminal `done` task owned by lead@hub (must be excluded).
    let done_task = env
        .store()
        .create_task_item(
            "hub",
            &NewTaskItem {
                title: "Finished yesterday".into(),
                owner: "lead@hub".into(),
                created_by: "lead@hub".into(),
                ..Default::default()
            },
        )
        .unwrap();
    env.store()
        .mutate_task_item(&done_task.id, None, |m| {
            m.item.state = "done".into();
            Ok(())
        })
        .unwrap();

    // Also give lead2 an in_progress task so --no-brief proves it suppresses the entire re-brief.
    let lead2_task = env
        .store()
        .create_task_item(
            "hub",
            &NewTaskItem {
                title: "Lead2 task".into(),
                owner: "lead2@hub".into(),
                created_by: "lead2@hub".into(),
                ..Default::default()
            },
        )
        .unwrap();
    env.store()
        .mutate_task_item(&lead2_task.id, None, |m| {
            m.item.state = "in_progress".into();
            Ok(())
        })
        .unwrap();

    revive::set_rebrief_wait(Duration::from_millis(500));
    let (out, res) = env.run(&["revive", "lead"]);
    res.unwrap_or_else(|e| panic!("revive lead failed: {e:#}\n{out}"));

    let held = env.store().get_pending_messages("lead", 10).unwrap();
    assert_eq!(held.len(), 1, "expected 1 held re-brief: {held:?}");
    let body = &held[0].content;
    for want in [
        &format!("Your handoff doc is {lane}"),
        "## Assigned work",
        BRIEF_DATA_OPEN,
        BRIEF_DATA_CLOSE,
        &format!(
            "**{}** [in_progress]: \"Keep working across reboot\"",
            held_task.id
        ),
        "source: \"demo\", line: \"feat-revive\", revision: abcdef012345",
        &format!("Decision {} [answered, design", d_old.id),
        "Use option old.",
        &format!("Decision {} [answered, answered while stopped", d_new.id),
        "Proceed with option B.",
        "Decisions answered while stopped:",
        &format!("Decision {} [answered, answered while stopped", d_extra.id),
        "Wait until morning.",
    ] {
        assert!(
            body.contains(want),
            "revive re-brief lacks {want:?}:\n{body}"
        );
    }
    // Older decision must NOT be tagged as answered while stopped.
    let old_line = body
        .lines()
        .find(|l| l.contains(&d_old.id))
        .expect("old decision line");
    assert!(
        !old_line.contains("answered while stopped"),
        "older decision mis-tagged: {old_line}"
    );
    assert!(
        !body.contains(&done_task.id),
        "terminal done task leaked into revive re-brief:\n{body}"
    );
    assert_neutral_assigned_work(body);

    // --no-brief skips the re-brief completely even when lead2 owns an in_progress task.
    let (out2, res2) = env.run(&["revive", "lead2", "--no-brief"]);
    res2.unwrap_or_else(|e| panic!("revive lead2 --no-brief failed: {e:#}\n{out2}"));
    let held2 = env.store().get_pending_messages("lead2", 10).unwrap();
    assert!(
        held2.is_empty(),
        "--no-brief must skip assigned-work re-brief: {held2:?}"
    );
}

#[test]
fn task_artifacts_landed_uncleaned_with_host_source_kind_filters_and_json() {
    let mut env = TestEnv::new();
    env.change_cfg(|c| c.host = "hub".into());
    env.ctx.set_termd(Arc::new(NoTerm));
    env.ctx.set_caller_chain(|| Ok(Vec::new()));
    env.no_bus();
    enable_local_task_store(&env.ctx);
    let _vars = lock_caller_env("lead");

    let (_wt_root, wt_dir, _) = init_checkout("keep-me");
    let wt_str = std::fs::canonicalize(&wt_dir)
        .unwrap()
        .to_string_lossy()
        .into_owned();

    let make = |title: &str,
                state: &str,
                source: &str,
                arts: &[(TaskArtifactKind, &str, &str)]|
     -> String {
        let item = env
            .store()
            .create_task_item(
                "hub",
                &NewTaskItem {
                    title: title.into(),
                    source: source.into(),
                    created_by: "lead@hub".into(),
                    ..Default::default()
                },
            )
            .unwrap();
        env.store()
            .mutate_task_item(&item.id, None, |m| {
                m.item.state = state.into();
                for (kind, host, rv) in arts {
                    m.add_artifact(&NewTaskArtifact {
                        kind: kind.as_str().into(),
                        host: (*host).into(),
                        ref_value: (*rv).into(),
                        created_by: "lead@hub".into(),
                    })?;
                }
                Ok(())
            })
            .unwrap();
        item.id
    };

    // Non-landed / cancelled states (must be excluded by --landed).
    for st in [
        "open",
        "in_progress",
        "review",
        "green",
        "blocked",
        "cancelled",
    ] {
        make(
            &format!("Item {st}"),
            st,
            "alpha",
            &[(
                TaskArtifactKind::Checkout,
                "hub",
                &format!("/var/tmp/wt-{st}"),
            )],
        );
    }

    // Shipped states included by --landed: landed, installed, done.
    let id_landed = make(
        "Landed alpha",
        "landed",
        "alpha",
        &[
            (TaskArtifactKind::Checkout, "hub", &wt_str),
            (TaskArtifactKind::Line, "hub", "keep-me"),
            (TaskArtifactKind::Agent, "laptop", "w-landed@laptop"),
        ],
    );
    let id_installed = make(
        "Installed alpha",
        "installed",
        "alpha",
        &[(TaskArtifactKind::Checkout, "laptop", "/var/tmp/wt-inst")],
    );
    let id_done = make(
        "Done beta",
        "done",
        "beta",
        &[
            (TaskArtifactKind::Agent, "hub", "w-done@hub"),
            (
                TaskArtifactKind::Checkout,
                "hub",
                "/var/tmp/wt-done-cleaned",
            ),
        ],
    );

    // Mark one artifact on id_done cleaned via CLI `--mark-cleaned`.
    let (all_done_json, res) = env.run(&["task", "artifacts", &id_done, "--json"]);
    res.unwrap();
    let done_arts: Vec<TaskArtifact> = serde_json::from_str(&all_done_json).unwrap();
    let cleaned_id = done_arts
        .iter()
        .find(|a| a.ref_value == "/var/tmp/wt-done-cleaned")
        .unwrap()
        .id;
    let (_, res) = env.run(&[
        "task",
        "artifacts",
        "--mark-cleaned",
        &cleaned_id.to_string(),
    ]);
    res.unwrap();

    // 1. `--landed --uncleaned --json` returns only the 5 uncleaned artifacts of landed/installed/done.
    let (json, res) = env.run(&["task", "artifacts", "--landed", "--uncleaned", "--json"]);
    res.unwrap();
    let landed_uncleaned: Vec<TaskArtifact> = serde_json::from_str(&json).unwrap();
    assert_eq!(landed_uncleaned.len(), 5, "{landed_uncleaned:?}");
    let ids: std::collections::HashSet<&str> = landed_uncleaned
        .iter()
        .map(|a| a.item_id.as_str())
        .collect();
    assert_eq!(
        ids,
        std::collections::HashSet::from([
            id_landed.as_str(),
            id_installed.as_str(),
            id_done.as_str(),
        ])
    );
    assert!(landed_uncleaned.iter().all(|a| a.cleaned_at.is_zero()));

    // 2. `--host LAPTOP` (case-insensitive) + `--source ALPHA` (case-insensitive).
    let (json, res) = env.run(&[
        "task",
        "artifacts",
        "--landed",
        "--uncleaned",
        "--host",
        "LAPTOP",
        "--source",
        "ALPHA",
        "--json",
    ]);
    res.unwrap();
    let filtered: Vec<TaskArtifact> = serde_json::from_str(&json).unwrap();
    assert_eq!(filtered.len(), 2, "{filtered:?}");
    assert!(filtered.iter().all(|a| a.host == "laptop"));

    // 3. `--kind` narrows further.
    let (json, res) = env.run(&[
        "task",
        "artifacts",
        "--landed",
        "--uncleaned",
        "--host",
        "laptop",
        "--source",
        "alpha",
        "--kind",
        TaskArtifactKind::Checkout.as_str(),
        "--json",
    ]);
    res.unwrap();
    let by_kind: Vec<TaskArtifact> = serde_json::from_str(&json).unwrap();
    assert_eq!(by_kind.len(), 1, "{by_kind:?}");
    assert_eq!(by_kind[0].kind, TaskArtifactKind::Checkout);
    assert_eq!(by_kind[0].item_id, id_installed);

    // 4. Hidden deprecated `--repo` alias matches `--source`.
    let (repo_json, res) = env.run(&[
        "task",
        "artifacts",
        "--landed",
        "--uncleaned",
        "--repo",
        "beta",
        "--json",
    ]);
    res.unwrap();
    let beta_arts: Vec<TaskArtifact> = serde_json::from_str(&repo_json).unwrap();
    assert_eq!(beta_arts.len(), 1);
    assert_eq!(beta_arts[0].item_id, id_done);

    // 5. Table view renders cleanly and query NEVER deletes the checkout or line on disk.
    let (table, res) = env.run(&["task", "artifacts", "--landed", "--uncleaned"]);
    res.unwrap();
    assert!(
        table.contains("ID") && table.contains(&id_landed) && table.contains("keep-me"),
        "table:\n{table}"
    );
    assert!(wt_dir.is_dir(), "query must never delete checkout on disk");
    assert_eq!(
        run_git(&wt_dir, &["symbolic-ref", "--short", "HEAD"]),
        "keep-me"
    );
}

#[test]
fn cleanup_marks_matching_agent_artifact_cleaned_and_ignores_down_store() {
    crate::require_termd!();

    // 1. Local store host: cleanup marks matching agent artifact cleaned, leaves other kinds & agents alone.
    {
        let mut env = TestEnv::setup_cli_private();
        env.change_cfg(|c| c.host = "hub".into());
        env.no_bus();
        enable_local_task_store(&env.ctx);
        set_caller_env(&mut env, "");

        let t = env
            .store()
            .create_task_item(
                "hub",
                &NewTaskItem {
                    title: "Cleanup target".into(),
                    created_by: "lead@hub".into(),
                    ..Default::default()
                },
            )
            .unwrap();
        env.store()
            .mutate_task_item(&t.id, None, |m| {
                m.add_artifact(&NewTaskArtifact {
                    kind: TaskArtifactKind::Agent.as_str().into(),
                    host: "hub".into(),
                    ref_value: "clean-worker@hub".into(),
                    created_by: "lead@hub".into(),
                })?;
                m.add_artifact(&NewTaskArtifact {
                    kind: TaskArtifactKind::Checkout.as_str().into(),
                    host: "hub".into(),
                    ref_value: "/var/tmp/wt-keep".into(),
                    created_by: "lead@hub".into(),
                })?;
                m.add_artifact(&NewTaskArtifact {
                    kind: TaskArtifactKind::Agent.as_str().into(),
                    host: "hub".into(),
                    ref_value: "other@hub".into(),
                    created_by: "lead@hub".into(),
                })?;
                Ok(())
            })
            .unwrap();
        env.store()
            .create_agent(&Agent {
                name: "clean-worker".into(),
                session_name: "rpc-cli-clean-worker".into(),
                backend: "claude".into(),
                created_at: Time::now(),
                ..Default::default()
            })
            .unwrap();

        let (out, res) = env.run(&["cleanup", "clean-worker"]);
        res.unwrap_or_else(|e| panic!("cleanup clean-worker failed: {e:#}\n{out}"));
        let cleaned_pos = out
            .find(r#"cleaned up "clean-worker""#)
            .expect("cleaned up line");
        let marked_pos = out
            .find("  marked 1 task artifact cleaned\n")
            .expect("marked artifact line");
        assert!(
            cleaned_pos < marked_pos,
            "cleanup line must print before artifact mark:\n{out}"
        );
        let det = env.store().get_task_detail(&t.id).unwrap().unwrap();
        assert!(
            det.notes
                .iter()
                .any(|n| n.author == "person@hub" && n.body.contains("clean-worker@hub")),
            "expected cleanup audit note on task: {:?}",
            det.notes
        );
        let arts = env
            .store()
            .list_task_artifacts(&agent_store::task_items::TaskArtifactFilter {
                item_id: t.id.clone(),
                ..Default::default()
            })
            .unwrap();
        let worker_art = arts
            .iter()
            .find(|a| a.ref_value == "clean-worker@hub")
            .unwrap();
        assert!(
            !worker_art.cleaned_at.is_zero(),
            "worker artifact not marked cleaned"
        );
        let wt_art = arts
            .iter()
            .find(|a| a.ref_value == "/var/tmp/wt-keep")
            .unwrap();
        assert!(
            wt_art.cleaned_at.is_zero(),
            "checkout artifact must stay uncleaned"
        );
        let other_art = arts.iter().find(|a| a.ref_value == "other@hub").unwrap();
        assert!(
            other_art.cleaned_at.is_zero(),
            "other agent artifact must stay uncleaned"
        );
    }

    // 2. Store down on leaf host: cleanup still succeeds with zero errors and unchanged message.
    {
        let mut env = TestEnv::setup_cli_private();
        env.change_cfg(|c| c.host = "laptop".into());
        env.no_bus();
        set_caller_env(&mut env, "");
        env.store()
            .create_agent(&Agent {
                name: "offline-worker".into(),
                session_name: "rpc-cli-offline-worker".into(),
                backend: "claude".into(),
                created_at: Time::now(),
                ..Default::default()
            })
            .unwrap();

        let (out, res) = env.run(&["cleanup", "offline-worker"]);
        res.unwrap_or_else(|e| panic!("offline cleanup failed: {e:#}\n{out}"));
        assert!(
            out.contains(r#"cleaned up "offline-worker""#) && !out.contains("task artifact"),
            "offline cleanup stdout:\n{out}"
        );
        assert!(env.store().get_agent("offline-worker").unwrap().is_none());
    }

    // 3. Leaf host connected to hub over Zenoh bus: one best-effort store call marks remote agent cleaned.
    let Some(busd) = busd_binary() else {
        eprintln!("skipping bus cleanup check: no agent-busd binary");
        return;
    };
    let mut leaf_env = TestEnv::setup_cli_private();
    leaf_env.change_cfg(|c| c.host = "laptop".into());
    set_caller_env(&mut leaf_env, "");

    let hub_root = super::testenv::socket_temp_dir("thc-", "data/bus/bus.sock");
    let mut hub_cfg = test_config(&hub_root.path().join("data"));
    hub_cfg.host = "hub".into();
    hub_cfg.ensure_dirs().unwrap();
    let (hub_out, hub_err) = (SharedBuf::default(), SharedBuf::default());
    let mut hub_ctx = Ctx::new(hub_out.writer(), hub_err.writer());
    hub_ctx.base_cfg = Some(hub_cfg.clone());
    hub_ctx.set_cfg(hub_cfg.clone());
    hub_ctx.set_termd(Arc::new(NoTerm));
    hub_ctx.set_caller_chain(|| Ok(Vec::new()));
    enable_local_task_store(&hub_ctx);

    let hub_id = agent_bus::init_identity(hub_cfg.bus_dir(), "hub").unwrap();
    let leaf_id = agent_bus::init_identity(leaf_env.ctx.cfg().bus_dir(), "laptop").unwrap();
    agent_bus::trust_peer(hub_cfg.bus_dir(), leaf_id.public_bundle("")).unwrap();

    let hub_d = start_daemon(DaemonConfig {
        dir: hub_cfg.bus_dir().into(),
        host: "hub".into(),
        leaf_listen: "127.0.0.1:-1".into(),
        remote_ops: Some(
            agent_bus::DEFAULT_REMOTE_OPS
                .iter()
                .map(|s| s.to_string())
                .collect(),
        ),
        busd_path: Some(busd.clone()),
    })
    .expect("hub daemon");
    let hub_url = format!("tls://{}", hub_d.leaf_addr());
    agent_bus::trust_peer(leaf_env.ctx.cfg().bus_dir(), hub_id.public_bundle(&hub_url)).unwrap();
    let _leaf_d = start_daemon(DaemonConfig {
        dir: leaf_env.ctx.cfg().bus_dir().into(),
        host: "laptop".into(),
        leaf_listen: String::new(),
        remote_ops: Some(
            agent_bus::DEFAULT_REMOTE_OPS
                .iter()
                .map(|s| s.to_string())
                .collect(),
        ),
        busd_path: Some(busd),
    })
    .expect("leaf daemon");

    agent_base::await_::until("laptop linked to hub", || {
        let n = hub_d.linked_peers();
        (format!("{n} peers"), n == 1)
    });

    let hub_conn = agent_bus::connect_local(hub_cfg.bus_dir(), "hub").unwrap();
    let leaf_bus_dir = leaf_env.ctx.cfg().bus_dir().to_string();
    let leaf_conn = agent_bus::connect_local(&leaf_bus_dir, "laptop").unwrap();
    let leaf_dir_for_ctx = leaf_bus_dir.clone();
    leaf_env
        .ctx
        .set_bus_connect(move || agent_bus::connect_local(&leaf_dir_for_ctx, "laptop"));

    let hub_handler = Arc::new(new_rpc_handler(Arc::clone(hub_ctx.service().unwrap())));
    let _hub_rpc = agent_bus::serve_rpc(&hub_conn, "hub", hub_handler, &[OP_TASKS]).unwrap();
    let mut live_sub = leaf_conn
        .follow_alive(&subject_serves("*", OP_TASKS))
        .unwrap();
    let _serves = hub_conn
        .declare_alive(&subject_serves("hub", OP_TASKS))
        .unwrap();
    hub_conn.flush().unwrap();
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        let rem = deadline.saturating_duration_since(Instant::now());
        assert!(!rem.is_zero(), "serves/tasks did not cross link");
        let msg = live_sub.next_msg(rem).unwrap();
        if !msg.is_delete() && msg.subject == subject_serves("hub", OP_TASKS) {
            break;
        }
    }

    let t = hub_ctx
        .store()
        .unwrap()
        .create_task_item(
            "hub",
            &NewTaskItem {
                title: "Remote cleanup target".into(),
                created_by: "lead@hub".into(),
                ..Default::default()
            },
        )
        .unwrap();
    hub_ctx
        .store()
        .unwrap()
        .mutate_task_item(&t.id, None, |m| {
            m.add_artifact(&NewTaskArtifact {
                kind: TaskArtifactKind::Agent.as_str().into(),
                host: "laptop".into(),
                ref_value: "leaf-worker@laptop".into(),
                created_by: "leaf-worker@laptop".into(),
            })?;
            m.add_artifact(&NewTaskArtifact {
                kind: TaskArtifactKind::Checkout.as_str().into(),
                host: "laptop".into(),
                ref_value: "/var/tmp/wt-leaf".into(),
                created_by: "leaf-worker@laptop".into(),
            })?;
            Ok(())
        })
        .unwrap();

    leaf_env
        .store()
        .create_agent(&Agent {
            name: "leaf-worker".into(),
            session_name: "rpc-cli-leaf-worker".into(),
            backend: "claude".into(),
            created_at: Time::now(),
            ..Default::default()
        })
        .unwrap();

    let (out, res) = leaf_env.run(&["cleanup", "leaf-worker"]);
    res.unwrap_or_else(|e| panic!("bus cleanup failed: {e:#}\n{out}"));
    assert!(
        out.contains("marked 1 task artifact cleaned"),
        "bus cleanup stdout:\n{out}"
    );
    let arts = hub_ctx
        .store()
        .unwrap()
        .list_task_artifacts(&agent_store::task_items::TaskArtifactFilter {
            item_id: t.id,
            ..Default::default()
        })
        .unwrap();
    assert!(
        !arts
            .iter()
            .find(|a| a.ref_value == "leaf-worker@laptop")
            .unwrap()
            .cleaned_at
            .is_zero(),
        "remote agent artifact not marked cleaned: {arts:?}"
    );
    assert!(
        arts.iter()
            .find(|a| a.ref_value == "/var/tmp/wt-leaf")
            .unwrap()
            .cleaned_at
            .is_zero(),
        "checkout artifact must stay uncleaned"
    );
}

#[test]
fn remote_spawn_reports_unreachable_and_error_without_false_linked() {
    crate::require_termd!();
    let Some(busd) = busd_binary() else {
        eprintln!("skipping remote spawn status test: no agent-busd binary");
        return;
    };

    let mut leaf_env = TestEnv::setup_cli_private();
    leaf_env.change_cfg(|c| c.host = "laptop".into());
    set_caller_env(&mut leaf_env, "lead");

    let hub_root = super::testenv::socket_temp_dir("thr-", "data/bus/bus.sock");
    let mut hub_cfg = test_config(&hub_root.path().join("data"));
    hub_cfg.host = "hub".into();
    hub_cfg.ensure_dirs().unwrap();

    let hub_id = agent_bus::init_identity(hub_cfg.bus_dir(), "hub").unwrap();
    let leaf_id = agent_bus::init_identity(leaf_env.ctx.cfg().bus_dir(), "laptop").unwrap();
    agent_bus::trust_peer(hub_cfg.bus_dir(), leaf_id.public_bundle("")).unwrap();

    let hub_d = start_daemon(DaemonConfig {
        dir: hub_cfg.bus_dir().into(),
        host: "hub".into(),
        leaf_listen: "127.0.0.1:-1".into(),
        remote_ops: Some(
            agent_bus::DEFAULT_REMOTE_OPS
                .iter()
                .map(|s| s.to_string())
                .collect(),
        ),
        busd_path: Some(busd.clone()),
    })
    .expect("hub daemon");
    let hub_url = format!("tls://{}", hub_d.leaf_addr());
    agent_bus::trust_peer(leaf_env.ctx.cfg().bus_dir(), hub_id.public_bundle(&hub_url)).unwrap();
    let _leaf_d = start_daemon(DaemonConfig {
        dir: leaf_env.ctx.cfg().bus_dir().into(),
        host: "laptop".into(),
        leaf_listen: String::new(),
        remote_ops: Some(
            agent_bus::DEFAULT_REMOTE_OPS
                .iter()
                .map(|s| s.to_string())
                .collect(),
        ),
        busd_path: Some(busd),
    })
    .expect("leaf daemon");

    agent_base::await_::until("laptop linked to hub", || {
        let n = hub_d.linked_peers();
        (format!("{n} peers"), n == 1)
    });

    let hub_bus_dir = hub_cfg.bus_dir().to_string();
    let leaf_bus_dir = leaf_env.ctx.cfg().bus_dir().to_string();
    let leaf_dir_for_ctx = leaf_bus_dir.clone();
    leaf_env
        .ctx
        .set_bus_connect(move || agent_bus::connect_local(&leaf_dir_for_ctx, "laptop"));
    let leaf_conn = agent_bus::connect_local(&leaf_bus_dir, "laptop").unwrap();

    // Case 1: No host serves OP_TASKS -> remote spawn succeeds, SpawnResponse reports
    // StoreUnreachable, and caller does NOT print "Linked to task".
    let leaf_handler = Arc::new(bus_handler(&leaf_env.ctx).unwrap());
    let leaf_rpc = agent_bus::serve_rpc(&leaf_conn, "laptop", leaf_handler, &[OP_SPAWN]).unwrap();
    leaf_conn.flush().unwrap();

    let run_hub = |args: &[&str]| -> (anyhow::Result<String>, String) {
        let (out, err) = (SharedBuf::default(), SharedBuf::default());
        let mut ctx = Ctx::new(out.writer(), err.writer());
        ctx.base_cfg = Some(hub_cfg.clone());
        ctx.set_termd(Arc::new(NoTerm));
        ctx.set_caller_chain(|| Ok(Vec::new()));
        let dir = hub_bus_dir.clone();
        ctx.set_bus_connect(move || agent_bus::connect_local(&dir, "hub"));
        let res = execute_ctx(&mut ctx, &words(args)).map(|()| out.contents());
        (res, err.contents())
    };

    let cwd_dir = temp_dir("agent-remote-nostore-");
    let cwd_str = cwd_dir.path().to_string_lossy().into_owned();
    let (res1, err1) = run_hub(&[
        "spawn",
        "unreach-worker@laptop",
        "--backend",
        "agy",
        "--task-id",
        "hub-t7",
        "--cwd",
        &cwd_str,
    ]);
    let out1 = res1.unwrap_or_else(|e| panic!("unreachable remote spawn failed: {e:#}\n{err1}"));
    assert!(
        out1.contains(
            "No task store was reachable from laptop, so artifacts were not registered on hub-t7"
        ),
        "want unreachable message:\n{out1}"
    );
    assert!(
        !out1.contains("Linked to task"),
        "must not claim Linked when store unreachable:\n{out1}"
    );

    // Case 2: Serving host encounters a registration error -> SpawnResponse carries Error + text,
    // caller prints a hint naming the error and NEVER prints "Linked to task".
    drop(leaf_rpc);
    let err_handler = Arc::new(new_rpc_handler_with(
        Arc::clone(leaf_env.ctx.service().unwrap()),
        RpcExtras {
            spawn_register: Some(Box::new(|_, _, _, _| SpawnRegisterOutput {
                status: SpawnTaskStatus::Error,
                error: "store rejected write".into(),
                ..Default::default()
            })),
            ..Default::default()
        },
    ));
    let _leaf_rpc2 = agent_bus::serve_rpc(&leaf_conn, "laptop", err_handler, &[OP_SPAWN]).unwrap();
    leaf_conn.flush().unwrap();

    let (res2, err2) = run_hub(&[
        "spawn",
        "err-worker@laptop",
        "--backend",
        "agy",
        "--task-id",
        "hub-t8",
        "--cwd",
        &cwd_str,
    ]);
    let out2 = res2.unwrap_or_else(|e| panic!("errored remote spawn failed: {e:#}\n{err2}"));
    assert!(
        !out2.contains("Linked to task"),
        "must not claim Linked on registration error:\n{out2}"
    );
    assert!(
        err2.contains("registering artifacts on task hub-t8 failed: store rejected write"),
        "expected hint naming registration error on stderr, got:\n{err2}"
    );
}

#[test]
fn spawn_task_id_fails_only_on_not_found_and_downgrades_other_store_errors() {
    crate::require_termd!();

    // 1. Live store positive not-found MUST fail spawn and create no agent.
    {
        let mut env = TestEnv::setup_cli_private();
        env.change_cfg(|c| c.host = "hub".into());
        env.no_bus();
        enable_local_task_store(&env.ctx);
        set_caller_env(&mut env, "");
        let dir = temp_dir("agent-nf-spawn-");
        let dir_str = dir.path().to_string_lossy().into_owned();

        let (_, res) = env.run(&[
            "spawn",
            "nf-worker",
            "--backend",
            "claude",
            "--task-id",
            "hub-t999",
            "--cwd",
            &dir_str,
        ]);
        let err = format!("{:#}", res.unwrap_err());
        assert!(err.contains("not found"), "err = {err}");
        assert!(env.store().get_agent("nf-worker").unwrap().is_none());
    }

    // 2. Non-not-found error (e.g. non-ErrNoBus connect error on leaf) downgrades to one-line
    // briefing note naming the error and spawn STILL succeeds.
    {
        let mut env = TestEnv::setup_cli_private();
        env.change_cfg(|c| c.host = "laptop".into());
        set_caller_env(&mut env, "");
        env.ctx
            .set_bus_connect(|| Err(anyhow::anyhow!("tls handshake refused by peer")));
        let dir = temp_dir("agent-downgrade-spawn-");
        let dir_str = dir.path().to_string_lossy().into_owned();

        let (out, res) = env.run(&[
            "spawn",
            "degraded-worker",
            "--backend",
            "claude",
            "--task-id",
            "hub-t12",
            "--cwd",
            &dir_str,
        ]);
        res.unwrap_or_else(|e| panic!("degraded spawn should succeed: {e:#}\n{out}"));
        assert!(env.store().get_agent("degraded-worker").unwrap().is_some());
        let instr = read_instructions(&env, "degraded-worker");
        assert!(
            instr.contains("Could not load task hub-t12")
                && instr.contains("tls handshake refused by peer")
                && instr.contains("agent task show hub-t12"),
            "expected downgraded error note in instructions.md:\n{instr}"
        );
    }
}

#[test]
fn slow_store_budget_short_circuits_brief_and_cleanup_stops_after_unreachable() {
    crate::require_termd!();
    let Some(busd) = busd_binary() else {
        eprintln!("skipping slow-store short-circuit bus test: no agent-busd binary");
        return;
    };
    let mut leaf_env = TestEnv::setup_cli_private();
    leaf_env.change_cfg(|c| c.host = "laptop".into());
    set_caller_env(&mut leaf_env, "");
    let hub_root = super::testenv::socket_temp_dir("thf-", "data/bus/bus.sock");
    let mut hub_cfg = test_config(&hub_root.path().join("data"));
    hub_cfg.host = "hub".into();
    hub_cfg.ensure_dirs().unwrap();
    let leaf_cfg = leaf_env.ctx.cfg().clone();

    let hub_id = agent_bus::init_identity(hub_cfg.bus_dir(), "hub").unwrap();
    let leaf_id = agent_bus::init_identity(leaf_cfg.bus_dir(), "laptop").unwrap();
    agent_bus::trust_peer(hub_cfg.bus_dir(), leaf_id.public_bundle("")).unwrap();
    let hub_d = start_daemon(DaemonConfig {
        dir: hub_cfg.bus_dir().into(),
        host: "hub".into(),
        leaf_listen: "127.0.0.1:-1".into(),
        remote_ops: Some(vec![OP_TASKS.into()]),
        busd_path: Some(busd.clone()),
    })
    .expect("hub daemon");
    let hub_url = format!("tls://{}", hub_d.leaf_addr());
    agent_bus::trust_peer(leaf_cfg.bus_dir(), hub_id.public_bundle(&hub_url)).unwrap();
    let _leaf_d = start_daemon(DaemonConfig {
        dir: leaf_cfg.bus_dir().into(),
        host: "laptop".into(),
        leaf_listen: String::new(),
        remote_ops: Some(vec![OP_TASKS.into()]),
        busd_path: Some(busd),
    })
    .expect("leaf daemon");
    agent_base::await_::until("laptop linked to hub", || {
        let n = hub_d.linked_peers();
        (format!("{n} peers"), n == 1)
    });

    struct TasksOnlyHandler<F>(F);
    impl<F> Handler for TasksOnlyHandler<F>
    where
        F: Fn(TaskRequest) -> anyhow::Result<TaskReply> + Send + Sync + 'static,
    {
        fn list(
            &self,
            _: &agent_bus::Context,
            _: agent_bus::ListRequest,
        ) -> anyhow::Result<agent_bus::ListResponse> {
            unreachable!()
        }
        fn status(
            &self,
            _: &agent_bus::Context,
            _: agent_bus::StatusRequest,
        ) -> anyhow::Result<agent_bus::StatusResponse> {
            unreachable!()
        }
        fn capture(
            &self,
            _: &agent_bus::Context,
            _: agent_bus::CaptureRequest,
        ) -> anyhow::Result<agent_bus::CaptureResponse> {
            unreachable!()
        }
        fn send(
            &self,
            _: &agent_bus::Context,
            _: agent_bus::SendRequest,
        ) -> anyhow::Result<Option<agent_bus::SendResponse>> {
            unreachable!()
        }
        fn respond(
            &self,
            _: &agent_bus::Context,
            _: agent_bus::RespondRequest,
        ) -> anyhow::Result<()> {
            unreachable!()
        }
        fn deliver(
            &self,
            _: &agent_bus::Context,
            _: agent_bus::RespondRequest,
        ) -> anyhow::Result<agent_bus::DeliverResponse> {
            unreachable!()
        }
        fn keys(&self, _: &agent_bus::Context, _: agent_bus::KeysRequest) -> anyhow::Result<()> {
            unreachable!()
        }
        fn spawn(
            &self,
            _: &agent_bus::Context,
            _: agent_bus::SpawnRequest,
        ) -> anyhow::Result<agent_bus::SpawnResponse> {
            unreachable!()
        }
        fn friction(
            &self,
            _: &agent_bus::Context,
            _: agent_bus::FrictionRequest,
        ) -> anyhow::Result<agent_bus::FrictionResponse> {
            unreachable!()
        }
        fn logs(
            &self,
            _: &agent_bus::Context,
            _: agent_bus::LogsRequest,
        ) -> anyhow::Result<agent_bus::LogsResponse> {
            unreachable!()
        }
        fn resume(
            &self,
            _: &agent_bus::Context,
            _: agent_bus::ResumeRequest,
        ) -> anyhow::Result<agent_bus::ResumeResponse> {
            unreachable!()
        }
        fn tasks(&self, _ctx: &agent_bus::Context, req: TaskRequest) -> anyhow::Result<TaskReply> {
            (self.0)(req)
        }
    }

    // Custom OP_TASKS handler: answers List with 4 tasks, sleeps past budget on first Show,
    // and sleeps past CLEANUP_ARTIFACT_TIMEOUT on MarkArtifactsCleaned.
    let show_calls = Arc::new(AtomicUsize::new(0));
    let mark_calls = Arc::new(AtomicUsize::new(0));
    let show_calls_h = Arc::clone(&show_calls);
    let mark_calls_h = Arc::clone(&mark_calls);
    let flaky_handler = Arc::new(TasksOnlyHandler(move |req: TaskRequest| match req.action {
        TaskAction::List(_) => Ok(TaskReply::Items(
            (1..=4)
                .map(|i| agent_bus::TaskItem {
                    id: format!("hub-t{i}"),
                    title: format!("Task {i}"),
                    state: agent_bus::TaskState::Open,
                    owner: "worker@laptop".into(),
                    ..Default::default()
                })
                .collect(),
        )),
        TaskAction::Show { .. } => {
            show_calls_h.fetch_add(1, Ordering::SeqCst);
            std::thread::sleep(Duration::from_millis(600));
            anyhow::bail!("too slow")
        }
        TaskAction::MarkArtifactsCleaned(_) => {
            mark_calls_h.fetch_add(1, Ordering::SeqCst);
            std::thread::sleep(
                super::task_brief::CLEANUP_ARTIFACT_TIMEOUT + Duration::from_millis(300),
            );
            Ok(TaskReply::Artifacts(Vec::new()))
        }
        TaskAction::DecideList(_) => anyhow::bail!("decision table locked"),
        TaskAction::Where { id } => Ok(TaskReply::Where(agent_bus::TaskWhereReply {
            id,
            found: true,
            kind: "task".into(),
            store_host: "hub".into(),
        })),
        other => anyhow::bail!("unexpected action: {other:?}"),
    }));

    let hub_conn = agent_bus::connect_local(hub_cfg.bus_dir(), "hub").unwrap();
    let leaf_conn = agent_bus::connect_local(leaf_cfg.bus_dir(), "laptop").unwrap();
    let _rpc = agent_bus::serve_rpc(&hub_conn, "hub", flaky_handler, &[OP_TASKS]).unwrap();
    let mut live_sub = leaf_conn
        .follow_alive(&subject_serves("*", OP_TASKS))
        .unwrap();
    let _serves = hub_conn
        .declare_alive(&subject_serves("hub", OP_TASKS))
        .unwrap();
    hub_conn.flush().unwrap();
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        let rem = deadline.saturating_duration_since(Instant::now());
        assert!(!rem.is_zero(), "serves/tasks did not cross link");
        let msg = live_sub.next_msg(rem).unwrap();
        if !msg.is_delete() && msg.subject == subject_serves("hub", OP_TASKS) {
            break;
        }
    }

    let dir_for_leaf = leaf_cfg.bus_dir().to_string();
    leaf_env
        .ctx
        .set_bus_connect(move || agent_bus::connect_local(&dir_for_leaf, "laptop"));

    // 1. Detail loop stops after the first timeout instead of calling all 4 tasks.
    let t0 = Instant::now();
    let brief = super::task_brief::build_spawn_assigned_work_with_budget(
        &leaf_env.ctx,
        "worker",
        "laptop",
        "",
        Duration::from_millis(350),
    )
    .unwrap();
    assert!(
        t0.elapsed() < Duration::from_secs(2),
        "brief fetch did not respect budget: {:?}",
        t0.elapsed()
    );
    assert_eq!(
        show_calls.load(Ordering::SeqCst),
        1,
        "detail loop must stop after first timeout/unreachable instead of calling all 4 tasks"
    );
    assert!(
        brief.markdown.is_empty(),
        "with 0 details loaded on unreachable detail call, brief should stay compact/empty: {}",
        brief.markdown
    );

    // 2. Cleanup with 3 agents stops calling MarkArtifactsCleaned after the first timeout.
    for name in ["c1", "c2", "c3"] {
        leaf_env
            .store()
            .create_agent(&Agent {
                name: name.into(),
                session_name: format!("rpc-cli-{name}"),
                backend: "claude".into(),
                created_at: Time::now(),
                ..Default::default()
            })
            .unwrap();
    }
    let t_clean = Instant::now();
    let (out, res) = leaf_env.run(&["cleanup", "c1", "c2", "c3"]);
    res.unwrap_or_else(|e| panic!("cleanup c1 c2 c3 failed: {e:#}\n{out}"));
    assert_eq!(
        mark_calls.load(Ordering::SeqCst),
        1,
        "cleanup must stop calling MarkArtifactsCleaned after first timeout/unreachable"
    );
    assert!(
        t_clean.elapsed() < super::task_brief::CLEANUP_ARTIFACT_TIMEOUT * 2,
        "cleanup stalled across multiple agents instead of stopping after first unreachable: {:?}",
        t_clean.elapsed()
    );
    for name in ["c1", "c2", "c3"] {
        assert!(out.contains(&format!("cleaned up \"{name}\"")), "{out}");
    }
}

#[test]
fn revive_rebrief_notes_decision_query_failure_instead_of_dropping() {
    let Some(busd) = busd_binary() else {
        eprintln!("skipping revive decision-error bus test: no agent-busd binary");
        return;
    };
    let _vars = lock_caller_env("");

    let hub_root = super::testenv::socket_temp_dir("thd-", "data/bus/bus.sock");
    let leaf_root = super::testenv::socket_temp_dir("tld-", "data/bus/bus.sock");
    let mut hub_cfg = test_config(&hub_root.path().join("data"));
    hub_cfg.host = "hub".into();
    hub_cfg.ensure_dirs().unwrap();
    let mut leaf_cfg = test_config(&leaf_root.path().join("data"));
    leaf_cfg.host = "laptop".into();
    leaf_cfg.ensure_dirs().unwrap();

    let hub_id = agent_bus::init_identity(hub_cfg.bus_dir(), "hub").unwrap();
    let leaf_id = agent_bus::init_identity(leaf_cfg.bus_dir(), "laptop").unwrap();
    agent_bus::trust_peer(hub_cfg.bus_dir(), leaf_id.public_bundle("")).unwrap();
    let hub_d = start_daemon(DaemonConfig {
        dir: hub_cfg.bus_dir().into(),
        host: "hub".into(),
        leaf_listen: "127.0.0.1:-1".into(),
        remote_ops: Some(vec![OP_TASKS.into()]),
        busd_path: Some(busd.clone()),
    })
    .expect("hub daemon");
    let hub_url = format!("tls://{}", hub_d.leaf_addr());
    agent_bus::trust_peer(leaf_cfg.bus_dir(), hub_id.public_bundle(&hub_url)).unwrap();
    let _leaf_d = start_daemon(DaemonConfig {
        dir: leaf_cfg.bus_dir().into(),
        host: "laptop".into(),
        leaf_listen: String::new(),
        remote_ops: Some(vec![OP_TASKS.into()]),
        busd_path: Some(busd),
    })
    .expect("leaf daemon");
    agent_base::await_::until("laptop linked to hub", || {
        let n = hub_d.linked_peers();
        (format!("{n} peers"), n == 1)
    });

    struct FailingDecideListHandler;
    impl Handler for FailingDecideListHandler {
        fn list(
            &self,
            _: &agent_bus::Context,
            _: agent_bus::ListRequest,
        ) -> anyhow::Result<agent_bus::ListResponse> {
            unreachable!()
        }
        fn status(
            &self,
            _: &agent_bus::Context,
            _: agent_bus::StatusRequest,
        ) -> anyhow::Result<agent_bus::StatusResponse> {
            unreachable!()
        }
        fn capture(
            &self,
            _: &agent_bus::Context,
            _: agent_bus::CaptureRequest,
        ) -> anyhow::Result<agent_bus::CaptureResponse> {
            unreachable!()
        }
        fn send(
            &self,
            _: &agent_bus::Context,
            _: agent_bus::SendRequest,
        ) -> anyhow::Result<Option<agent_bus::SendResponse>> {
            unreachable!()
        }
        fn respond(
            &self,
            _: &agent_bus::Context,
            _: agent_bus::RespondRequest,
        ) -> anyhow::Result<()> {
            unreachable!()
        }
        fn deliver(
            &self,
            _: &agent_bus::Context,
            _: agent_bus::RespondRequest,
        ) -> anyhow::Result<agent_bus::DeliverResponse> {
            unreachable!()
        }
        fn keys(&self, _: &agent_bus::Context, _: agent_bus::KeysRequest) -> anyhow::Result<()> {
            unreachable!()
        }
        fn spawn(
            &self,
            _: &agent_bus::Context,
            _: agent_bus::SpawnRequest,
        ) -> anyhow::Result<agent_bus::SpawnResponse> {
            unreachable!()
        }
        fn friction(
            &self,
            _: &agent_bus::Context,
            _: agent_bus::FrictionRequest,
        ) -> anyhow::Result<agent_bus::FrictionResponse> {
            unreachable!()
        }
        fn logs(
            &self,
            _: &agent_bus::Context,
            _: agent_bus::LogsRequest,
        ) -> anyhow::Result<agent_bus::LogsResponse> {
            unreachable!()
        }
        fn resume(
            &self,
            _: &agent_bus::Context,
            _: agent_bus::ResumeRequest,
        ) -> anyhow::Result<agent_bus::ResumeResponse> {
            unreachable!()
        }
        fn tasks(&self, _ctx: &agent_bus::Context, req: TaskRequest) -> anyhow::Result<TaskReply> {
            match req.action {
                TaskAction::List(_) => Ok(TaskReply::Items(Vec::new())),
                TaskAction::DecideList(dl) => {
                    assert_eq!(dl.asked_by, "lead@laptop");
                    assert!(!dl.answered_after.is_zero());
                    anyhow::bail!("decisions query unavailable")
                }
                other => anyhow::bail!("unexpected action: {other:?}"),
            }
        }
    }

    let hub_conn = agent_bus::connect_local(hub_cfg.bus_dir(), "hub").unwrap();
    let leaf_conn = agent_bus::connect_local(leaf_cfg.bus_dir(), "laptop").unwrap();
    let _rpc = agent_bus::serve_rpc(
        &hub_conn,
        "hub",
        Arc::new(FailingDecideListHandler),
        &[OP_TASKS],
    )
    .unwrap();
    let mut live_sub = leaf_conn
        .follow_alive(&subject_serves("*", OP_TASKS))
        .unwrap();
    let _serves = hub_conn
        .declare_alive(&subject_serves("hub", OP_TASKS))
        .unwrap();
    hub_conn.flush().unwrap();
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        let rem = deadline.saturating_duration_since(Instant::now());
        assert!(!rem.is_zero(), "serves/tasks did not cross link");
        let msg = live_sub.next_msg(rem).unwrap();
        if !msg.is_delete() && msg.subject == subject_serves("hub", OP_TASKS) {
            break;
        }
    }

    let (out, err) = (SharedBuf::default(), SharedBuf::default());
    let mut ctx = Ctx::new(out.writer(), err.writer());
    ctx.base_cfg = Some(leaf_cfg.clone());
    ctx.set_cfg(leaf_cfg.clone());
    ctx.set_termd(Arc::new(NoTerm));
    let dir = leaf_cfg.bus_dir().to_string();
    ctx.set_bus_connect(move || agent_bus::connect_local(&dir, "laptop"));

    let stopped = agent_bus::Time(Time::now().0);
    let rendered =
        super::task_brief::build_revive_assigned_work(&ctx, "lead", "laptop", Some(stopped));
    assert!(
        rendered.contains("Note: could not check decisions answered while stopped")
            && rendered.contains("decisions query unavailable")
            && rendered.contains("agent decide list --all"),
        "expected failure note when decide list fails:\n{rendered}"
    );
}

#[test]
fn spawn_current_line_error_skips_line_artifact_and_notes_reason() {
    crate::require_termd!();
    let mut env = TestEnv::setup_cli_private();
    env.change_cfg(|c| c.host = "hub".into());
    env.no_bus();
    enable_local_task_store(&env.ctx);
    set_caller_env(&mut env, "lead");

    let (_git_root, _main_work, sec_work, _) = init_repo_with_worktree("main", "feat-bad-head");
    let sec_canon = std::fs::canonicalize(&sec_work).unwrap();
    let work_str = sec_canon.to_string_lossy().into_owned();

    // Corrupt the secondary checkout's HEAD ref so `agent_source::open` and
    // `worktree_of` succeed while `Source::current_line()` returns `Err`.
    let dot_git = std::fs::read_to_string(sec_canon.join(".git")).unwrap();
    let gitdir = dot_git
        .trim()
        .strip_prefix("gitdir: ")
        .expect("linked worktree .git pointer");
    let gitdir_path = if Path::new(gitdir).is_absolute() {
        PathBuf::from(gitdir)
    } else {
        sec_canon.join(gitdir)
    };
    std::fs::write(gitdir_path.join("HEAD"), "ref: refs/heads/bad..name\n").unwrap();

    let t = env
        .store()
        .create_task_item(
            "hub",
            &NewTaskItem {
                title: "Spawn with unreadable line".into(),
                created_by: "lead@hub".into(),
                ..Default::default()
            },
        )
        .unwrap();

    let (out, res) = env.run(&[
        "spawn",
        "bad-head-worker",
        "--backend",
        "claude",
        "--task-id",
        &t.id,
        "--cwd",
        &work_str,
    ]);
    res.unwrap_or_else(|e| panic!("spawn must succeed despite current_line Err: {e:#}\n{out}"));
    assert!(
        out.contains(&format!(
            "Linked to task {} (registered artifacts: agent, checkout).",
            t.id
        )),
        "expected agent+checkout registered without line:\n{out}"
    );
    assert!(
        out.contains("Note: line artifact not registered (could not read current line:"),
        "expected reason note in spawn output:\n{out}"
    );

    let arts = env
        .store()
        .list_task_artifacts(&agent_store::task_items::TaskArtifactFilter {
            item_id: t.id.clone(),
            ..Default::default()
        })
        .unwrap();
    assert_eq!(arts.len(), 2, "expected agent + checkout only: {arts:?}");
    assert!(
        arts.iter()
            .any(|a| a.kind == "agent" && a.ref_value == "bad-head-worker@hub")
    );
    assert!(
        arts.iter()
            .any(|a| a.kind == "checkout" && a.ref_value == work_str)
    );
    assert!(
        arts.iter().all(|a| a.kind != "line"),
        "line artifact must not be registered when current_line() fails: {arts:?}"
    );
}
