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
use std::time::{Duration, Instant};

use agent_backend::EndReason;
use agent_bus::{
    DaemonConfig, OP_SPAWN, OP_TASKS, TaskArtifact, TaskArtifactKind, start_daemon, subject_serves,
};
use agent_service::{AGENT_STATUS_ENDED, StatusReport, new_rpc_handler};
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

fn assert_neutral_assigned_work(doc: &str) {
    let start = doc
        .find("## Assigned work")
        .unwrap_or_else(|| panic!("missing ## Assigned work in:\n{doc}"));
    let section = &doc[start..];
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

#[test]
fn spawn_with_task_id_registers_artifacts_and_writes_assigned_work_briefing() {
    crate::require_termd!();
    let mut env = TestEnv::setup_cli_private();
    env.change_cfg(|c| c.host = "hub".into());
    env.no_bus();
    enable_local_task_store(&env.ctx);
    env.set_env("AGENT_NAME", "lead");
    env.set_env("AI_AGENT", "");
    env.set_env("CLAUDECODE", "");

    let (_git_root, work, head_sha) = init_checkout("feat-brief");
    let work_canon = std::fs::canonicalize(&work).unwrap();
    let work_str = work_canon.to_string_lossy().into_owned();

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

    // 1. Spawn in checkout on a named line with --task-id.
    let (out, res) = env.run(&[
        "spawn",
        "brief-worker",
        "--backend",
        "claude",
        "--task-id",
        &primary.id,
        "--cwd",
        &work_str,
    ]);
    res.unwrap_or_else(|e| panic!("spawn brief-worker failed: {e:#}\n{out}"));
    assert!(
        out.contains(&format!("Linked to task {}", primary.id)),
        "spawn stdout missing task link:\n{out}"
    );

    let instr = read_instructions(&env, "brief-worker");
    let short_rev = &head_sha[..12];
    for want in [
        "## Assigned work",
        "agent task update <id>",
        "replaces status messages",
        &format!("**{}** [open]: Wire spawn briefing", primary.id),
        &format!("parent: {}", parent.id),
        &format!("source: demo, line: feat-brief, revision: {short_rev}"),
        &d_ans.id,
        "Yes, always say revision and line.",
        &d_open.id,
        "Emit event on cleanup?",
        &format!("**{}** [blocked]: Follow-up task", owned_blocked.id),
        "blocked: waiting on choice",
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

    // 2. Detached HEAD checkout registers agent + checkout, no line.
    let (_det_root, det_work, det_sha) = init_checkout("main");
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

    // 3. Plain non-checkout directory registers only the agent artifact.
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
    leaf_env.set_env("AGENT_NAME", "lead");
    leaf_env.set_env("AI_AGENT", "");
    leaf_env.set_env("CLAUDECODE", "");

    // Hub host (`hub`) holds the task store (uses NoTerm, serves OP_TASKS + serves/tasks).
    let hub_root = temp_dir("agent-hub-brief-");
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

    // Seed tasks in hub's store.
    let (_wt_root, wt, wt_sha) = init_checkout("laptop-line");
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
        spawn_out.contains(&format!("Linked to task {}", t_primary.id)),
        "remote spawn stdout:\n{spawn_out}"
    );

    // Inspect instructions.md written on laptop.
    let instr = read_instructions(&leaf_env, "remote-worker");
    for want in [
        "## Assigned work",
        &format!("**{}** [open]: Remote build work", t_primary.id),
        &format!("line: laptop-line, revision: {}", &wt_sha[..12]),
        "Yes, build on laptop.",
        &format!("**{}** [open]: Pre-assigned laptop item", t_owned.id),
    ] {
        assert!(
            instr.contains(want),
            "remote instructions.md lacks {want:?}:\n{instr}"
        );
    }
    assert_neutral_assigned_work(&instr);

    // Inspect artifacts recorded in hub's store over the bus from laptop.
    let art_json = run_hub(&["task", "artifacts", &t_primary.id, "--json"]).unwrap();
    let arts: Vec<TaskArtifact> = serde_json::from_str(&art_json).unwrap();
    assert_eq!(arts.len(), 3, "remote artifacts: {arts:?}");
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
    env.set_env("AGENT_NAME", "lead");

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
        // Control character in --task-id.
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
    env.set_env("AGENT_NAME", "");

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

    // 2. Without --task-id and store unreachable: spawn succeeds, briefing notes it.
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
        instr_b.contains("## Assigned work")
            && instr_b.contains("No task store was reachable")
            && instr_b.contains("agent task list"),
        "offline-b instructions:\n{instr_b}"
    );
    assert_neutral_assigned_work(&instr_b);
}

#[test]
fn revive_rebrief_includes_in_progress_held_across_gone_and_decisions_answered_while_stopped() {
    crate::require_termd!();
    let mut c = setup_continue(None);
    c.env.change_cfg(|cfg| cfg.host = "hub".into());
    c.env.no_bus();
    enable_local_task_store(&c.env.ctx);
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
        &format!(
            "**{}** [in_progress]: Keep working across reboot",
            held_task.id
        ),
        "source: demo, line: feat-revive, revision: abcdef012345",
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
    let mut vars = agent_termd::testing::EnvGuard::lock();
    vars.set("AGENT_NAME", "lead");

    let (_wt_root, wt_dir, _) = init_checkout("keep-me");
    let wt_str = std::fs::canonicalize(&wt_dir)
        .unwrap()
        .to_string_lossy()
        .into_owned();

    let make =
        |title: &str, state: &str, source: &str, arts: &[(TaskArtifactKind, &str, &str)]| -> String {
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

    // 4. Hidden deprecated `--repo` matches `--source`, and conflicting values fail loudly.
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

    let (_, conflict_res) = env.run(&[
        "task",
        "artifacts",
        "--landed",
        "--uncleaned",
        "--source",
        "alpha",
        "--repo",
        "beta",
    ]);
    assert!(
        conflict_res
            .unwrap_err()
            .to_string()
            .contains("cannot specify both --source"),
        "expected conflict error"
    );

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
        env.set_env("AGENT_NAME", "");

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
        assert!(
            out.contains("marked 1 task artifact cleaned"),
            "cleanup stdout:\n{out}"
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
        env.set_env("AGENT_NAME", "");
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
    leaf_env.set_env("AGENT_NAME", "");

    let hub_root = temp_dir("agent-hub-cleanup-");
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
