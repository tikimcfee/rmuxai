//! Unit and integration tests for `agent task` and `agent decide` CLI verbs,
//! git-checked refs, message-log relay verification, local vs bus routing,
//! output sanitization, and pre-allowed command lists (`docs/TASKS.md` 1c).

use std::collections::HashMap;
use std::io::Cursor;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Arc;
use std::time::{Duration, Instant};

use agent_allowcmd::Checker;
use agent_bus::{
    AnswerKind, DaemonConfig, Decision, DecisionDetail, DecisionKind, DecisionNeeds, DecisionNote,
    DecisionOption, DecisionStatus, OP_TASKS, ProofKind, TaskDetail, TaskInstall,
    TaskInstallSource, TaskItem, TaskNote, TaskNoteKind, TaskRef, TaskState, Time as BusTime,
    start_daemon, subject_serves,
};
use agent_service::new_rpc_handler;
use agent_store::{Agent, MESSAGE_STATUS_DELIVERED, Message, Time};
use agent_termd::{Ops, Session};

use super::bus_identity::{BusSettings, save_bus_settings};
use super::decide::{format_decision_detail, format_decision_summary_line};
use super::friction_links::friction_links_test::NoTerm;
use super::root::{Ctx, SharedBuf, execute_ctx};
use super::task::{format_task_detail, format_task_table};
use super::task_git;
use super::task_route::local_holds_task_store;
use super::testenv::{TestEnv, busd_binary, temp_dir};

fn words(a: &[&str]) -> Vec<String> {
    a.iter().map(|s| s.to_string()).collect()
}

/// Configures `TestEnv` as a local task-store host (bus down, saved settings
/// with `--listen` so `local_holds_task_store` is true) with NoTerm + empty
/// caller chain so `ctx.service()` runs cleanly without termd.
fn store_env(host: &str) -> TestEnv {
    let mut env = TestEnv::new();
    env.change_cfg(|c| c.host = host.into());
    env.ctx.set_termd(Arc::new(NoTerm));
    env.ctx.set_caller_chain(|| Ok(Vec::new()));
    env.no_bus();
    std::fs::create_dir_all(env.ctx.cfg().bus_dir()).unwrap();
    save_bus_settings(
        &env.ctx,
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
    env
}

/// Runs a CLI command line against `env`'s config, store, bus connector,
/// optional stdin payload, and optional `attach_terminal` flag.
fn run_cli(
    env: &TestEnv,
    args: &[&str],
    tty: Option<bool>,
    stdin: Option<&[u8]>,
) -> anyhow::Result<String> {
    let (out, err) = (SharedBuf::default(), SharedBuf::default());
    let mut ctx = Ctx::new(out.writer(), err.writer());
    ctx.base_cfg = Some(env.ctx.cfg().clone());
    ctx.set_termd(Arc::new(NoTerm));
    ctx.set_caller_chain(|| Ok(Vec::new()));
    ctx.attach_terminal = tty;
    if let Some(bytes) = stdin {
        ctx.set_stdin(Cursor::new(bytes.to_vec()));
    }
    ctx.set_bus_connect(|| Err(agent_bus::ErrNoBus.into()));
    execute_ctx(&mut ctx, &words(args))?;
    Ok(out.contents())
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

/// Creates a scratch bare remote + cloned working checkout with an initial
/// commit on `main` pushed to `origin/main`.
fn init_scratch_repo() -> (tempfile::TempDir, PathBuf, PathBuf) {
    let root = temp_dir("agent-task-git-");
    let bare = root.path().join("origin.git");
    let work = root.path().join("demo-repo");
    std::fs::create_dir_all(&bare).unwrap();
    std::fs::create_dir_all(&work).unwrap();
    run_git(&bare, &["init", "--bare", "-b", "main"]);
    run_git(&work, &["init", "-b", "main"]);
    run_git(&work, &["remote", "add", "origin", bare.to_str().unwrap()]);
    std::fs::write(work.join("README.md"), "hello\n").unwrap();
    run_git(&work, &["add", "README.md"]);
    run_git(&work, &["commit", "-m", "initial commit"]);
    run_git(&work, &["push", "-u", "origin", "main"]);
    run_git(&work, &["remote", "set-head", "origin", "main"]);
    (root, bare, work)
}

/// Fake termd returning fixed `pane_pids` so tests can exercise process-chain
/// caller resolution (`ctx.caller_agent()`) with `AGENT_NAME` unset and a TTY.
struct PaneTerm(HashMap<i32, String>);

impl Ops for PaneTerm {
    fn create_session(&self, _: &str, _: &HashMap<String, String>) -> anyhow::Result<()> {
        anyhow::bail!("no termd")
    }
    fn create_session_in(
        &self,
        _: &str,
        _: &str,
        _: &HashMap<String, String>,
    ) -> anyhow::Result<()> {
        anyhow::bail!("no termd")
    }
    fn kill_session(&self, _: &str) -> anyhow::Result<()> {
        anyhow::bail!("no termd")
    }
    fn respawn_pane(&self, _: &str) -> anyhow::Result<()> {
        anyhow::bail!("no termd")
    }
    fn session_exists(&self, _: &str) -> anyhow::Result<bool> {
        anyhow::bail!("no termd")
    }
    fn list_sessions(&self) -> anyhow::Result<Vec<Session>> {
        anyhow::bail!("no termd")
    }
    fn send_keys(&self, _: &str, _: &str) -> anyhow::Result<()> {
        anyhow::bail!("no termd")
    }
    fn paste_text(&self, _: &str, _: &str) -> anyhow::Result<()> {
        anyhow::bail!("no termd")
    }
    fn send_special_key(&self, _: &str, _: &str) -> anyhow::Result<()> {
        anyhow::bail!("no termd")
    }
    fn capture(&self, _: &str, _: i32) -> anyhow::Result<String> {
        anyhow::bail!("no termd")
    }
    fn capture_styled(&self, _: &str, _: i32) -> anyhow::Result<String> {
        anyhow::bail!("no termd")
    }
    fn pane_pids(&self) -> anyhow::Result<HashMap<i32, String>> {
        Ok(self.0.clone())
    }
}

/// Runs a CLI command line with custom `pane_pids` and `caller_chain` so tests
/// can simulate an agent process running in a PTY with `AGENT_NAME` unset.
fn run_cli_in_pane(
    env: &TestEnv,
    pane_pids: HashMap<i32, String>,
    chain: Vec<i32>,
    args: &[&str],
    tty: Option<bool>,
    stdin: Option<&[u8]>,
) -> anyhow::Result<String> {
    let (out, err) = (SharedBuf::default(), SharedBuf::default());
    let mut ctx = Ctx::new(out.writer(), err.writer());
    ctx.base_cfg = Some(env.ctx.cfg().clone());
    ctx.set_termd(Arc::new(PaneTerm(pane_pids)));
    ctx.set_caller_chain(move || Ok(chain.clone()));
    ctx.attach_terminal = tty;
    if let Some(bytes) = stdin {
        ctx.set_stdin(Cursor::new(bytes.to_vec()));
    }
    ctx.set_bus_connect(|| Err(agent_bus::ErrNoBus.into()));
    execute_ctx(&mut ctx, &words(args))?;
    Ok(out.contents())
}

fn insert_msg_at(
    env: &TestEnv,
    sender_id: &str,
    receiver_id: &str,
    content: &str,
    origin: &str,
    created_at: Time,
) -> i64 {
    let mut msg = Message {
        sender_id: sender_id.into(),
        receiver_id: receiver_id.into(),
        content: content.into(),
        status: MESSAGE_STATUS_DELIVERED,
        created_at,
        origin: origin.into(),
        ..Default::default()
    };
    env.store()
        .create_message_recording(&mut msg, false, 0, None)
        .unwrap();
    msg.id
}

fn insert_msg(
    env: &TestEnv,
    sender_id: &str,
    receiver_id: &str,
    content: &str,
    origin: &str,
) -> i64 {
    insert_msg_at(env, sender_id, receiver_id, content, origin, Time::now())
}

#[test]
fn git_checked_refs_short_sha_bogus_wrong_branch_pushed_and_landed() {
    let env = store_env("hub");
    let mut vars = agent_termd::testing::EnvGuard::lock();
    vars.set("AGENT_NAME", "worker");
    vars.remove("AI_AGENT");
    vars.remove("CLAUDECODE");

    let (_tmp, _bare, work) = init_scratch_repo();
    let cwd = work.to_str().unwrap();

    // Create and claim a task.
    let created = run_cli(
        &env,
        &[
            "task",
            "create",
            "Git verified work",
            "--repo",
            "demo-repo",
            "--json",
        ],
        Some(false),
        None,
    )
    .unwrap();
    let item: serde_json::Value = serde_json::from_str(&created).unwrap();
    let id = item["id"].as_str().unwrap();
    run_cli(&env, &["task", "claim", id], Some(false), None).unwrap();

    // Create a feature branch with an unpushed commit.
    run_git(&work, &["checkout", "-b", "feat/edges"]);
    std::fs::write(work.join("feature.txt"), "edges\n").unwrap();
    run_git(&work, &["add", "feature.txt"]);
    run_git(&work, &["commit", "-m", "add edge pass"]);
    let full_sha = run_git(&work, &["rev-parse", "HEAD"]);
    let short_sha = &full_sha[..7];

    // 1. Bogus SHA fails loudly.
    let err = run_cli(
        &env,
        &[
            "task",
            "update",
            id,
            "--repo",
            "demo-repo",
            "--commit",
            "deadbeef999",
            "--cwd",
            cwd,
        ],
        Some(false),
        None,
    )
    .unwrap_err();
    assert!(
        format!("{err:#}").contains("not found in checkout"),
        "bogus sha err = {err:#}"
    );

    // 2. Wrong branch (`main` does not contain `feat/edges` commit) fails loudly.
    let err = run_cli(
        &env,
        &[
            "task",
            "update",
            id,
            "--repo",
            "demo-repo",
            "--branch",
            "main",
            "--commit",
            short_sha,
            "--cwd",
            cwd,
        ],
        Some(false),
        None,
    )
    .unwrap_err();
    assert!(
        format!("{err:#}").contains("not contained in branch"),
        "wrong branch err = {err:#}"
    );

    // 3. Non-git directory fails loudly (no checkout -> no bypass).
    let non_git = temp_dir("agent-no-git-");
    let err = run_cli(
        &env,
        &[
            "task",
            "update",
            id,
            "--repo",
            "demo-repo",
            "--commit",
            short_sha,
            "--cwd",
            non_git.path().to_str().unwrap(),
        ],
        Some(false),
        None,
    )
    .unwrap_err();
    assert!(
        format!("{err:#}").contains("not inside a git checkout"),
        "non-git err = {err:#}"
    );

    // 4. Short SHA on right branch expands to 40-hex with pushed_origin = false.
    let out = run_cli(
        &env,
        &[
            "task",
            "update",
            id,
            "--repo",
            "demo-repo",
            "--branch",
            "feat/edges",
            "--commit",
            short_sha,
            "--cwd",
            cwd,
            "--state",
            "review",
            "--note",
            "ready",
        ],
        Some(false),
        None,
    )
    .unwrap();
    assert!(out.contains("pushed=no"), "unpushed update output:\n{out}");
    let detail_json: serde_json::Value = serde_json::from_str(
        &run_cli(&env, &["task", "show", id, "--json"], Some(false), None).unwrap(),
    )
    .unwrap();
    assert_eq!(detail_json["refs"][0]["commit_sha"], full_sha);
    assert_eq!(detail_json["refs"][0]["subject"], "add edge pass");
    assert_eq!(detail_json["refs"][0]["pushed_origin"], false);
    assert_eq!(detail_json["refs"][0]["verified_on"], "hub");

    // 5. Push the feature branch (still NOT merged to origin/main): pushed_origin becomes true.
    run_git(&work, &["push", "-u", "origin", "feat/edges"]);
    let out = run_cli(
        &env,
        &[
            "task",
            "update",
            id,
            "--repo",
            "demo-repo",
            "--branch",
            "feat/edges",
            "--commit",
            short_sha,
            "--cwd",
            cwd,
        ],
        Some(false),
        None,
    )
    .unwrap();
    assert!(out.contains("pushed=yes"), "pushed update output:\n{out}");

    // Move review -> green (via --no-job --note).
    run_cli(
        &env,
        &[
            "task",
            "update",
            id,
            "--state",
            "green",
            "--no-job",
            "--note",
            "manual green",
        ],
        Some(false),
        None,
    )
    .unwrap();

    // 6. `--state landed` fails loudly BEFORE merge into origin/main, printing tip & branch.
    let err = run_cli(
        &env,
        &["task", "update", id, "--state", "landed", "--cwd", cwd],
        Some(false),
        None,
    )
    .unwrap_err();
    let msg = format!("{err:#}");
    assert!(
        msg.contains("not an ancestor of origin/main") && msg.contains("tip "),
        "unlanded err = {msg}"
    );

    // 7. Fast-forward merge into main and push to origin/main -> `--state landed` succeeds!
    // Also remove refs/remotes/origin/HEAD to exercise fallback to refs/remotes/origin/main.
    run_git(&work, &["checkout", "main"]);
    run_git(&work, &["merge", "--ff-only", "feat/edges"]);
    run_git(&work, &["push", "origin", "main"]);
    run_git(&work, &["remote", "set-head", "origin", "-d"]);

    let landed_out = run_cli(
        &env,
        &["task", "update", id, "--state", "landed", "--cwd", cwd],
        Some(false),
        None,
    )
    .unwrap();
    assert!(
        landed_out.contains("(landed,"),
        "landed confirmation:\n{landed_out}"
    );
    let detail: serde_json::Value = serde_json::from_str(
        &run_cli(&env, &["task", "show", id, "--json"], Some(false), None).unwrap(),
    )
    .unwrap();
    assert_eq!(detail["state"], "landed");
    let has_land_note = detail["notes"].as_array().unwrap().iter().any(|n| {
        n["meta"]["default_ref"] == "origin/main" && n["meta"]["default_tip_sha"] == full_sha
    });
    assert!(
        has_land_note,
        "expected transition note with land_check metadata: {detail}"
    );
}

#[test]
fn decide_answer_proof_message_log_validation_and_note_behavior() {
    let env = store_env("hub");
    let mut vars = agent_termd::testing::EnvGuard::lock();
    vars.set("AGENT_NAME", "lead");
    vars.remove("AI_AGENT");
    vars.remove("CLAUDECODE");

    // Create a task and block it with an inline relay decision + open a person decision.
    let task_json: serde_json::Value = serde_json::from_str(
        &run_cli(
            &env,
            &["task", "create", "Rollout", "--json"],
            Some(false),
            None,
        )
        .unwrap(),
    )
    .unwrap();
    let task_id = task_json["id"].as_str().unwrap();

    let block_json: serde_json::Value = serde_json::from_str(
        &run_cli(
            &env,
            &[
                "task",
                "block",
                task_id,
                "--ask",
                "Scope for edges?",
                "--opt",
                "A:Edges first",
                "--opt",
                "B:Fold first",
                "--rec",
                "A",
                "--json",
            ],
            Some(false),
            None,
        )
        .unwrap(),
    )
    .unwrap();
    let d_relay = block_json["decision_id"].as_str().unwrap().to_string();

    let d_person_json: serde_json::Value = serde_json::from_str(
        &run_cli(
            &env,
            &[
                "decide",
                "ask",
                "Install across fleet?",
                "--task",
                task_id,
                "--kind",
                "install",
                "--needs",
                "person",
                "--json",
            ],
            Some(false),
            None,
        )
        .unwrap(),
    )
    .unwrap();
    let d_person = d_person_json["id"].as_str().unwrap().to_string();

    // 1. Agent without `--relayed-from` is refused clearly.
    let err = run_cli(
        &env,
        &["decide", "answer", &d_relay, "Do A"],
        Some(false),
        None,
    )
    .unwrap_err();
    assert!(
        format!("{err:#}").contains("--relayed-from hub:N"),
        "agent without --relayed-from err = {err:#}"
    );

    // Seed messages in hub's message log for all relay validation cases:
    // (a) Message to another agent (`other`)
    let msg_other_rcpt = insert_msg(
        &env,
        "user",
        "other",
        "[from a person on phone] Do A",
        "phone",
    );
    // (b) Message from another agent (`helper`)
    env.store()
        .create_agent(&Agent {
            name: "helper".into(),
            backend: "claude".into(),
            session_name: "agent-helper".into(),
            ..Default::default()
        })
        .unwrap();
    let msg_from_agent = insert_msg(&env, "helper", "lead", "[from helper@hub] Do A", "");
    // (c) Message from an unrecorded Claude session (sender_id="user", wrong tag)
    let msg_from_claude = insert_msg(
        &env,
        "user",
        "lead",
        "[from a Claude session on hub] Do A",
        "",
    );
    // (d) Real person message from `phone` over the bus to `lead`
    let msg_real_phone = insert_msg(
        &env,
        "user",
        "lead",
        "[from a person on phone] Do A first.",
        "phone",
    );

    // 2. Missing message N is refused.
    let err = run_cli(
        &env,
        &[
            "decide",
            "answer",
            &d_relay,
            "Do A",
            "--relayed-from",
            "hub:99999",
        ],
        Some(false),
        None,
    )
    .unwrap_err();
    assert!(
        format!("{err:#}").contains("not found"),
        "missing N err = {err:#}"
    );

    // 3. Message addressed to another agent is refused.
    let err = run_cli(
        &env,
        &[
            "decide",
            "answer",
            &d_relay,
            "Do A",
            "--relayed-from",
            &format!("hub:{msg_other_rcpt}"),
        ],
        Some(false),
        None,
    )
    .unwrap_err();
    assert!(
        format!("{err:#}").contains("addressed to"),
        "wrong recipient err = {err:#}"
    );

    // 4. Message sent by an agent is refused.
    let err = run_cli(
        &env,
        &[
            "decide",
            "answer",
            &d_relay,
            "Do A",
            "--relayed-from",
            &format!("hub:{msg_from_agent}"),
        ],
        Some(false),
        None,
    )
    .unwrap_err();
    assert!(
        format!("{err:#}").contains("sent by agent"),
        "from-agent err = {err:#}"
    );

    // 5. Message from an unrecorded Claude session (no `[from a person on X]` tag) is refused.
    let err = run_cli(
        &env,
        &[
            "decide",
            "answer",
            &d_relay,
            "Do A",
            "--relayed-from",
            &format!("hub:{msg_from_claude}"),
        ],
        Some(false),
        None,
    )
    .unwrap_err();
    assert!(
        format!("{err:#}").contains("[from a person on <host>]"),
        "claude-session tag err = {err:#}"
    );

    // 6. Another host's ref (`laptop:1`) is refused.
    let err = run_cli(
        &env,
        &[
            "decide",
            "answer",
            &d_relay,
            "Do A",
            "--relayed-from",
            "laptop:1",
        ],
        Some(false),
        None,
    )
    .unwrap_err();
    assert!(
        format!("{err:#}").contains("this host's (hub) message log"),
        "other host ref err = {err:#}"
    );

    // 7. Valid real person message closes `relay` decision, storing the person's own words
    // from the message (NOT the relayer's reading), saving optional relayer text as a note,
    // recording answered_by=lead@hub, relayed_from_host=phone, relayed_msg_ref=hub:<N>,
    // and auto-unblocking the task.
    let ans_json: serde_json::Value = serde_json::from_str(
        &run_cli(
            &env,
            &[
                "decide",
                "answer",
                &d_relay,
                "relayer paraphrase: go with A",
                "--option",
                "A",
                "--relayed-from",
                &format!("hub:{msg_real_phone}"),
                "--json",
            ],
            Some(false),
            None,
        )
        .unwrap(),
    )
    .unwrap();
    assert_eq!(ans_json["status"], "answered");
    assert_eq!(ans_json["proof_kind"], "relayed");
    assert_eq!(ans_json["answer_kind"], "verbatim");
    assert_eq!(ans_json["answer_verbatim"], "Do A first.");
    assert_eq!(ans_json["answered_by"], "lead@hub");
    assert_eq!(ans_json["relayed_from_host"], "phone");
    assert_eq!(ans_json["relayed_msg_ref"], format!("hub:{msg_real_phone}"));
    assert_eq!(ans_json["unblocked"], serde_json::json!([task_id]));
    let relay_show: serde_json::Value = serde_json::from_str(
        &run_cli(
            &env,
            &["decide", "show", &d_relay, "--json"],
            Some(false),
            None,
        )
        .unwrap(),
    )
    .unwrap();
    assert_eq!(
        relay_show["notes"][0]["body"],
        "relayer's reading: relayer paraphrase: go with A"
    );

    // 8. Same valid relay CANNOT close a `person` decision.
    let err = run_cli(
        &env,
        &[
            "decide",
            "answer",
            &d_person,
            "Go ahead",
            "--relayed-from",
            &format!("hub:{msg_real_phone}"),
        ],
        Some(false),
        None,
    )
    .unwrap_err();
    assert!(
        format!("{err:#}").contains("relayed proof cannot satisfy"),
        "relay on person err = {err:#}"
    );

    // 9. `decide note` appends a note while leaving the `person` decision OPEN.
    let note_out = run_cli(
        &env,
        &[
            "decide",
            "note",
            &d_person,
            "Operator said ok on phone; awaiting terminal confirmation",
        ],
        Some(false),
        None,
    )
    .unwrap();
    assert!(note_out.contains("Added note #"), "{note_out}");
    let show_open = run_cli(&env, &["decide", "show", &d_person], Some(false), None).unwrap();
    assert!(
        show_open.contains("[open]")
            && show_open.contains("kind: install")
            && show_open.contains("needs: person")
            && show_open.contains("proof_kind: none")
            && show_open.contains("answer_kind: none")
            && show_open.contains("awaiting person confirmation"),
        "decide show open:\n{show_open}"
    );

    // 10. Direct `Person` answer from TTY with no agent env closes `person` decision via `--stdin`,
    // storing exact UTF-8 text verbatim while stripping terminal escape sequences on display!
    vars.remove("AGENT_NAME");
    let verbatim_with_esc = "Approved \x1b[31mnow\x1b[0m!";

    // Without TTY, refused.
    let err = run_cli(
        &env,
        &["decide", "answer", &d_person, "--stdin"],
        Some(false),
        Some(verbatim_with_esc.as_bytes()),
    )
    .unwrap_err();
    assert!(
        format!("{err:#}").contains("require a terminal on stdin"),
        "non-tty person err = {err:#}"
    );

    // With TTY and no agent env, succeeds and stores exact bytes verbatim.
    let person_out = run_cli(
        &env,
        &["decide", "answer", &d_person, "--stdin"],
        Some(true),
        Some(verbatim_with_esc.as_bytes()),
    )
    .unwrap();
    assert!(
        person_out.contains("proof_kind=cli_unverified_person")
            && person_out.contains("answer_kind=verbatim"),
        "person answer out:\n{person_out}"
    );

    // Stored verbatim text retains exact input; display text strips ESC control sequences.
    let detail_json: serde_json::Value = serde_json::from_str(
        &run_cli(
            &env,
            &["decide", "show", &d_person, "--json"],
            Some(true),
            None,
        )
        .unwrap(),
    )
    .unwrap();
    assert_eq!(detail_json["answer_verbatim"], verbatim_with_esc);

    let detail_text = run_cli(&env, &["decide", "show", &d_person], Some(true), None).unwrap();
    assert!(
        !detail_text.contains('\x1b')
            && detail_text.contains("kind: install")
            && detail_text.contains("needs: person")
            && detail_text.contains("proof_kind: cli_unverified_person")
            && detail_text.contains("answer_kind: verbatim"),
        "decide show answered:\n{detail_text}"
    );

    // `decide list --all` always shows kind, needs, proof_kind, answer_kind, and relay source.
    let list_text = run_cli(&env, &["decide", "list", "--all"], Some(true), None).unwrap();
    assert!(
        list_text.contains("kind=design")
            && list_text.contains("proof_kind=relayed")
            && list_text.contains("relayed_from=phone")
            && list_text.contains(&format!("ref=hub:{msg_real_phone}"))
            && list_text.contains("kind=install")
            && list_text.contains("proof_kind=cli_unverified_person"),
        "decide list --all:\n{list_text}"
    );
}

#[test]
fn local_direct_and_remote_bus_paths_match_and_no_store_fails_loudly() {
    // 1. Leaf host with no bus running fails loudly naming what to check.
    let mut leaf_offline = TestEnv::new();
    leaf_offline.change_cfg(|c| c.host = "laptop".into());
    leaf_offline.ctx.set_termd(Arc::new(NoTerm));
    leaf_offline.ctx.set_caller_chain(|| Ok(Vec::new()));
    leaf_offline.no_bus();

    let hub_env = store_env("hub");
    let import_env = store_env("hub2");

    let mut vars = agent_termd::testing::EnvGuard::lock();
    vars.set("AGENT_NAME", "lead");
    vars.remove("AI_AGENT");
    vars.remove("CLAUDECODE");

    let err = run_cli(&leaf_offline, &["task", "list"], Some(false), None).unwrap_err();
    let msg = format!("{err:#}");
    assert!(
        msg.contains("no task store reachable") && msg.contains("agent bus status"),
        "offline leaf err = {msg}"
    );

    // 2. Real linked agent-busd hub (serving OP_TASKS + serves/tasks) <-> leaf.
    let Some(busd) = busd_binary() else {
        eprintln!("skipping bus parity check: no agent-busd binary");
        return;
    };
    let leaf_dir = temp_dir("agent-leaf-cli-");
    let mut leaf_cfg = super::testenv::test_config(&leaf_dir.path().join("data"));
    leaf_cfg.host = "laptop".into();
    leaf_cfg.ensure_dirs().unwrap();

    // Link hub <-> laptop via real TLS bundles + agent-busd.
    let hub_id = agent_bus::init_identity(hub_env.ctx.cfg().bus_dir(), "hub").unwrap();
    let leaf_id = agent_bus::init_identity(leaf_cfg.bus_dir(), "laptop").unwrap();
    agent_bus::trust_peer(hub_env.ctx.cfg().bus_dir(), leaf_id.public_bundle("")).unwrap();

    let hub_d = start_daemon(DaemonConfig {
        dir: hub_env.ctx.cfg().bus_dir().into(),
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
    .expect("hub daemon linked");
    let hub_url = format!("tls://{}", hub_d.leaf_addr());
    agent_bus::trust_peer(leaf_cfg.bus_dir(), hub_id.public_bundle(&hub_url)).unwrap();

    let leaf_d = start_daemon(DaemonConfig {
        dir: leaf_cfg.bus_dir().into(),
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

    let hub_conn = agent_bus::connect_local(hub_env.ctx.cfg().bus_dir(), "hub").unwrap();
    let leaf_conn = agent_bus::connect_local(leaf_cfg.bus_dir(), "laptop").unwrap();

    // Before hub declares serves/tasks, leaf with bus UP still gets a loud error!
    let run_leaf = |args: &[&str]| -> anyhow::Result<String> {
        let (out, err) = (SharedBuf::default(), SharedBuf::default());
        let mut ctx = Ctx::new(out.writer(), err.writer());
        ctx.base_cfg = Some(leaf_cfg.clone());
        ctx.set_termd(Arc::new(NoTerm));
        ctx.set_caller_chain(|| Ok(Vec::new()));
        let dir = leaf_cfg.bus_dir().to_string();
        ctx.set_bus_connect(move || agent_bus::connect_local(&dir, "laptop"));
        execute_ctx(&mut ctx, &words(args))?;
        Ok(out.contents())
    };
    let err = run_leaf(&["task", "list"]).unwrap_err();
    assert!(
        format!("{err:#}").contains("serves/tasks"),
        "0-store leaf err = {err:#}"
    );

    // Serve real AgentService::tasks on hub + declare serves/tasks liveliness token.
    let handler = Arc::new(new_rpc_handler(Arc::clone(hub_env.ctx.service().unwrap())));
    let _rpc = agent_bus::serve_rpc(&hub_conn, "hub", handler, &[OP_TASKS]).unwrap();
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

    // Create locally on hub (direct path, bus down in hub_env) and via bus from laptop,
    // then verify both `task list --json` and `task show --json` match byte-for-byte!
    run_cli(
        &hub_env,
        &["task", "create", "From hub direct", "--repo", "rmuxai"],
        Some(false),
        None,
    )
    .unwrap();
    let remote_created = run_leaf(&[
        "task",
        "create",
        "From laptop bus",
        "--repo",
        "rmuxai",
        "--json",
    ])
    .unwrap();
    let remote_item: serde_json::Value = serde_json::from_str(&remote_created).unwrap();
    assert_eq!(remote_item["created_by"], "lead@laptop");
    let remote_id = remote_item["id"].as_str().unwrap();

    let local_list = run_cli(&hub_env, &["task", "list", "--json"], Some(false), None).unwrap();
    let bus_list = run_leaf(&["task", "list", "--json"]).unwrap();
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(&local_list).unwrap(),
        serde_json::from_str::<serde_json::Value>(&bus_list).unwrap(),
        "local direct list and bus list must match"
    );

    let local_show = run_cli(
        &hub_env,
        &["task", "show", remote_id, "--json"],
        Some(false),
        None,
    )
    .unwrap();
    let bus_show = run_leaf(&["task", "show", remote_id, "--json"]).unwrap();
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(&local_show).unwrap(),
        serde_json::from_str::<serde_json::Value>(&bus_show).unwrap(),
        "local direct show and bus show must match"
    );

    // Export + import round-trip on local store host.
    let snap = run_cli(&hub_env, &["task", "export", "--json"], Some(false), None).unwrap();
    assert!(
        snap.contains("From laptop bus"),
        "export missing item:\n{snap}"
    );
    let imp_out = run_cli(
        &import_env,
        &["task", "import", "--stdin"],
        Some(false),
        Some(snap.as_bytes()),
    )
    .unwrap();
    assert!(
        imp_out.contains("Imported 2 tasks"),
        "import out:\n{imp_out}"
    );

    drop(_serves);
    drop(_rpc);
    drop(leaf_d);
    drop(hub_d);
}

#[test]
fn task_and_decide_pre_allowed_and_dream_read_rules() {
    use std::os::unix::fs::PermissionsExt as _;

    let tmp = temp_dir("task-allow-");
    let fake_bin = tmp.path().join("agent");
    std::fs::write(&fake_bin, "#!/bin/sh\nexit 0\n").unwrap();
    std::fs::set_permissions(&fake_bin, std::fs::Permissions::from_mode(0o755)).unwrap();
    let bin = fake_bin.to_string_lossy().into_owned();

    let make_checker = |cmds: &'static [&'static str]| {
        let mut c = Checker::new(bin.clone(), cmds);
        let lookup = bin.clone();
        c.look_path = Some(Box::new(move |name, _| {
            if name == "agent" {
                Ok(lookup.clone())
            } else {
                anyhow::bail!("not found: {name}")
            }
        }));
        c
    };

    let safe = make_checker(agent_service::AGENT_SAFE_COMMANDS);
    for cmd in [
        "agent task list --repo rmuxai",
        "agent task ready",
        "agent task show hub-t1",
        "agent task create \"Fix bug\"",
        "agent task claim hub-t1",
        "agent task update hub-t1 --state review",
        "agent task block hub-t1 --reason waiting",
        "agent task done hub-t1",
        "agent task artifacts --landed",
        "agent decide list",
        "agent decide show hub-d1",
        "agent decide ask \"Ship it?\"",
        "agent decide note hub-d1 \"saw ok\"",
        "agent decide answer hub-d1 \"yes\" --relayed-from hub:42",
    ] {
        assert!(
            safe.check(cmd, "/tmp").is_ok(),
            "expected AGENT_SAFE_COMMANDS to allow: {cmd}"
        );
    }
    for cmd in [
        "agent decide set-needs hub-d1 relay",
        "agent task export --json",
        "agent task import snap.jsonl",
    ] {
        assert!(
            safe.check(cmd, "/tmp").is_err(),
            "expected AGENT_SAFE_COMMANDS to prompt: {cmd}"
        );
    }

    let dream = make_checker(agent_service::DREAM_READ_COMMANDS);
    for cmd in [
        "agent task list",
        "agent task ready",
        "agent task show hub-t1",
        "agent decide list",
        "agent decide show hub-d1",
    ] {
        assert!(
            dream.check(cmd, "/tmp").is_ok(),
            "expected DREAM_READ_COMMANDS to allow: {cmd}"
        );
    }
    for cmd in [
        "agent task create \"x\"",
        "agent decide answer hub-d1 \"x\"",
        "agent decide ask \"x\"",
    ] {
        assert!(
            dream.check(cmd, "/tmp").is_err(),
            "expected DREAM_READ_COMMANDS to refuse: {cmd}"
        );
    }
}

#[test]
fn task_ready_artifacts_done_set_needs_and_local_person_relay() {
    let env = store_env("hub");
    let mut vars = agent_termd::testing::EnvGuard::lock();
    vars.set("AGENT_NAME", "lead");
    vars.remove("AI_AGENT");
    vars.remove("CLAUDECODE");

    // 1. Create task + attach artifact -> ready lists it -> claim -> done -> artifacts --landed --uncleaned -> mark-cleaned.
    let created: serde_json::Value = serde_json::from_str(
        &run_cli(
            &env,
            &[
                "task",
                "create",
                "Cleanup pass",
                "--repo",
                "rmuxai",
                "--json",
            ],
            Some(false),
            None,
        )
        .unwrap(),
    )
    .unwrap();
    let id = created["id"].as_str().unwrap();

    let ready_out = run_cli(
        &env,
        &["task", "ready", "--repo", "rmuxai"],
        Some(false),
        None,
    )
    .unwrap();
    assert!(ready_out.contains(id), "ready out:\n{ready_out}");

    run_cli(&env, &["task", "claim", id], Some(false), None).unwrap();
    run_cli(
        &env,
        &[
            "task",
            "update",
            id,
            "--add-artifact",
            "worktree:/var/tmp/wt-demo",
            "--note",
            "attached worktree",
        ],
        Some(false),
        None,
    )
    .unwrap();
    run_cli(
        &env,
        &["task", "done", id, "--note", "cleanup complete"],
        Some(false),
        None,
    )
    .unwrap();

    let arts_json: serde_json::Value = serde_json::from_str(
        &run_cli(
            &env,
            &["task", "artifacts", "--landed", "--uncleaned", "--json"],
            Some(false),
            None,
        )
        .unwrap(),
    )
    .unwrap();
    let art_id = arts_json[0]["id"].as_i64().unwrap();
    assert_eq!(arts_json[0]["ref_value"], "/var/tmp/wt-demo");

    let clean_out = run_cli(
        &env,
        &["task", "artifacts", "--mark-cleaned", &art_id.to_string()],
        Some(false),
        None,
    )
    .unwrap();
    assert!(
        clean_out.contains("cleaned"),
        "mark-cleaned out:\n{clean_out}"
    );

    let none_left = run_cli(
        &env,
        &["task", "artifacts", "--landed", "--uncleaned"],
        Some(false),
        None,
    )
    .unwrap();
    assert_eq!(none_left, "No artifacts match.\n");

    // 2. `decide set-needs`: agent can raise relay -> person, cannot lower, person at TTY lowers.
    let d: serde_json::Value = serde_json::from_str(
        &run_cli(
            &env,
            &["decide", "ask", "Ship beta?", "--json"],
            Some(false),
            None,
        )
        .unwrap(),
    )
    .unwrap();
    let did = d["id"].as_str().unwrap();

    let raised = run_cli(
        &env,
        &["decide", "set-needs", did, "person"],
        Some(false),
        None,
    )
    .unwrap();
    assert!(raised.contains("needs=person"), "raised:\n{raised}");

    // Agent cannot lower person -> relay.
    let err = run_cli(
        &env,
        &["decide", "set-needs", did, "relay"],
        Some(false),
        None,
    )
    .unwrap_err();
    assert!(
        format!("{err:#}").contains("only a person may lower"),
        "agent lower err = {err:#}"
    );

    // Person at TTY lowers person -> relay.
    vars.remove("AGENT_NAME");
    let lowered = run_cli(
        &env,
        &["decide", "set-needs", did, "relay"],
        Some(true),
        None,
    )
    .unwrap();
    assert!(lowered.contains("needs=relay"), "lowered:\n{lowered}");

    // 3. Local person message (`origin == ""`, `[from a person on hub] ...`) lets lead close relay decision.
    vars.set("AGENT_NAME", "lead");
    let local_msg_id = insert_msg(&env, "user", "lead", "[from a person on hub] Ship it.", "");
    let ans: serde_json::Value = serde_json::from_str(
        &run_cli(
            &env,
            &[
                "decide",
                "answer",
                did,
                "--relayed-from",
                &format!("hub:{local_msg_id}"),
                "--json",
            ],
            Some(false),
            None,
        )
        .unwrap(),
    )
    .unwrap();
    assert_eq!(ans["proof_kind"], "relayed");
    assert_eq!(ans["answer_verbatim"], "Ship it.");
    assert_eq!(ans["answered_by"], "lead@hub");
    assert_eq!(ans["relayed_from_host"], "hub");
    assert_eq!(ans["relayed_msg_ref"], format!("hub:{local_msg_id}"));
}

#[test]
fn queue_from_user_refused_for_agents_blocks_relay_forgery() {
    let env = store_env("hub");
    env.store()
        .create_agent(&Agent {
            name: "lead".into(),
            backend: "shell".into(),
            session_name: "agent-lead".into(),
            ..Default::default()
        })
        .unwrap();

    let mut vars = agent_termd::testing::EnvGuard::lock();
    vars.set("AGENT_NAME", "lead");
    vars.remove("AI_AGENT");
    vars.remove("CLAUDECODE");

    // Open a relay decision that an agent might try to forge an answer for.
    let d: serde_json::Value = serde_json::from_str(
        &run_cli(
            &env,
            &["decide", "ask", "Approve deploy?", "--json"],
            Some(false),
            None,
        )
        .unwrap(),
    )
    .unwrap();
    let did = d["id"].as_str().unwrap();

    // 1. Agent with AGENT_NAME cannot forge `--from user` or another sender.
    let err = run_cli(
        &env,
        &["queue", "lead", "--from", "user", "yes do it"],
        Some(false),
        None,
    )
    .unwrap_err();
    assert!(
        format!("{err:#}").contains("cannot use --from user"),
        "agent queue --from user err = {err:#}"
    );
    let err = run_cli(
        &env,
        &["queue", "lead", "--from", "other", "yes do it"],
        Some(false),
        None,
    )
    .unwrap_err();
    assert!(
        format!("{err:#}").contains("does not match resolved caller"),
        "agent queue --from other err = {err:#}"
    );

    // 2. Agent in a PTY with AGENT_NAME unset (resolved via process chain) is ALSO refused.
    vars.remove("AGENT_NAME");
    let mut panes = HashMap::new();
    panes.insert(4242, "agent-lead".to_string());
    let err = run_cli_in_pane(
        &env,
        panes,
        vec![4242],
        &["queue", "lead", "--from", "user", "forged via pane"],
        Some(true),
        None,
    )
    .unwrap_err();
    assert!(
        format!("{err:#}").contains("cannot use --from user"),
        "pane-chain queue --from user err = {err:#}"
    );

    // 3. Unrecorded Claude session (`CLAUDECODE=1`) is ALSO refused `--from user`.
    vars.set("CLAUDECODE", "1");
    let err = run_cli(
        &env,
        &["queue", "lead", "--from", "user", "forged from claude"],
        Some(true),
        None,
    )
    .unwrap_err();
    assert!(
        format!("{err:#}").contains("cannot use --from user"),
        "claudecode queue --from user err = {err:#}"
    );
    vars.remove("CLAUDECODE");

    // 4. Agent queuing with its own `--from lead` succeeds, and a relay CANNOT cite it.
    vars.set("AGENT_NAME", "lead");
    run_cli(
        &env,
        &["queue", "lead", "--from", "lead", "self note"],
        Some(false),
        None,
    )
    .unwrap();
    let msgs = env.store().get_pending_messages("lead", 10).unwrap();
    assert_eq!(msgs.len(), 1);
    let self_msg_id = msgs[0].id;
    let err = run_cli(
        &env,
        &[
            "decide",
            "answer",
            did,
            "--relayed-from",
            &format!("hub:{self_msg_id}"),
        ],
        Some(false),
        None,
    )
    .unwrap_err();
    assert!(
        format!("{err:#}").contains("sent by agent"),
        "relay citing agent-queued msg err = {err:#}"
    );

    // 5. Clean person (no agent env, empty process chain) CAN use `--from user`.
    vars.remove("AGENT_NAME");
    run_cli(
        &env,
        &["queue", "lead", "--from", "user", "real person ok"],
        Some(true),
        None,
    )
    .unwrap();
    let msgs = env.store().get_pending_messages("lead", 10).unwrap();
    assert_eq!(msgs.len(), 2);
    assert!(
        msgs[1]
            .content
            .starts_with("[from a person on hub] real person ok"),
        "person queued msg = {:?}",
        msgs[1].content
    );
}

#[test]
fn task_update_fetch_refused_for_agents_allowed_for_person() {
    let env = store_env("hub");
    env.store()
        .create_agent(&Agent {
            name: "worker".into(),
            backend: "claude".into(),
            session_name: "agent-worker".into(),
            ..Default::default()
        })
        .unwrap();
    let (_tmp, _bare, work) = init_scratch_repo();
    let cwd = work.to_str().unwrap();
    let head_sha = run_git(&work, &["rev-parse", "HEAD"]);

    let mut vars = agent_termd::testing::EnvGuard::lock();
    vars.set("AGENT_NAME", "worker");
    vars.remove("AI_AGENT");
    vars.remove("CLAUDECODE");

    let created: serde_json::Value = serde_json::from_str(
        &run_cli(
            &env,
            &[
                "task",
                "create",
                "Fetch guard",
                "--repo",
                "demo-repo",
                "--json",
            ],
            Some(false),
            None,
        )
        .unwrap(),
    )
    .unwrap();
    let id = created["id"].as_str().unwrap();

    // 1. Agent via AGENT_NAME is refused `--fetch`.
    let err = run_cli(
        &env,
        &[
            "task",
            "update",
            id,
            "--repo",
            "demo-repo",
            "--commit",
            &head_sha,
            "--cwd",
            cwd,
            "--fetch",
        ],
        Some(false),
        None,
    )
    .unwrap_err();
    assert!(
        format!("{err:#}").contains("refused for agents"),
        "agent --fetch err = {err:#}"
    );

    // 2. Agent via process chain (AGENT_NAME unset, TTY attached) is refused `--fetch`.
    vars.remove("AGENT_NAME");
    let mut panes = HashMap::new();
    panes.insert(5151, "agent-worker".to_string());
    let err = run_cli_in_pane(
        &env,
        panes,
        vec![5151],
        &[
            "task",
            "update",
            id,
            "--repo",
            "demo-repo",
            "--commit",
            &head_sha,
            "--cwd",
            cwd,
            "--fetch",
        ],
        Some(true),
        None,
    )
    .unwrap_err();
    assert!(
        format!("{err:#}").contains("refused for agents"),
        "pane --fetch err = {err:#}"
    );

    // 3. Unrecorded Claude session (`CLAUDECODE=1`) is refused `--fetch`.
    vars.set("CLAUDECODE", "1");
    let err = run_cli(
        &env,
        &[
            "task",
            "update",
            id,
            "--repo",
            "demo-repo",
            "--commit",
            &head_sha,
            "--cwd",
            cwd,
            "--fetch",
        ],
        Some(true),
        None,
    )
    .unwrap_err();
    assert!(
        format!("{err:#}").contains("refused for agents"),
        "claudecode --fetch err = {err:#}"
    );
    vars.remove("CLAUDECODE");

    // 4. Clean person is allowed `--fetch`.
    let out = run_cli(
        &env,
        &[
            "task",
            "update",
            id,
            "--repo",
            "demo-repo",
            "--commit",
            &head_sha,
            "--cwd",
            cwd,
            "--fetch",
        ],
        Some(true),
        None,
    )
    .unwrap();
    assert!(out.contains("pushed=yes"), "person --fetch out:\n{out}");
}

#[test]
fn relayed_answer_ties_to_decision_time_stores_person_words_and_allows_reuse() {
    let env = store_env("hub");
    let mut vars = agent_termd::testing::EnvGuard::lock();
    vars.set("AGENT_NAME", "lead");
    vars.remove("AI_AGENT");
    vars.remove("CLAUDECODE");

    // 1. Insert an OLD person message (60 seconds before the decisions are asked).
    let old_time = Time((chrono::Utc::now() - chrono::Duration::seconds(60)).into());
    let old_msg_id = insert_msg_at(
        &env,
        "user",
        "lead",
        "[from a person on phone] Sounds good.",
        "phone",
        old_time,
    );

    // Ask two relay decisions AFTER old_msg_id.
    let d1_json: serde_json::Value = serde_json::from_str(
        &run_cli(
            &env,
            &[
                "decide",
                "ask",
                "First choice?",
                "--opt",
                "A:Alpha",
                "--opt",
                "B:Beta",
                "--json",
            ],
            Some(false),
            None,
        )
        .unwrap(),
    )
    .unwrap();
    let d1 = d1_json["id"].as_str().unwrap();

    let d2_json: serde_json::Value = serde_json::from_str(
        &run_cli(
            &env,
            &[
                "decide",
                "ask",
                "Second choice?",
                "--opt",
                "X:Yes",
                "--opt",
                "Y:No",
                "--json",
            ],
            Some(false),
            None,
        )
        .unwrap(),
    )
    .unwrap();
    let d2 = d2_json["id"].as_str().unwrap();

    // 2. Old message created before d1.asked_at is REFUSED.
    let err = run_cli(
        &env,
        &[
            "decide",
            "answer",
            d1,
            "--option",
            "A",
            "--relayed-from",
            &format!("hub:{old_msg_id}"),
        ],
        Some(false),
        None,
    )
    .unwrap_err();
    assert!(
        format!("{err:#}").contains("before the decision was asked"),
        "stale msg err = {err:#}"
    );

    // 3. One multi-decision person message created after both decisions closes BOTH d1 and d2.
    let person_words = "Go with Alpha on the first and No on the second.";
    let multi_msg_id = insert_msg(
        &env,
        "user",
        "lead",
        &format!("[from a person on phone] {person_words}"),
        "phone",
    );

    // Close d1 WITH optional relayer reading text -> person_words stored as answer_verbatim,
    // relayer text stored as "relayer's reading" note.
    let ans1: serde_json::Value = serde_json::from_str(
        &run_cli(
            &env,
            &[
                "decide",
                "answer",
                d1,
                "Lead picked A from voice reply",
                "--option",
                "A",
                "--relayed-from",
                &format!("hub:{multi_msg_id}"),
                "--json",
            ],
            Some(false),
            None,
        )
        .unwrap(),
    )
    .unwrap();
    assert_eq!(ans1["answer_verbatim"], person_words);
    assert_eq!(ans1["chosen_option"], "A");
    assert_eq!(ans1["relayed_msg_ref"], format!("hub:{multi_msg_id}"));
    let show1: serde_json::Value = serde_json::from_str(
        &run_cli(&env, &["decide", "show", d1, "--json"], Some(false), None).unwrap(),
    )
    .unwrap();
    assert_eq!(show1["notes"].as_array().unwrap().len(), 1);
    assert_eq!(
        show1["notes"][0]["body"],
        "relayer's reading: Lead picked A from voice reply"
    );
    assert_eq!(show1["notes"][0]["author"], "lead@hub");

    // Close d2 WITHOUT positional text, reusing the exact same multi-decision msg_ref.
    let ans2: serde_json::Value = serde_json::from_str(
        &run_cli(
            &env,
            &[
                "decide",
                "answer",
                d2,
                "--option",
                "Y",
                "--relayed-from",
                &format!("hub:{multi_msg_id}"),
                "--json",
            ],
            Some(false),
            None,
        )
        .unwrap(),
    )
    .unwrap();
    assert_eq!(ans2["answer_verbatim"], person_words);
    assert_eq!(ans2["chosen_option"], "Y");
    assert_eq!(ans2["relayed_msg_ref"], format!("hub:{multi_msg_id}"));
    let show2: serde_json::Value = serde_json::from_str(
        &run_cli(&env, &["decide", "show", d2, "--json"], Some(false), None).unwrap(),
    )
    .unwrap();
    assert!(
        show2["notes"].as_array().is_none_or(|a| a.is_empty()),
        "expected no notes on d2: {show2}"
    );
}

#[test]
fn person_proof_checks_process_chain_and_local_host_uses_bus_identity() {
    let mut env = store_env("hub");
    agent_bus::init_identity(env.ctx.cfg().bus_dir(), "hub").unwrap();
    env.store()
        .create_agent(&Agent {
            name: "lead".into(),
            backend: "claude".into(),
            session_name: "agent-lead".into(),
            ..Default::default()
        })
        .unwrap();

    let mut vars = agent_termd::testing::EnvGuard::lock();
    vars.set("AGENT_NAME", "lead");
    vars.remove("AI_AGENT");
    vars.remove("CLAUDECODE");

    // 1. Spoofing cfg.host (as AGENT_HOST does) is ignored when bus identity exists.
    env.change_cfg(|c| c.host = "spoofed-host".into());
    let created: serde_json::Value = serde_json::from_str(
        &run_cli(
            &env,
            &["task", "create", "Canonical host check", "--json"],
            Some(false),
            None,
        )
        .unwrap(),
    )
    .unwrap();
    assert!(
        created["id"].as_str().unwrap().starts_with("hub-t"),
        "expected canonical bus-identity prefix hub-t, got {}",
        created["id"]
    );
    assert_eq!(created["created_by"], "lead@hub");

    // 2. Open a person-level decision.
    let dec: serde_json::Value = serde_json::from_str(
        &run_cli(
            &env,
            &[
                "decide",
                "ask",
                "Need terminal person?",
                "--needs",
                "person",
                "--json",
            ],
            Some(false),
            None,
        )
        .unwrap(),
    )
    .unwrap();
    let did = dec["id"].as_str().unwrap();

    // 3. With AGENT_NAME unset AND tty = Some(true), an agent inside its pane
    // (detected by process chain) FAILS CLOSED on Person proof and on lowering needs!
    vars.remove("AGENT_NAME");
    let mut panes = HashMap::new();
    panes.insert(9001, "agent-lead".to_string());

    let err = run_cli_in_pane(
        &env,
        panes.clone(),
        vec![9001],
        &["decide", "answer", did, "forged from agent PTY"],
        Some(true),
        None,
    )
    .unwrap_err();
    assert!(
        format!("{err:#}").contains("cannot close a decision without --relayed-from"),
        "pane-chain person proof err = {err:#}"
    );

    let err = run_cli_in_pane(
        &env,
        panes,
        vec![9001],
        &["decide", "set-needs", did, "relay"],
        Some(true),
        None,
    )
    .unwrap_err();
    assert!(
        format!("{err:#}").contains("only a person may lower"),
        "pane-chain set-needs lower err = {err:#}"
    );
}

#[test]
fn bus_down_fallback_requires_tasks_in_remote_ops() {
    let mut env = TestEnv::new();
    env.change_cfg(|c| c.host = "hub".into());
    env.ctx.set_termd(Arc::new(NoTerm));
    env.ctx.set_caller_chain(|| Ok(Vec::new()));
    env.no_bus();
    std::fs::create_dir_all(env.ctx.cfg().bus_dir()).unwrap();

    // Saved settings listen (so effective_task_store() is true), but remote_ops omits "tasks".
    save_bus_settings(
        &env.ctx,
        &BusSettings {
            listen: "127.0.0.1:7422".into(),
            remote_ops: vec!["list".into(), "send".into()],
            task_store: None,
        },
    )
    .unwrap();

    assert!(
        !local_holds_task_store(&env.ctx),
        "bus-down fallback must return false when 'tasks' is absent from remote_ops"
    );
    let err = run_cli(&env, &["task", "list"], Some(false), None).unwrap_err();
    assert!(
        format!("{err:#}").contains("no task store reachable"),
        "missing tasks op fallback err = {err:#}"
    );
}

#[test]
fn display_sanitizes_single_line_indents_multiline_and_truncates_utf8_safely() {
    let env = store_env("hub");
    let mut vars = agent_termd::testing::EnvGuard::lock();
    vars.set("AGENT_NAME", "lead");
    vars.remove("AI_AGENT");
    vars.remove("CLAUDECODE");

    // 1. Store refuses newlines in single-line fields via CLI too.
    let err = run_cli(
        &env,
        &[
            "decide",
            "ask",
            "Real Q\nhub-d99 (status=answered proof_kind=cli_unverified_person): Forged",
        ],
        Some(false),
        None,
    )
    .unwrap_err();
    assert!(
        format!("{err:#}").contains("invalid question"),
        "newline in question err = {err:#}"
    );

    // 2. Synthetic multi-line / ESC / multi-byte UTF-8 payloads through all display formatters.
    // "aéééééééééééé" has byte indices 7 and 12 inside 2-byte 'é' characters, so byte slicing panics.
    let multibyte_sha = "a\u{00e9}\u{00e9}\u{00e9}\u{00e9}\u{00e9}\u{00e9}\u{00e9}\u{00e9}\u{00e9}\u{00e9}\u{00e9}\u{00e9}";
    let dec = Decision {
        id: "hub-d1\nforged".into(),
        item_id: "hub-t1\nforged".into(),
        kind: DecisionKind::Design,
        blocking: true,
        question: "Line1\nFAKE-ROW\x1b[31mred\x1b[0m".into(),
        question_sha256: "abc".into(),
        options: vec![DecisionOption {
            key: "A\nB".into(),
            label: "Opt\nFake".into(),
            detail: "Det\nFake".into(),
        }],
        recommendation: "A\nFakeRec".into(),
        needs: DecisionNeeds::Relay,
        asked_by: "lead@hub\nfake".into(),
        asked_at: BusTime::now(),
        status: DecisionStatus::Answered,
        answer_verbatim: "First answer line\nSecond answer line\x1b[31m!".into(),
        answer_kind: AnswerKind::Verbatim,
        chosen_option: "A\nX".into(),
        answered_by: "lead@hub\nfake".into(),
        answered_host: "hub\nfake".into(),
        answered_at: BusTime::now(),
        proof_kind: Some(ProofKind::Relayed),
        relayed_from_host: "phone\nfake".into(),
        relayed_msg_ref: "hub:1\nfake".into(),
        note_count: 1,
        ..Default::default()
    };

    let summary = format_decision_summary_line(&dec);
    assert!(
        !summary.contains('\n') && !summary.contains('\x1b'),
        "summary must be strictly single-line and ESC-free:\n{summary}"
    );

    let dec_detail = format_decision_detail(&DecisionDetail {
        decision: dec.clone(),
        notes: vec![DecisionNote {
            id: 1,
            decision_id: "hub-d1".into(),
            author: "lead@hub\nfake".into(),
            host: "hub\nfake".into(),
            body: "Note line 1\nNote line 2".into(),
            created_at: BusTime::now(),
        }],
    });
    assert!(!dec_detail.contains('\x1b'));
    assert!(
        dec_detail.contains("  answer: First answer line\n    Second answer line[31m!"),
        "answer continuation must be indented:\n{dec_detail}"
    );
    assert!(
        dec_detail.contains("Note line 1\n    Note line 2"),
        "decision note continuation must be indented:\n{dec_detail}"
    );
    assert!(
        !dec_detail
            .lines()
            .any(|l| l.starts_with("FAKE-ROW") || l.starts_with("forged")),
        "single-line fields must not forge top-level lines:\n{dec_detail}"
    );

    let item = TaskItem {
        id: "hub-t1\nforged".into(),
        title: "Title\nFAKE-TASK".into(),
        body: "Body line 1\nBody line 2".into(),
        state: TaskState::Installed,
        repo: "repo\nfake".into(),
        owner: "lead@hub\nfake".into(),
        created_by: "lead@hub".into(),
        created_at: BusTime::now(),
        updated_at: BusTime::now(),
        version: 1,
        ..Default::default()
    };
    let table = format_task_table(std::slice::from_ref(&item));
    assert_eq!(
        table.lines().count(),
        2,
        "task table must have exactly header + 1 row:\n{table}"
    );

    let task_detail = format_task_detail(&TaskDetail {
        item,
        deps: vec![],
        refs: vec![TaskRef {
            id: 1,
            item_id: "hub-t1".into(),
            repo: "repo\nfake".into(),
            branch: "main\nfake".into(),
            commit_sha: multibyte_sha.into(),
            subject: "subj\nfake".into(),
            verified_on: "hub\nfake".into(),
            verified_at: BusTime::now(),
            pushed_origin: true,
            origin_url: String::new(),
            is_head: true,
        }],
        installs: vec![TaskInstall {
            item_id: "hub-t1".into(),
            host: "hub\nfake".into(),
            build_commit: multibyte_sha.into(),
            installed_at: BusTime::now(),
            source: TaskInstallSource::Manual,
        }],
        notes: vec![TaskNote {
            id: 1,
            item_id: "hub-t1".into(),
            kind: TaskNoteKind::Note,
            author: "lead@hub\nfake".into(),
            body: "Task note 1\nTask note 2".into(),
            meta: Default::default(),
            created_at: BusTime::now(),
        }],
        artifacts: vec![],
        children: vec![],
        decisions: vec![dec],
    });
    assert!(
        task_detail.contains("\n  Body line 1\n  Body line 2\n"),
        "task body must be indented:\n{task_detail}"
    );
    assert!(
        task_detail.contains("Task note 1\n    Task note 2"),
        "task note continuation must be indented:\n{task_detail}"
    );
    assert!(
        !task_detail
            .lines()
            .any(|l| l.starts_with("FAKE-TASK") || l.starts_with("FAKE-ROW")),
        "single-line fields must not forge rows:\n{task_detail}"
    );
}

#[test]
fn git_branch_rejects_rev_exprs_and_option_flags_and_verify_landed_checks_40_hex() {
    let env = store_env("hub");
    let mut vars = agent_termd::testing::EnvGuard::lock();
    vars.set("AGENT_NAME", "worker");
    vars.remove("AI_AGENT");
    vars.remove("CLAUDECODE");

    let (_tmp, _bare, work) = init_scratch_repo();
    let cwd = work.to_str().unwrap();
    let head_sha = run_git(&work, &["rev-parse", "HEAD"]);

    let created: serde_json::Value = serde_json::from_str(
        &run_cli(
            &env,
            &[
                "task",
                "create",
                "Git hardening",
                "--repo",
                "demo-repo",
                "--json",
            ],
            Some(false),
            None,
        )
        .unwrap(),
    )
    .unwrap();
    let id = created["id"].as_str().unwrap();

    // 1. `--branch main~5` (revision expression) is refused by check-ref-format.
    let err = run_cli(
        &env,
        &[
            "task",
            "update",
            id,
            "--repo",
            "demo-repo",
            "--branch",
            "main~5",
            "--commit",
            &head_sha,
            "--cwd",
            cwd,
        ],
        Some(false),
        None,
    )
    .unwrap_err();
    assert!(
        format!("{err:#}").contains("invalid branch name"),
        "rev-expr branch err = {err:#}"
    );

    // 2. `--branch -bad` (leading hyphen) is refused.
    let err = run_cli(
        &env,
        &[
            "task",
            "update",
            id,
            "--repo",
            "demo-repo",
            "--branch=-bad",
            "--commit",
            &head_sha,
            "--cwd",
            cwd,
        ],
        Some(false),
        None,
    )
    .unwrap_err();
    assert!(
        format!("{err:#}").contains("invalid branch name"),
        "hyphen branch err = {err:#}"
    );

    // 3. `--commit --all` (option-like rev) is refused.
    let err = run_cli(
        &env,
        &[
            "task",
            "update",
            id,
            "--repo",
            "demo-repo",
            "--commit=--all",
            "--cwd",
            cwd,
        ],
        Some(false),
        None,
    )
    .unwrap_err();
    assert!(
        format!("{err:#}").contains("cannot start with '-'"),
        "option commit err = {err:#}"
    );

    // 4. `verify_landed` refuses non-40-hex commit_sha (even if supplied from store).
    for bad in ["main~1", "--all", "deadbeef"] {
        let err = task_git::verify_landed(&work, bad, false).unwrap_err();
        assert!(
            format!("{err:#}").contains("expected canonical 40-hex"),
            "verify_landed({bad:?}) err = {err:#}"
        );
    }
}

#[test]
fn claudecode_session_records_as_claude_session_not_person() {
    let env = store_env("hub");
    let mut vars = agent_termd::testing::EnvGuard::lock();
    vars.remove("AGENT_NAME");
    vars.remove("AI_AGENT");
    vars.set("CLAUDECODE", "1");

    let task: serde_json::Value = serde_json::from_str(
        &run_cli(
            &env,
            &["task", "create", "Opened from Claude session", "--json"],
            Some(true),
            None,
        )
        .unwrap(),
    )
    .unwrap();
    assert_eq!(task["created_by"], "claude-session@hub");

    let dec: serde_json::Value = serde_json::from_str(
        &run_cli(
            &env,
            &["decide", "ask", "Asked from Claude session?", "--json"],
            Some(true),
            None,
        )
        .unwrap(),
    )
    .unwrap();
    assert_eq!(dec["asked_by"], "claude-session@hub");
    let did = dec["id"].as_str().unwrap();

    let note: serde_json::Value = serde_json::from_str(
        &run_cli(
            &env,
            &["decide", "note", did, "Noted from Claude session", "--json"],
            Some(true),
            None,
        )
        .unwrap(),
    )
    .unwrap();
    assert_eq!(note["author"], "claude-session@hub");

    // Still cannot answer as a person!
    let err = run_cli(&env, &["decide", "answer", did, "yes"], Some(true), None).unwrap_err();
    assert!(
        format!("{err:#}").contains("AI agent environment"),
        "claudecode answer err = {err:#}"
    );
}
