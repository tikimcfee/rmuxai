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
use agent_base::config::TaskCheckConfig;
use agent_bus::{
    AnswerKind, DaemonConfig, Decision, DecisionDetail, DecisionKind, DecisionNeeds, DecisionNote,
    DecisionOption, DecisionStatus, OP_TASKS, ProofKind, TaskDetail, TaskInstall,
    TaskInstallSource, TaskItem, TaskNote, TaskNoteKind, TaskRef, TaskState, start_daemon,
    subject_serves,
};
use agent_service::new_rpc_handler;
use agent_store::{
    Agent, HANDOVER_SENDER, MESSAGE_STATUS_DELIVERED, MESSAGE_STATUS_FAILED,
    MESSAGE_STATUS_HANDOVER, Message, Time,
};
use agent_termd::{Ops, Session};

use super::bus_identity::{BusSettings, save_bus_settings};
use super::decide::{format_decision_detail, format_decision_summary_line};
use super::friction_links::friction_links_test::NoTerm;
use super::root::{Ctx, SharedBuf, execute_ctx};
use super::task::{format_task_detail, format_task_table};
use super::task_route::local_holds_task_store;
use super::task_source;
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
            non_agent_namespaces: None,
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
fn source_checked_refs_short_rev_bogus_wrong_line_published_and_landed() {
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
            "Source verified work",
            "--source",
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

    // Create a feature line with an unpublished revision.
    run_git(&work, &["checkout", "-b", "feat/edges"]);
    std::fs::write(work.join("feature.txt"), "edges\n").unwrap();
    run_git(&work, &["add", "feature.txt"]);
    run_git(&work, &["commit", "-m", "add edge pass"]);
    let full_sha = run_git(&work, &["rev-parse", "HEAD"]);
    let short_sha = &full_sha[..7];

    // 1. Bogus revision fails loudly.
    let err = run_cli(
        &env,
        &[
            "task",
            "update",
            id,
            "--source",
            "demo-repo",
            "--revision",
            "deadbeef999",
            "--cwd",
            cwd,
        ],
        Some(false),
        None,
    )
    .unwrap_err();
    assert!(
        format!("{err:#}").contains("resolving revision")
            && format!("{err:#}").contains("not found in"),
        "bogus rev err = {err:#}"
    );

    // 2. Wrong line (`main` does not contain `feat/edges` revision) fails loudly.
    let err = run_cli(
        &env,
        &[
            "task",
            "update",
            id,
            "--source",
            "demo-repo",
            "--line",
            "main",
            "--revision",
            short_sha,
            "--cwd",
            cwd,
        ],
        Some(false),
        None,
    )
    .unwrap_err();
    assert!(
        format!("{err:#}").contains("not contained on line"),
        "wrong line err = {err:#}"
    );

    // 3. Non-source directory fails loudly (no checkout -> no bypass).
    let non_git = temp_dir("agent-no-git-");
    let err = run_cli(
        &env,
        &[
            "task",
            "update",
            id,
            "--source",
            "demo-repo",
            "--revision",
            short_sha,
            "--cwd",
            non_git.path().to_str().unwrap(),
        ],
        Some(false),
        None,
    )
    .unwrap_err();
    assert!(
        format!("{err:#}").contains("not inside a source checkout"),
        "non-source err = {err:#}"
    );

    // 4. Short revision on right line expands to 40-hex with published = false.
    let out = run_cli(
        &env,
        &[
            "task",
            "update",
            id,
            "--source",
            "demo-repo",
            "--line",
            "feat/edges",
            "--revision",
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
    assert!(
        out.contains("published=no"),
        "unpublished update output:\n{out}"
    );
    let detail_json: serde_json::Value = serde_json::from_str(
        &run_cli(&env, &["task", "show", id, "--json"], Some(false), None).unwrap(),
    )
    .unwrap();
    assert_eq!(detail_json["refs"][0]["revision"], full_sha);
    assert_eq!(detail_json["refs"][0]["subject"], "add edge pass");
    assert_eq!(detail_json["refs"][0]["published"], false);
    assert_eq!(detail_json["refs"][0]["verified_on"], "hub");

    // 5. Publish the feature line (still NOT merged to origin/main): published becomes true.
    run_git(&work, &["push", "-u", "origin", "feat/edges"]);
    let out = run_cli(
        &env,
        &[
            "task",
            "update",
            id,
            "--source",
            "demo-repo",
            "--line",
            "feat/edges",
            "--revision",
            short_sha,
            "--cwd",
            cwd,
        ],
        Some(false),
        None,
    )
    .unwrap();
    assert!(
        out.contains("published=yes"),
        "published update output:\n{out}"
    );

    // Move review -> green: agent is refused `--no-job`; interactive person at TTY succeeds.
    let agent_no_job_err = run_cli(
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
    .unwrap_err();
    assert!(
        format!("{agent_no_job_err:#}").contains("agent run --task"),
        "agent --no-job err = {agent_no_job_err:#}"
    );
    vars.remove("AGENT_NAME");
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
        Some(true),
        None,
    )
    .unwrap();
    vars.set("AGENT_NAME", "worker");

    // 6. `--state landed` fails loudly BEFORE merge into origin/main, printing tip & line.
    let err = run_cli(
        &env,
        &["task", "update", id, "--state", "landed", "--cwd", cwd],
        Some(false),
        None,
    )
    .unwrap_err();
    let msg = format!("{err:#}");
    assert!(
        msg.contains("not contained in published default line origin/main") && msg.contains("tip "),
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
        n["meta"]["published_line"] == "origin/main" && n["meta"]["published_tip"] == full_sha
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

    let mut hub_env = store_env("hub");
    hub_env.change_cfg(|c| {
        c.tasks
            .checks
            .insert("demo-repo".into(), TaskCheckConfig::by_name("demo-check"));
    });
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
    let leaf_dir = super::testenv::socket_temp_dir("tlc-", "data/bus/bus.sock");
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
        &["task", "create", "From hub direct", "--source", "rmuxai"],
        Some(false),
        None,
    )
    .unwrap();
    let remote_created = run_leaf(&[
        "task",
        "create",
        "From laptop bus",
        "--source",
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
        "agent task list --source rmuxai",
        "agent task ready",
        "agent task show hub-t1",
        "agent task create \"Fix bug\"",
        "agent task claim hub-t1",
        "agent task update hub-t1 --state review",
        "agent task check hub-t1 --job 17",
        "agent task land-check --source rmuxai",
        "agent task install-check",
        "agent task install-check hub-t1 --host laptop",
        "agent task block hub-t1 --reason waiting",
        "agent task done hub-t1",
        "agent task artifacts --landed",
        "agent decide list",
        "agent decide show hub-d1",
        "agent decide ask \"Ship it?\"",
        "agent decide note hub-d1 \"saw ok\"",
        "agent decide answer hub-d1 \"yes\" --relayed-from hub:42",
        "agent decide record \"Use neutral terms?\" --relayed-from hub:42",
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
        "agent task config show",
        "agent task config checks set rmuxai rmuxai-check",
        "agent task config checks set rmuxai rmuxai-check --pin",
        "agent task config checks rm rmuxai",
        "agent task config sources set rmuxai /srv/rmuxai",
        "agent task config sources rm rmuxai",
        "agent task config floors set install person",
        "agent task record-install hub-t1 --host laptop --revision 1234567",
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
        "agent decide record \"x\" \"y\"",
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
                "--source",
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
        &["task", "ready", "--source", "rmuxai"],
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
            "checkout:/var/tmp/wt-demo",
            "--note",
            "attached checkout",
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

/// Stores the copy a long message is handed over in by hook, carrying
/// message `of` (0: none), as the service's type_handover does.
fn insert_handover_copy(env: &TestEnv, receiver_id: &str, content: &str, of: i64) -> i64 {
    let mut msg = Message {
        sender_id: HANDOVER_SENDER.into(),
        receiver_id: receiver_id.into(),
        content: content.into(),
        status: MESSAGE_STATUS_DELIVERED,
        created_at: Time::now(),
        handover_of: of,
        ..Default::default()
    };
    env.store().create_message(&mut msg).unwrap();
    msg.id
}

/// A person's long message reaches a lead as a short line, its whole text
/// handed over from a copy. Citing the copy relays the person's message
/// (friction #97), as citing the message itself does; a copy of an agent's
/// message, or one that names no message, is refused.
#[test]
fn relay_follows_a_handover_copy_to_the_persons_message() {
    let env = store_env("hub");
    let mut vars = agent_termd::testing::EnvGuard::lock();
    vars.set("AGENT_NAME", "lead");
    vars.remove("AI_AGENT");
    vars.remove("CLAUDECODE");
    let ask = |q: &str| -> String {
        let d: serde_json::Value = serde_json::from_str(
            &run_cli(&env, &["decide", "ask", q, "--json"], Some(false), None).unwrap(),
        )
        .unwrap();
        d["id"].as_str().unwrap().to_string()
    };
    let answer = |did: &str, msg_ref: String| {
        run_cli(
            &env,
            &[
                "decide",
                "answer",
                did,
                "--relayed-from",
                &msg_ref,
                "--json",
            ],
            Some(false),
            None,
        )
        .map(|out| serde_json::from_str::<serde_json::Value>(&out).unwrap())
    };
    let long = format!(
        "[from a person on hub] Ship it.\n{}",
        "and why, at length\n".repeat(200)
    );

    // The copy: accepted, recorded as the person's own message.
    let did = ask("Ship beta?");
    let person = insert_msg(&env, "user", "lead", &long, "");
    let copy = insert_handover_copy(&env, "lead", &long, person);
    let ans = answer(&did, format!("hub:{copy}")).unwrap();
    assert_eq!(ans["proof_kind"], "relayed");
    assert_eq!(ans["relayed_msg_ref"], format!("hub:{person}"));
    assert_eq!(ans["relayed_from_host"], "hub");
    assert!(
        ans["answer_verbatim"]
            .as_str()
            .is_some_and(|a| a.starts_with("Ship it.\n")),
        "{ans}"
    );

    // The message itself: accepted too.
    let did = ask("Ship gamma?");
    let person = insert_msg(&env, "user", "lead", &long, "");
    insert_handover_copy(&env, "lead", &long, person);
    let ans = answer(&did, format!("hub:{person}")).unwrap();
    assert_eq!(ans["relayed_msg_ref"], format!("hub:{person}"));

    // A copy of an agent's message: refused as the agent's.
    let did = ask("Ship delta?");
    let agents = format!("[from worker@hub] {long}");
    let from_agent = insert_msg(&env, "worker", "lead", &agents, "");
    let copy = insert_handover_copy(&env, "lead", &agents, from_agent);
    let err = format!("{:#}", answer(&did, format!("hub:{copy}")).unwrap_err());
    assert!(
        err.contains(&format!(
            "message #{from_agent} (which handover copy #{copy} carried) was sent by agent \"worker\", not a person"
        )),
        "agent copy err = {err}"
    );

    // A copy made after the question, of a message from before it: refused
    // by the message's own time.
    let earlier = Time((chrono::Utc::now() - chrono::Duration::hours(1)).into());
    let before = insert_msg_at(&env, "user", "lead", &long, "", earlier);
    let copy = insert_handover_copy(&env, "lead", &long, before);
    let err = format!("{:#}", answer(&did, format!("hub:{copy}")).unwrap_err());
    assert!(
        err.contains(&format!(
            "message #{before} (which handover copy #{copy} carried) was created at"
        )) && err.contains("before the decision was asked"),
        "earlier message's copy err = {err}"
    );

    // A copy that names no message (stored before copies named theirs):
    // refused, naming the message it most likely carried.
    let person = insert_msg(&env, "user", "lead", &long, "");
    let old = insert_handover_copy(&env, "lead", &long, 0);
    let err = format!("{:#}", answer(&did, format!("hub:{old}")).unwrap_err());
    assert!(
        err.contains(&format!(
            "message #{old} is the copy a long message was handed over in, and names no one message"
        )) && err.contains(&format!("cite hub:{person} ")),
        "old copy err = {err}"
    );
    // With nothing to go by, it says where the number shows.
    let batch = insert_handover_copy(&env, "lead", "2 messages arrived ...", 0);
    let err = format!("{:#}", answer(&did, format!("hub:{batch}")).unwrap_err());
    assert!(err.contains("headed `--- #N`"), "batch copy err = {err}");
    // A copy its hook never handed over (failed, or still awaiting it):
    // the agent saw only the first line, so it is refused.
    let person = insert_msg(&env, "user", "lead", &long, "");
    for status in [MESSAGE_STATUS_FAILED, MESSAGE_STATUS_HANDOVER] {
        let copy = insert_handover_copy(&env, "lead", &long, person);
        env.store()
            .update_message_status(copy, status.clone())
            .unwrap();
        let err = format!("{:#}", answer(&did, format!("hub:{copy}")).unwrap_err());
        assert!(
            err.contains(&format!(
                "message #{copy} is the copy a long message was handed over in, but its hook never handed it over (status {status})"
            )) && err.contains(&format!("then cite hub:{person}")),
            "unhanded copy err = {err}"
        );
    }
    // Another agent's copy is refused before it is followed.
    let elsewhere = insert_msg(&env, "user", "other", &long, "");
    let copy = insert_handover_copy(&env, "other", &long, elsewhere);
    let err = format!("{:#}", answer(&did, format!("hub:{copy}")).unwrap_err());
    assert!(
        err.contains(&format!("message #{copy} was addressed to \"other\"")),
        "other agent's copy err = {err}"
    );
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
fn task_update_refresh_refused_for_agents_allowed_for_person() {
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
                "Refresh guard",
                "--source",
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

    // 1. Agent via AGENT_NAME is refused `--refresh`.
    let err = run_cli(
        &env,
        &[
            "task",
            "update",
            id,
            "--source",
            "demo-repo",
            "--revision",
            &head_sha,
            "--cwd",
            cwd,
            "--refresh",
        ],
        Some(false),
        None,
    )
    .unwrap_err();
    assert!(
        format!("{err:#}").contains("refused for agents"),
        "agent --refresh err = {err:#}"
    );

    // 2. Agent via process chain (AGENT_NAME unset, TTY attached) is refused `--refresh`.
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
            "--source",
            "demo-repo",
            "--revision",
            &head_sha,
            "--cwd",
            cwd,
            "--refresh",
        ],
        Some(true),
        None,
    )
    .unwrap_err();
    assert!(
        format!("{err:#}").contains("refused for agents"),
        "pane --refresh err = {err:#}"
    );

    // 3. Unrecorded Claude session (`CLAUDECODE=1`) is refused `--refresh`.
    vars.set("CLAUDECODE", "1");
    let err = run_cli(
        &env,
        &[
            "task",
            "update",
            id,
            "--source",
            "demo-repo",
            "--revision",
            &head_sha,
            "--cwd",
            cwd,
            "--refresh",
        ],
        Some(true),
        None,
    )
    .unwrap_err();
    assert!(
        format!("{err:#}").contains("refused for agents"),
        "claudecode --refresh err = {err:#}"
    );
    vars.remove("CLAUDECODE");

    // 3b. Non-TTY caller without agent env is ALSO refused `--refresh` (terminal required).
    let err = run_cli(
        &env,
        &[
            "task",
            "update",
            id,
            "--source",
            "demo-repo",
            "--revision",
            &head_sha,
            "--cwd",
            cwd,
            "--refresh",
        ],
        Some(false),
        None,
    )
    .unwrap_err();
    assert!(
        format!("{err:#}").contains("interactive person at a terminal"),
        "non-tty --refresh err = {err:#}"
    );

    // 4. Clean person at an interactive terminal is allowed `--refresh`.
    let out = run_cli(
        &env,
        &[
            "task",
            "update",
            id,
            "--source",
            "demo-repo",
            "--revision",
            &head_sha,
            "--cwd",
            cwd,
            "--refresh",
        ],
        Some(true),
        None,
    )
    .unwrap();
    assert!(
        out.contains("published=yes"),
        "person --refresh out:\n{out}"
    );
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
            non_agent_namespaces: None,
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
        asked_at: agent_bus::time_now(),
        status: DecisionStatus::Answered,
        answer_verbatim: "First answer line\nSecond answer line\x1b[31m!".into(),
        answer_kind: AnswerKind::Verbatim,
        chosen_option: "A\nX".into(),
        answered_by: "lead@hub\nfake".into(),
        answered_host: "hub\nfake".into(),
        answered_at: agent_bus::time_now(),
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
            created_at: agent_bus::time_now(),
        }],
        shared_msg_decisions: vec![],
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
        source: "source\nfake".into(),
        owner: "lead@hub\nfake".into(),
        created_by: "lead@hub".into(),
        created_at: agent_bus::time_now(),
        updated_at: agent_bus::time_now(),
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
            source: "source\nfake".into(),
            line: "main\nfake".into(),
            revision: multibyte_sha.into(),
            subject: "subj\nfake".into(),
            verified_on: "hub\nfake".into(),
            verified_at: agent_bus::time_now(),
            published: true,
            source_url: String::new(),
            is_head: true,
        }],
        installs: vec![TaskInstall {
            item_id: "hub-t1".into(),
            host: "hub\nfake".into(),
            build_revision: multibyte_sha.into(),
            installed_at: agent_bus::time_now(),
            source: TaskInstallSource::Manual,
        }],
        notes: vec![TaskNote {
            id: 1,
            item_id: "hub-t1".into(),
            kind: TaskNoteKind::Note,
            author: "lead@hub\nfake".into(),
            body: "Task note 1\nTask note 2".into(),
            meta: Default::default(),
            created_at: agent_bus::time_now(),
        }],
        artifacts: vec![],
        children: vec![],
        decisions: vec![dec],
        registered_check: None,
        ..Default::default()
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
fn source_line_rejects_rev_exprs_and_option_flags_and_verify_landed_checks_40_hex() {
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
                "Source hardening",
                "--source",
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

    // 1. `--line main~5` (revision expression) is refused by line validation.
    let err = run_cli(
        &env,
        &[
            "task",
            "update",
            id,
            "--source",
            "demo-repo",
            "--line",
            "main~5",
            "--revision",
            &head_sha,
            "--cwd",
            cwd,
        ],
        Some(false),
        None,
    )
    .unwrap_err();
    assert!(
        format!("{err:#}").contains("invalid line name"),
        "rev-expr line err = {err:#}"
    );

    // 2. `--line -bad` (leading hyphen) is refused.
    let err = run_cli(
        &env,
        &[
            "task",
            "update",
            id,
            "--source",
            "demo-repo",
            "--line=-bad",
            "--revision",
            &head_sha,
            "--cwd",
            cwd,
        ],
        Some(false),
        None,
    )
    .unwrap_err();
    assert!(
        format!("{err:#}").contains("invalid line name"),
        "hyphen line err = {err:#}"
    );

    // 3. `--revision --all` (option-like rev) is refused.
    let err = run_cli(
        &env,
        &[
            "task",
            "update",
            id,
            "--source",
            "demo-repo",
            "--revision=--all",
            "--cwd",
            cwd,
        ],
        Some(false),
        None,
    )
    .unwrap_err();
    assert!(
        format!("{err:#}").contains("cannot start with '-'"),
        "option revision err = {err:#}"
    );

    // 4. `verify_landed` refuses non-40-hex revision (even if supplied from store).
    let src = task_source::open_source(cwd).unwrap();
    let expected_url = task_source::required_remote_url(&src).unwrap();
    for bad in ["main~1", "--all", "deadbeef"] {
        let err = task_source::verify_landed(&src, bad, &expected_url, None).unwrap_err();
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

/// Runs a CLI command line with custom `run_cwd` and plain execution (`run_systemd = ""`),
/// returning `(stdout, stderr)` or `(Err, stderr)`.
fn run_cli_with_cwd(env: &TestEnv, cwd: &Path, args: &[&str]) -> (anyhow::Result<String>, String) {
    let (out, err) = (SharedBuf::default(), SharedBuf::default());
    let mut ctx = Ctx::new(out.writer(), err.writer());
    ctx.base_cfg = Some(env.ctx.cfg().clone());
    ctx.set_termd(Arc::new(NoTerm));
    ctx.set_caller_chain(|| Ok(Vec::new()));
    ctx.attach_terminal = Some(false);
    ctx.run_cwd = Some(cwd.to_string_lossy().into_owned());
    ctx.run_systemd = Some(String::new());
    ctx.set_bus_connect(|| Err(agent_bus::ErrNoBus.into()));
    let res = execute_ctx(&mut ctx, &words(args)).map(|()| out.contents());
    (res, err.contents())
}

fn write_script(dir: &Path, name: &str, body: &str) -> PathBuf {
    let path = dir.join(name);
    agent_base::util::write_exec_script(&path, body, 0o755).unwrap();
    path
}

#[test]
fn run_task_clean_exit0_moves_review_to_green_and_show_prints_columns() {
    let mut env = store_env("hub");
    env.change_cfg(|c| {
        c.tasks
            .checks
            .insert("demo-repo".into(), TaskCheckConfig::by_name("demo-check"));
    });
    let mut vars = agent_termd::testing::EnvGuard::lock();
    vars.set("AGENT_NAME", "worker");
    vars.remove("AI_AGENT");
    vars.remove("CLAUDECODE");

    let (_tmp, _bare, work) = init_scratch_repo();
    let work_canon = std::fs::canonicalize(&work).unwrap();
    let work_str = work_canon.to_str().unwrap();

    // Add a .gitignore and an ignored file to prove ignored files do NOT mark dirty.
    std::fs::write(work.join(".gitignore"), "*.ignored\n").unwrap();
    run_git(&work, &["add", ".gitignore"]);
    run_git(&work, &["commit", "-m", "add gitignore"]);
    run_git(&work, &["push", "origin", "main"]);
    std::fs::write(work.join("scratch.ignored"), "ignored build output\n").unwrap();
    let head_sha = run_git(&work, &["rev-parse", "HEAD"]);

    // Separate caller cwd holding the helper script (simulates script outside worktree).
    let caller_dir = temp_dir("agent-run-caller-");
    let caller_canon = std::fs::canonicalize(caller_dir.path()).unwrap();
    let marker = caller_canon.join("ran_pwd_and_args.txt");
    let check_sh = write_script(
        &caller_canon,
        "check.sh",
        &format!(
            "#!/bin/sh\npwd > {}\nprintf '%s\\n' \"$*\" >> {}\n",
            marker.display(),
            marker.display()
        ),
    );
    // Promote `check.sh` as `demo-check` via `agent run --promote`.
    let (prom_res, prom_err) = run_cli_with_cwd(
        &env,
        &caller_canon,
        &[
            "run",
            "--promote",
            check_sh.to_str().unwrap(),
            "--as",
            "demo-check",
        ],
    );
    prom_res.unwrap_or_else(|e| panic!("promote failed: {e:#}\n{prom_err}"));

    // Create task, attach head ref, move to `review`.
    let created: serde_json::Value = serde_json::from_str(
        &run_cli(
            &env,
            &[
                "task",
                "create",
                "Run-to-green task",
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
    run_cli(&env, &["task", "claim", id], Some(false), None).unwrap();
    run_cli(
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
            &head_sha,
            "--cwd",
            work_str,
            "--state",
            "review",
        ],
        Some(false),
        None,
    )
    .unwrap();

    // 0a. Running the UNPROMOTED plain path `check.sh` leaves task in `review` and adds a check note.
    let (plain_res, plain_err) = run_cli_with_cwd(
        &env,
        &caller_canon,
        &[
            "run",
            "--no-protect",
            "--task",
            id,
            "--dir",
            work_str,
            "check.sh",
        ],
    );
    plain_res.unwrap_or_else(|e| panic!("plain run failed: {e:#}\n{plain_err}"));
    assert!(
        plain_err.contains("recorded check note") && plain_err.contains("plain script"),
        "expected plain-script check note stderr:\n{plain_err}"
    );
    let after_plain: serde_json::Value = serde_json::from_str(
        &run_cli(&env, &["task", "show", id, "--json"], Some(false), None).unwrap(),
    )
    .unwrap();
    assert_eq!(after_plain["state"], "review");

    // 0b. Even a local file in `cwd` named `demo-check` (same basename as the promoted script!)
    // resolves as a plain file (`promoted == ""`), NOT a promoted-by-name run, and stays in `review`.
    let decoy = write_script(&caller_canon, "demo-check", "#!/bin/sh\nexit 0\n");
    let (decoy_res, decoy_err) = run_cli_with_cwd(
        &env,
        &caller_canon,
        &[
            "run",
            "--no-protect",
            "--task",
            id,
            "--dir",
            work_str,
            "demo-check",
        ],
    );
    decoy_res.unwrap_or_else(|e| panic!("decoy run failed: {e:#}\n{decoy_err}"));
    std::fs::remove_file(&decoy).unwrap();
    let j_decoy: serde_json::Value = serde_json::from_str(
        &run_cli(&env, &["run", "--show", "2", "--json"], Some(false), None).unwrap(),
    )
    .unwrap();
    assert_eq!(j_decoy["promoted"], "");
    let after_decoy: serde_json::Value = serde_json::from_str(
        &run_cli(&env, &["task", "show", id, "--json"], Some(false), None).unwrap(),
    )
    .unwrap();
    assert_eq!(after_decoy["state"], "review");

    // 1. Run the PROMOTED script by name (`demo-check`) with explicit `--dir DIR` from
    // outside the source directory; script must run in DIR with no arguments.
    let (res, err_out) = run_cli_with_cwd(
        &env,
        &caller_canon,
        &[
            "run",
            "--no-protect",
            "--task",
            id,
            "--dir",
            work_str,
            "demo-check",
        ],
    );
    res.unwrap_or_else(|e| panic!("agent run --task failed: {e:#}\nstderr:\n{err_out}"));
    assert!(
        err_out.contains("moved task") && err_out.contains("review -> green"),
        "expected green notice on stderr:\n{err_out}"
    );

    let recorded_lines: Vec<String> = std::fs::read_to_string(&marker)
        .unwrap()
        .lines()
        .map(str::to_string)
        .collect();
    assert_eq!(recorded_lines[0], work_str, "script must run in DIR");
    assert_eq!(recorded_lines[1], "", "no script args passed with --task");

    // Verify `agent run --show 3` (JSON and text) records promoted name, both cwds, and source/task columns.
    let show_json: serde_json::Value = serde_json::from_str(
        &run_cli(&env, &["run", "--show", "3", "--json"], Some(false), None).unwrap(),
    )
    .unwrap();
    assert_eq!(show_json["cwd"], caller_canon.to_str().unwrap());
    assert_eq!(show_json["source_dir"], work_str);
    assert_eq!(show_json["source"], "demo-repo");
    assert_eq!(show_json["revision"], head_sha);
    assert_eq!(show_json["local_changes"], 0);
    assert_eq!(show_json["task_item_id"], id);
    assert_eq!(show_json["promoted"], "demo-check");
    assert_eq!(show_json["exit_code"], 0);
    assert_eq!(show_json["not_run"], false);
    let script_sha = show_json["sha256"].as_str().unwrap().to_string();

    let show_text = run_cli(&env, &["run", "--show", "3"], Some(false), None).unwrap();
    assert!(
        show_text.contains("Promoted: demo-check")
            && show_text.contains(&format!("Task:     {id}"))
            && show_text.contains(&format!("Source:   {work_str} (demo-repo)"))
            && show_text.contains(&format!("Revision: {head_sha} (no local changes)")),
        "agent run --show text:\n{show_text}"
    );

    // Verify task moved to `green`, recorded `green_revision`, and appended a `check` note.
    let detail: serde_json::Value = serde_json::from_str(
        &run_cli(&env, &["task", "show", id, "--json"], Some(false), None).unwrap(),
    )
    .unwrap();
    assert_eq!(detail["state"], "green");
    assert_eq!(detail["green_revision"], head_sha);
    let check_note = detail["notes"]
        .as_array()
        .unwrap()
        .iter()
        .rfind(|n| n["kind"] == "check")
        .expect("check note missing");
    assert!(
        check_note["body"].as_str().unwrap().contains("hub:3")
            && check_note["body"]
                .as_str()
                .unwrap()
                .contains("promoted demo-check")
            && check_note["body"]
                .as_str()
                .unwrap()
                .contains(&script_sha[..12]),
        "check note body = {}",
        check_note["body"]
    );
    assert_eq!(check_note["meta"]["job_host"], "hub");
    assert_eq!(check_note["meta"]["promoted_script"], "demo-check");
    assert_eq!(check_note["meta"]["sha256"], script_sha);
    assert_eq!(check_note["meta"]["source_dir"], work_str);
    assert_eq!(check_note["meta"]["cwd"], caller_canon.to_str().unwrap());

    // 2. Omitting `--dir` defaults to `cwd` when `cwd` matches the item's head revision source URL.
    let created2: serde_json::Value = serde_json::from_str(
        &run_cli(
            &env,
            &[
                "task",
                "create",
                "Default cwd check",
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
    let id2 = created2["id"].as_str().unwrap();
    run_cli(&env, &["task", "claim", id2], Some(false), None).unwrap();
    run_cli(
        &env,
        &[
            "task",
            "update",
            id2,
            "--repo",
            "demo-repo",
            "--branch",
            "main",
            "--commit",
            &head_sha,
            "--cwd",
            work_str,
            "--state",
            "review",
        ],
        Some(false),
        None,
    )
    .unwrap();
    let (res2, err2) = run_cli_with_cwd(
        &env,
        &work_canon,
        &["run", "--no-protect", "--task", id2, "demo-check"],
    );
    res2.unwrap_or_else(|e| panic!("default cwd run failed: {e:#}\nstderr:\n{err2}"));
    let detail2: serde_json::Value = serde_json::from_str(
        &run_cli(&env, &["task", "show", id2, "--json"], Some(false), None).unwrap(),
    )
    .unwrap();
    assert_eq!(detail2["state"], "green");

    // 3. Task in a repo with NO registered check stays `review` and note explains how to register one.
    let created3: serde_json::Value = serde_json::from_str(
        &run_cli(
            &env,
            &[
                "task",
                "create",
                "Unregistered repo task",
                "--repo",
                "other-repo",
                "--json",
            ],
            Some(false),
            None,
        )
        .unwrap(),
    )
    .unwrap();
    let id3 = created3["id"].as_str().unwrap();
    run_cli(&env, &["task", "claim", id3], Some(false), None).unwrap();
    run_cli(
        &env,
        &[
            "task",
            "update",
            id3,
            "--repo",
            "other-repo",
            "--branch",
            "main",
            "--commit",
            &head_sha,
            "--cwd",
            work_str,
            "--state",
            "review",
        ],
        Some(false),
        None,
    )
    .unwrap();
    let (res3, err3) = run_cli_with_cwd(
        &env,
        &caller_canon,
        &[
            "run",
            "--no-protect",
            "--task",
            id3,
            "--dir",
            work_str,
            "demo-check",
        ],
    );
    res3.unwrap();
    assert!(
        err3.contains("no registered check") && err3.contains("agent task config checks set"),
        "unregistered repo stderr:\n{err3}"
    );
    let detail3: serde_json::Value = serde_json::from_str(
        &run_cli(&env, &["task", "show", id3, "--json"], Some(false), None).unwrap(),
    )
    .unwrap();
    assert_eq!(detail3["state"], "review");
}

#[test]
fn run_task_non_passing_cases_leave_state_and_record_check_notes() {
    let mut env = store_env("hub");
    env.change_cfg(|c| {
        c.tasks
            .checks
            .insert("demo-repo".into(), TaskCheckConfig::by_name("demo-check"));
    });
    let mut vars = agent_termd::testing::EnvGuard::lock();
    vars.set("AGENT_NAME", "worker");
    vars.remove("AI_AGENT");
    vars.remove("CLAUDECODE");

    let (_tmp, _bare, work) = init_scratch_repo();
    let work_canon = std::fs::canonicalize(&work).unwrap();
    let work_str = work_canon.to_str().unwrap();
    let head_sha = run_git(&work, &["rev-parse", "HEAD"]);

    let scripts = temp_dir("agent-run-scripts-");
    let scripts_dir = std::fs::canonicalize(scripts.path()).unwrap();
    let fail_sh = write_script(&scripts_dir, "fail.sh", "#!/bin/sh\nexit 2\n");
    let ok_sh = write_script(&scripts_dir, "ok.sh", "#!/bin/sh\nexit 0\n");
    let dirty_sh = write_script(
        &scripts_dir,
        "dirty.sh",
        "#!/bin/sh\necho dirty > created_during_run.txt\n",
    );
    let move_head_sh = write_script(
        &scripts_dir,
        "move_head.sh",
        "#!/bin/sh\necho moved > moved.txt\ngit add moved.txt\nGIT_AUTHOR_NAME=T GIT_AUTHOR_EMAIL=t@example.invalid GIT_COMMITTER_NAME=T GIT_COMMITTER_EMAIL=t@example.invalid git commit -q -m 'moved head'\n",
    );
    let promote_as_check = |file: &Path| {
        let (r, e) = run_cli_with_cwd(
            &env,
            &scripts_dir,
            &[
                "run",
                "--promote",
                file.to_str().unwrap(),
                "--as",
                "demo-check",
                "--force",
            ],
        );
        r.unwrap_or_else(|err| panic!("promote {}: {err:#}\n{e}", file.display()));
    };

    // Create task in `in_progress` with head_sha attached.
    let created: serde_json::Value = serde_json::from_str(
        &run_cli(
            &env,
            &[
                "task",
                "create",
                "Negative check cases",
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
    run_cli(&env, &["task", "claim", id], Some(false), None).unwrap();
    run_cli(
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
            &head_sha,
            "--cwd",
            work_str,
        ],
        Some(false),
        None,
    )
    .unwrap();

    // 1. Item NOT in `review` (`in_progress`): clean exit 0 registered check only records a check note.
    promote_as_check(&ok_sh);
    let (res, _) = run_cli_with_cwd(
        &env,
        &scripts_dir,
        &[
            "run",
            "--no-protect",
            "--task",
            id,
            "--dir",
            work_str,
            "demo-check",
        ],
    );
    res.unwrap();
    let det: serde_json::Value = serde_json::from_str(
        &run_cli(&env, &["task", "show", id, "--json"], Some(false), None).unwrap(),
    )
    .unwrap();
    assert_eq!(det["state"], "in_progress");
    assert_eq!(
        det["notes"].as_array().unwrap().last().unwrap()["kind"],
        "check"
    );

    // Move task to `review`.
    run_cli(
        &env,
        &["task", "update", id, "--state", "review"],
        Some(false),
        None,
    )
    .unwrap();

    // 2. Non-zero exit leaves state `review` and records check note; exit code preserved.
    promote_as_check(&fail_sh);
    let (res, _) = run_cli_with_cwd(
        &env,
        &scripts_dir,
        &[
            "run",
            "--no-protect",
            "--task",
            id,
            "--dir",
            work_str,
            "demo-check",
        ],
    );
    let err = res.unwrap_err();
    let exit_err = err
        .downcast_ref::<super::exit::ExitError>()
        .expect("expected ExitError");
    assert_eq!(exit_err.code, 2);
    let det: serde_json::Value = serde_json::from_str(
        &run_cli(&env, &["task", "show", id, "--json"], Some(false), None).unwrap(),
    )
    .unwrap();
    assert_eq!(det["state"], "review");
    assert!(
        det["notes"].as_array().unwrap().last().unwrap()["body"]
            .as_str()
            .unwrap()
            .contains("exit code 2")
    );

    // 3. Tree dirty BEFORE run (untracked file counts as dirty!) leaves state `review`.
    promote_as_check(&ok_sh);
    let untracked = work_canon.join("untracked_src.rs");
    std::fs::write(&untracked, "fn stray() {}\n").unwrap();
    let (res, _) = run_cli_with_cwd(
        &env,
        &scripts_dir,
        &[
            "run",
            "--no-protect",
            "--task",
            id,
            "--dir",
            work_str,
            "demo-check",
        ],
    );
    res.unwrap();
    std::fs::remove_file(&untracked).unwrap();
    let det: serde_json::Value = serde_json::from_str(
        &run_cli(&env, &["task", "show", id, "--json"], Some(false), None).unwrap(),
    )
    .unwrap();
    assert_eq!(det["state"], "review");
    let last_job: serde_json::Value = serde_json::from_str(
        &run_cli(&env, &["run", "--show", "3", "--json"], Some(false), None).unwrap(),
    )
    .unwrap();
    assert_eq!(last_job["local_changes"], 1);
    assert!(
        det["notes"].as_array().unwrap().last().unwrap()["body"]
            .as_str()
            .unwrap()
            .contains("local changes")
    );

    // 4. Local changes appearing DURING run leave state `review` and record check note.
    promote_as_check(&dirty_sh);
    let (res, _) = run_cli_with_cwd(
        &env,
        &scripts_dir,
        &[
            "run",
            "--no-protect",
            "--task",
            id,
            "--dir",
            work_str,
            "demo-check",
        ],
    );
    res.unwrap();
    std::fs::remove_file(work_canon.join("created_during_run.txt")).unwrap();
    let det: serde_json::Value = serde_json::from_str(
        &run_cli(&env, &["task", "show", id, "--json"], Some(false), None).unwrap(),
    )
    .unwrap();
    assert_eq!(det["state"], "review");
    let j4: serde_json::Value = serde_json::from_str(
        &run_cli(&env, &["run", "--show", "4", "--json"], Some(false), None).unwrap(),
    )
    .unwrap();
    assert_eq!(j4["local_changes"], 1);

    // 5. Revision moved DURING run marks local_changes=1, leaves state `review`, and records check note.
    promote_as_check(&move_head_sh);
    let (res, _) = run_cli_with_cwd(
        &env,
        &scripts_dir,
        &[
            "run",
            "--no-protect",
            "--task",
            id,
            "--dir",
            work_str,
            "demo-check",
        ],
    );
    res.unwrap();
    let det: serde_json::Value = serde_json::from_str(
        &run_cli(&env, &["task", "show", id, "--json"], Some(false), None).unwrap(),
    )
    .unwrap();
    assert_eq!(det["state"], "review");
    let j5: serde_json::Value = serde_json::from_str(
        &run_cli(&env, &["run", "--show", "5", "--json"], Some(false), None).unwrap(),
    )
    .unwrap();
    assert_eq!(j5["local_changes"], 1);
    assert!(
        j5["note"].as_str().unwrap().contains("revision changed"),
        "j5 note = {}",
        j5["note"]
    );

    // 6. Clean source dir at a DIFFERENT revision (now on the new revision created above != head_sha)
    // leaves state `review` and records revision mismatch check note.
    promote_as_check(&ok_sh);
    let new_head = run_git(&work_canon, &["rev-parse", "HEAD"]);
    assert_ne!(new_head, head_sha);
    let (res, _) = run_cli_with_cwd(
        &env,
        &scripts_dir,
        &[
            "run",
            "--no-protect",
            "--task",
            id,
            "--dir",
            work_str,
            "demo-check",
        ],
    );
    res.unwrap();
    let det: serde_json::Value = serde_json::from_str(
        &run_cli(&env, &["task", "show", id, "--json"], Some(false), None).unwrap(),
    )
    .unwrap();
    assert_eq!(det["state"], "review");
    let j6: serde_json::Value = serde_json::from_str(
        &run_cli(&env, &["run", "--show", "6", "--json"], Some(false), None).unwrap(),
    )
    .unwrap();
    assert_eq!(j6["local_changes"], 0);
    assert_eq!(j6["revision"], new_head);
    assert!(
        det["notes"].as_array().unwrap().last().unwrap()["body"]
            .as_str()
            .unwrap()
            .contains("does not match head revision")
    );
}

#[test]
fn run_task_wrong_source_or_non_source_cwd_without_dir_refused() {
    let env = store_env("hub");
    let mut vars = agent_termd::testing::EnvGuard::lock();
    vars.set("AGENT_NAME", "worker");
    vars.remove("AI_AGENT");
    vars.remove("CLAUDECODE");

    let (_tmp_a, _bare_a, repo_a) = init_scratch_repo();
    let (_tmp_b, _bare_b, repo_b) = init_scratch_repo();
    let non_git = temp_dir("agent-run-nongit-");
    let sha_a = run_git(&repo_a, &["rev-parse", "HEAD"]);

    let ok_b = write_script(&repo_b, "ok.sh", "#!/bin/sh\nexit 0\n");
    let ok_ng = write_script(non_git.path(), "ok.sh", "#!/bin/sh\nexit 0\n");

    let created: serde_json::Value = serde_json::from_str(
        &run_cli(
            &env,
            &[
                "task",
                "create",
                "Repo match check",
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
    run_cli(&env, &["task", "claim", id], Some(false), None).unwrap();
    run_cli(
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
            &sha_a,
            "--cwd",
            repo_a.to_str().unwrap(),
            "--state",
            "review",
        ],
        Some(false),
        None,
    )
    .unwrap();

    // 1. Wrong-source cwd without `--dir` is refused loudly before running anything.
    let (res, _) = run_cli_with_cwd(
        &env,
        &repo_b,
        &["run", "--no-protect", "--task", id, ok_b.to_str().unwrap()],
    );
    let err = res.unwrap_err();
    let msg = format!("{err:#}");
    assert!(
        msg.contains("does not match") && msg.contains("--dir"),
        "wrong-source err = {msg}"
    );

    // 2. Non-source cwd without `--dir` is refused loudly, even with the
    // source's checkout registered: run --task builds where it runs, and
    // agents don't write to the registered one (friction #90 keeps to the
    // read-only commands).
    vars.remove("AGENT_NAME");
    run_cli(
        &env,
        &[
            "task",
            "config",
            "sources",
            "set",
            "demo-repo",
            repo_a.to_str().unwrap(),
        ],
        Some(true),
        None,
    )
    .unwrap();
    vars.set("AGENT_NAME", "worker");
    let (res, err) = run_cli_with_cwd(
        &env,
        non_git.path(),
        &["run", "--no-protect", "--task", id, ok_ng.to_str().unwrap()],
    );
    let msg = format!("{:#}", res.unwrap_err());
    assert!(
        msg.contains("not inside a source directory") && msg.contains("--dir"),
        "non-source err = {msg}"
    );
    assert!(!err.contains("registered checkout"), "stderr = {err}");

    // 3. `--dir` without `--task` is refused.
    let (res, _) = run_cli_with_cwd(
        &env,
        &repo_a,
        &[
            "run",
            "--no-protect",
            "--dir",
            repo_a.to_str().unwrap(),
            ok_b.to_str().unwrap(),
        ],
    );
    assert!(format!("{:#}", res.unwrap_err()).contains("--dir goes with --task"));

    // Zero jobs were created because every refusal happened before launch.
    assert!(env.store().list_jobs(true).unwrap().is_empty());
}

#[test]
fn run_task_remote_bus_verifies_host_and_unreachable_store_hints_task_check() {
    let Some(busd) = busd_binary() else {
        eprintln!("skipping remote run --task bus test: no agent-busd binary");
        return;
    };

    let mut hub_env = store_env("hub");
    hub_env.change_cfg(|c| {
        c.tasks
            .checks
            .insert("demo-repo".into(), TaskCheckConfig::by_name("demo-check"));
    });
    let leaf_dir = super::testenv::socket_temp_dir("tlr-", "data/bus/bus.sock");
    let mut leaf_cfg = super::testenv::test_config(&leaf_dir.path().join("data"));
    leaf_cfg.host = "laptop".into();
    leaf_cfg.ensure_dirs().unwrap();

    let mut vars = agent_termd::testing::EnvGuard::lock();
    vars.set("AGENT_NAME", "worker");
    vars.remove("AI_AGENT");
    vars.remove("CLAUDECODE");

    let (_tmp, _bare, work) = init_scratch_repo();
    let work_canon = std::fs::canonicalize(&work).unwrap();
    let work_str = work_canon.to_str().unwrap();
    let head_sha = run_git(&work_canon, &["rev-parse", "HEAD"]);
    let scripts_dir = temp_dir("agent-leaf-scripts-");
    let ok_sh = write_script(scripts_dir.path(), "ok.sh", "#!/bin/sh\nexit 0\n");

    // Link hub <-> laptop via real TLS identities and agent-busd.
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
    .expect("hub daemon");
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

    // Create two review tasks on hub with head_sha attached.
    let make_review_task = |title: &str| -> String {
        let created: serde_json::Value = serde_json::from_str(
            &run_cli(
                &hub_env,
                &["task", "create", title, "--repo", "demo-repo", "--json"],
                Some(false),
                None,
            )
            .unwrap(),
        )
        .unwrap();
        let id = created["id"].as_str().unwrap().to_string();
        run_cli(&hub_env, &["task", "claim", &id], Some(false), None).unwrap();
        run_cli(
            &hub_env,
            &[
                "task",
                "update",
                &id,
                "--repo",
                "demo-repo",
                "--branch",
                "main",
                "--commit",
                &head_sha,
                "--cwd",
                work_str,
                "--state",
                "review",
            ],
            Some(false),
            None,
        )
        .unwrap();
        id
    };
    let t1 = make_review_task("Offline then task-check");
    let t2 = make_review_task("Direct remote bus run");

    let run_leaf = |cfg: &agent_base::config::Config,
                    online: bool,
                    args: &[&str]|
     -> (anyhow::Result<String>, String) {
        let (out, err) = (SharedBuf::default(), SharedBuf::default());
        let mut ctx = Ctx::new(out.writer(), err.writer());
        ctx.base_cfg = Some(cfg.clone());
        ctx.set_termd(Arc::new(NoTerm));
        ctx.set_caller_chain(|| Ok(Vec::new()));
        ctx.attach_terminal = Some(false);
        ctx.run_cwd = Some(scripts_dir.path().to_string_lossy().into_owned());
        ctx.run_systemd = Some(String::new());
        if online {
            let dir = cfg.bus_dir().to_string();
            ctx.set_bus_connect(move || agent_bus::connect_local(&dir, "laptop"));
        } else {
            ctx.set_bus_connect(|| Err(agent_bus::ErrNoBus.into()));
        }
        let res = execute_ctx(&mut ctx, &words(args)).map(|()| out.contents());
        (res, err.contents())
    };

    // Promote `ok.sh` as `demo-check` on the leaf host so it runs as a promoted check by name.
    let (prom_res, prom_err) = run_leaf(
        &leaf_cfg,
        false,
        &[
            "run",
            "--promote",
            ok_sh.to_str().unwrap(),
            "--as",
            "demo-check",
        ],
    );
    prom_res.unwrap_or_else(|e| panic!("leaf promote failed: {e:#}\n{prom_err}"));

    // 1. Store unreachable on leaf: job still runs and is recorded locally with all git/task
    // columns (including promoted name), and stderr prints the `agent task check <id> --job 1` hint.
    let (res, err_out) = run_leaf(
        &leaf_cfg,
        false,
        &[
            "run",
            "--no-protect",
            "--task",
            &t1,
            "--dir",
            work_str,
            "demo-check",
        ],
    );
    res.unwrap_or_else(|e| panic!("offline leaf run failed: {e:#}\nstderr:\n{err_out}"));
    let expected_cmd = format!("agent task check {t1} --job 1");
    assert!(
        err_out.contains("was not recorded") && err_out.contains(&expected_cmd),
        "expected re-send hint naming {expected_cmd:?} in stderr:\n{err_out}"
    );
    let (show_res, _) = run_leaf(&leaf_cfg, false, &["run", "--show", "1", "--json"]);
    let j1: serde_json::Value = serde_json::from_str(&show_res.unwrap()).unwrap();
    assert_eq!(j1["revision"], head_sha);
    assert_eq!(j1["local_changes"], 0);
    assert_eq!(j1["task_item_id"], t1);
    assert_eq!(j1["promoted"], "demo-check");

    // 2. Re-send from leaf over real bus with `agent task check <t1> --job 1`:
    // moves t1 review -> green with verified host `laptop:1`.
    let (chk_res, _) = run_leaf(&leaf_cfg, true, &["task", "check", &t1, "--job", "1"]);
    let chk_out = chk_res.unwrap();
    assert!(
        chk_out.contains("moved review -> green"),
        "task check out:\n{chk_out}"
    );
    let det1: serde_json::Value = serde_json::from_str(
        &run_cli(
            &hub_env,
            &["task", "show", &t1, "--json"],
            Some(false),
            None,
        )
        .unwrap(),
    )
    .unwrap();
    assert_eq!(det1["state"], "green");
    let note1 = det1["notes"].as_array().unwrap().last().unwrap();
    assert_eq!(note1["meta"]["job_host"], "laptop");
    assert_eq!(note1["meta"]["promoted_script"], "demo-check");
    assert!(
        note1["body"].as_str().unwrap().contains("laptop:1")
            && note1["body"]
                .as_str()
                .unwrap()
                .contains("promoted demo-check"),
        "note1 = {}",
        note1["body"]
    );

    // 3. Direct remote `agent run --task` over real bus — even if leaf's `cfg.host`
    // is spoofed, the store records `laptop:2` from the bus-verified mTLS caller host!
    let mut spoofed_leaf = leaf_cfg.clone();
    spoofed_leaf.host = "spoofed".into();
    let (res2, err2) = run_leaf(
        &spoofed_leaf,
        true,
        &[
            "run",
            "--no-protect",
            "--task",
            &t2,
            "--dir",
            work_str,
            "demo-check",
        ],
    );
    res2.unwrap_or_else(|e| panic!("remote bus run failed: {e:#}\nstderr:\n{err2}"));
    let det2: serde_json::Value = serde_json::from_str(
        &run_cli(
            &hub_env,
            &["task", "show", &t2, "--json"],
            Some(false),
            None,
        )
        .unwrap(),
    )
    .unwrap();
    assert_eq!(det2["state"], "green");
    let note2 = det2["notes"].as_array().unwrap().last().unwrap();
    assert_eq!(note2["meta"]["job_host"], "laptop");
    assert_eq!(note2["meta"]["job_ref"], "laptop:2");
    assert_eq!(note2["meta"]["promoted_script"], "demo-check");
    assert!(
        note2["body"].as_str().unwrap().contains("laptop:2"),
        "note2 = {}",
        note2["body"]
    );

    drop(_serves);
    drop(_rpc);
    drop(leaf_d);
    drop(hub_d);
}

/// A Ctx standing a process at `chain`, under the panes `panes`, with a
/// terminal on stdin or not.
fn ctx_in_pane(env: &TestEnv, panes: &HashMap<i32, String>, chain: Vec<i32>, tty: bool) -> Ctx {
    ctx_in_pane_err(env, panes, chain, tty, &SharedBuf::default())
}

/// ctx_in_pane, its stderr going to `err`.
fn ctx_in_pane_err(
    env: &TestEnv,
    panes: &HashMap<i32, String>,
    chain: Vec<i32>,
    tty: bool,
    err: &SharedBuf,
) -> Ctx {
    let mut ctx = Ctx::new(SharedBuf::default().writer(), err.writer());
    ctx.base_cfg = Some(env.ctx.cfg().clone());
    ctx.set_cfg(env.ctx.cfg().clone());
    ctx.set_store(Arc::clone(env.ctx.store().unwrap()));
    ctx.set_termd(Arc::new(PaneTerm(panes.clone())));
    ctx.set_caller_chain(move || Ok(chain.clone()));
    ctx.attach_terminal = Some(tty);
    ctx.set_bus_connect(|| Err(agent_bus::ErrNoBus.into()));
    ctx
}

/// Friction #88: agy runs an agent's commands on a terminal of their own,
/// and an agent can clear AGENT_NAME, AI_AGENT and CLAUDECODE. Under its
/// pane it is still the agent: no person (send --force refused), its
/// messages tagged as its own, and such a message no person's words for
/// `decide answer --relayed-from`. A person at a terminal outside any agent's
/// pane is still a person.
#[test]
fn agent_in_its_pane_with_a_terminal_and_no_agent_env_is_no_person() {
    let env = store_env("hub");
    let mut vars = agent_termd::testing::EnvGuard::lock();
    vars.remove("AGENT_NAME");
    vars.remove("AI_AGENT");
    vars.remove("CLAUDECODE");
    env.store()
        .create_agent(&Agent {
            name: "worker".into(),
            backend: "agy".into(),
            session_name: "agent-worker".into(),
            ..Default::default()
        })
        .unwrap();
    let panes = HashMap::from([(9001, "agent-worker".to_string())]);
    // The command, its shell on agy's own terminal, agy, the pane's shell.
    let under_agy = vec![4243, 4242, 9001];

    let agent = ctx_in_pane(&env, &panes, under_agy.clone(), true);
    assert!(!agent.is_person());
    assert_eq!(super::send::sender_id(&agent), "worker");
    let tagged = super::send::from_agent(&agent, "yes, install it");
    assert_eq!(tagged, "[from worker@hub] yes, install it");

    let person = ctx_in_pane(&env, &panes, vec![4243, 4242], true);
    assert!(person.is_person());
    assert_eq!(super::send::sender_id(&person), "user");
    assert_eq!(
        super::send::from_agent(&person, "yes"),
        "[from a person on hub] yes"
    );
    assert!(!ctx_in_pane(&env, &panes, vec![4243], false).is_person());

    let err = run_cli_in_pane(
        &env,
        panes.clone(),
        under_agy,
        &["send", "--force", "lead", "1"],
        Some(true),
        None,
    )
    .unwrap_err();
    assert_eq!(
        format!("{err:#}"),
        "--force needs a person at a terminal; agents answer dialogs through a person (agent approve/deny)"
    );

    // The agent's message, as send logs it, relayed by the lead it went to.
    let msg = insert_msg(&env, &super::send::sender_id(&agent), "lead", &tagged, "");
    vars.set("AGENT_NAME", "lead");
    let dec: serde_json::Value = serde_json::from_str(
        &run_cli(
            &env,
            &["decide", "ask", "Install?", "--kind", "install", "--json"],
            Some(false),
            None,
        )
        .unwrap(),
    )
    .unwrap();
    let err = run_cli(
        &env,
        &[
            "decide",
            "answer",
            dec["id"].as_str().unwrap(),
            "yes",
            "--relayed-from",
            &format!("hub:{msg}"),
        ],
        Some(false),
        None,
    )
    .unwrap_err();
    assert!(
        format!("{err:#}").contains("was sent by agent \"worker\", not a person"),
        "relayed agent message err = {err:#}"
    );
}

/// A person's phone services (a systemd user unit; a root service running
/// `agent send` as the person) send to leads with no terminal and the agent
/// environment cleared, from under no pane. Their messages must stay
/// `[from a person on HOST]`, which a relay accepts, or the person's
/// decision relays break, even with other agents' panes about.
#[test]
fn a_service_outside_every_pane_sends_as_a_person() {
    let env = store_env("hub");
    let mut vars = agent_termd::testing::EnvGuard::lock();
    for v in [
        "AGENT_NAME",
        "AI_AGENT",
        "CLAUDECODE",
        "G3D_TERMD_NS",
        "G3D_SESSION",
    ] {
        vars.remove(v);
    }
    env.store()
        .create_agent(&Agent {
            name: "worker".into(),
            backend: "agy".into(),
            session_name: "agent-worker".into(),
            ..Default::default()
        })
        .unwrap();
    let panes = HashMap::from([(9001, "agent-worker".to_string())]);
    // The service, then pid 1: no pane on the way, nor in its cgroup.
    let service = ctx_in_pane(&env, &panes, vec![4242, 1], false);
    service.set_cgroup_leaf(|_| None);
    assert_eq!(service.caller_walk(), super::root::Walk::Silent);
    assert_eq!(service.caller_unverified(), None);
    let sender = super::send::sender_id(&service);
    assert_eq!(sender, "user");
    let tagged = super::send::from_agent(&service, "yes, go");
    assert_eq!(tagged, "[from a person on hub] yes, go");

    // The lead relays it.
    vars.set("AGENT_NAME", "lead");
    let dec: serde_json::Value = serde_json::from_str(
        &run_cli(&env, &["decide", "ask", "Go?", "--json"], Some(false), None).unwrap(),
    )
    .unwrap();
    let msg = insert_msg(&env, &sender, "lead", &tagged, "");
    let out = run_cli(
        &env,
        &[
            "decide",
            "answer",
            dec["id"].as_str().unwrap(),
            "--relayed-from",
            &format!("hub:{msg}"),
        ],
        Some(false),
        None,
    );
    assert!(out.is_ok(), "relay of the service's message: {out:?}");
}

/// The review of #88: a walk that couldn't tell is never a person. A caller
/// that makes it fail (termd unreadable, its ancestors unreadable) is
/// "unverified": not a person, its messages tagged `[from an unverified
/// caller on HOST]`, which no relay takes as a person's words. No `$HOME`
/// (no Claude Code registry) no longer stops the walk before the panes. No
/// termd socket at all is a finished walk: still a person.
#[test]
fn a_walk_that_cannot_tell_is_never_a_person() {
    let env = store_env("hub");
    let mut vars = agent_termd::testing::EnvGuard::lock();
    vars.remove("AGENT_NAME");
    vars.remove("AI_AGENT");
    vars.remove("CLAUDECODE");
    env.store()
        .create_agent(&Agent {
            name: "worker".into(),
            backend: "agy".into(),
            session_name: "agent-worker".into(),
            ..Default::default()
        })
        .unwrap();
    let panes = HashMap::from([(9001, "agent-worker".to_string())]);
    let force = words(&["send", "--force", "lead", "1"]);

    let unreadable_termd = ctx_in_pane(&env, &panes, vec![4243, 9001], true);
    unreadable_termd.set_walk_panes(|| anyhow::bail!("termd at /x: connection refused"));
    let unreadable_chain = ctx_in_pane(&env, &panes, vec![], true);
    unreadable_chain.set_caller_chain(|| anyhow::bail!("ps failed"));
    for (what, mut ctx) in [
        ("termd unreadable", unreadable_termd),
        ("ancestors unreadable", unreadable_chain),
    ] {
        assert!(!ctx.is_person(), "{what}");
        assert!(ctx.caller_unverified().is_some(), "{what}");
        assert_eq!(
            super::send::from_agent(&ctx, "hi"),
            "[from an unverified caller on hub] hi",
            "{what}"
        );
        let err = execute_ctx(&mut ctx, &force).unwrap_err();
        assert!(
            format!("{err:#}").contains("--force needs a person")
                && format!("{err:#}").contains("couldn't tell who runs this"),
            "{what}: {err:#}"
        );
    }

    // send says why it tagged a message unverified, on stderr.
    let err_buf = SharedBuf::default();
    let mut unverified = ctx_in_pane_err(&env, &panes, vec![4243, 9001], true, &err_buf);
    unverified.set_walk_panes(|| anyhow::bail!("termd at /x: connection refused"));
    let _ = execute_ctx(&mut unverified, &words(&["send", "lead", "hi"]));
    assert!(
        err_buf.contents().contains(
            "sent as from an unverified caller, which no relay takes as a person's words: couldn't tell who runs this (reading termd's terminals: termd at /x: connection refused)"
        ),
        "send stderr = {}",
        err_buf.contents()
    );

    // An orphan: its parents reach a reaper, never the pane, but the
    // process itself is in the pane's terminal cgroup (as `agent` reads
    // it: its own pid, then its parents).
    let orphan = ctx_in_pane(&env, &panes, vec![4242], true);
    let me = std::process::id() as i32;
    orphan.set_cgroup_leaf(move |p| match p {
        p if p == me || p == 9001 => Some("g3d-termd-agents-1.service/term-3".into()),
        4242 => Some("g3d-termd-agents-1.service/holder".into()),
        _ => None,
    });
    assert_eq!(
        orphan.caller_walk(),
        super::root::Walk::Named("worker".into())
    );
    assert!(!orphan.is_person());
    assert_eq!(
        super::send::from_agent(&orphan, "hi"),
        "[from worker@hub] hi"
    );

    // No HOME: the pane still names the agent.
    vars.remove("HOME");
    vars.remove("CLAUDE_CONFIG_DIR");
    let no_home = ctx_in_pane(&env, &panes, vec![4243, 9001], true);
    assert_eq!(
        no_home.caller_walk(),
        super::root::Walk::Named("worker".into())
    );
    assert!(!no_home.is_person());

    // No termd socket anywhere: no agent pane can exist, so a person.
    let no_termd = ctx_in_pane(&env, &panes, vec![4243, 4242], true);
    no_termd.set_walk_panes(|| Ok(HashMap::new()));
    assert!(no_termd.is_person());
    assert_eq!(
        super::send::from_agent(&no_termd, "hi"),
        "[from a person on hub] hi"
    );

    // --termd-ns (or RMUXAI_TERMD_NS) adds a namespace; the agents one stays.
    assert_eq!(
        super::root::walk_namespaces("scratch"),
        vec!["agents", "scratch"]
    );
    assert_eq!(super::root::walk_namespaces("agents"), vec!["agents"]);

    // An unverified caller's message is no person's words to relay.
    let msg = insert_msg(
        &env,
        "user",
        "lead",
        "[from an unverified caller on hub] yes",
        "",
    );
    vars.set("AGENT_NAME", "lead");
    let dec: serde_json::Value = serde_json::from_str(
        &run_cli(
            &env,
            &["decide", "ask", "Install?", "--kind", "install", "--json"],
            Some(false),
            None,
        )
        .unwrap(),
    )
    .unwrap();
    let err = run_cli(
        &env,
        &[
            "decide",
            "answer",
            dec["id"].as_str().unwrap(),
            "yes",
            "--relayed-from",
            &format!("hub:{msg}"),
        ],
        Some(false),
        None,
    )
    .unwrap_err();
    assert!(
        format!("{err:#}").contains("came from an unverified caller"),
        "relayed unverified message err = {err:#}"
    );
}

#[test]
fn task_update_green_no_job_refuses_agent_and_pane_allows_tty_person() {
    let mut env = store_env("hub");
    env.change_cfg(|c| {
        c.tasks
            .checks
            .insert("demo-repo".into(), TaskCheckConfig::by_name("demo-check"));
    });
    env.store()
        .create_agent(&Agent {
            name: "worker".into(),
            backend: "claude".into(),
            session_name: "agent-worker".into(),
            ..Default::default()
        })
        .unwrap();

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
                "Manual green CLI guard",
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
    run_cli(&env, &["task", "claim", id], Some(false), None).unwrap();
    run_cli(
        &env,
        &["task", "update", id, "--state", "review"],
        Some(false),
        None,
    )
    .unwrap();

    // 1. Agent via AGENT_NAME is refused `--state green --no-job`.
    let err = run_cli(
        &env,
        &[
            "task",
            "update",
            id,
            "--state",
            "green",
            "--no-job",
            "--note",
            "checked by hand",
        ],
        Some(false),
        None,
    )
    .unwrap_err();
    assert!(
        format!("{err:#}").contains("agent run --task"),
        "agent --no-job err = {err:#}"
    );

    // 2. Agent in a PTY with AGENT_NAME unset (detected via process chain) is ALSO refused!
    vars.remove("AGENT_NAME");
    let mut panes = HashMap::new();
    panes.insert(7070, "agent-worker".to_string());
    let err = run_cli_in_pane(
        &env,
        panes,
        vec![7070],
        &[
            "task",
            "update",
            id,
            "--state",
            "green",
            "--no-job",
            "--note",
            "forged from agent PTY",
        ],
        Some(true),
        None,
    )
    .unwrap_err();
    assert!(
        format!("{err:#}").contains("agent run --task"),
        "pane-chain --no-job err = {err:#}"
    );

    // 3. Non-TTY caller without agent env is refused.
    let err = run_cli(
        &env,
        &[
            "task", "update", id, "--state", "green", "--no-job", "--note", "piped",
        ],
        Some(false),
        None,
    )
    .unwrap_err();
    assert!(
        format!("{err:#}").contains("only a person"),
        "non-tty --no-job err = {err:#}"
    );

    // 4. Interactive TTY person succeeds!
    let out = run_cli(
        &env,
        &[
            "task",
            "update",
            id,
            "--state",
            "green",
            "--no-job",
            "--note",
            "person verified",
        ],
        Some(true),
        None,
    )
    .unwrap();
    assert!(out.contains("(green,"), "person --no-job out:\n{out}");

    // 5. `task update --job` is removed and refused, pointing to `agent task check`.
    vars.set("AGENT_NAME", "worker");
    let created2: serde_json::Value = serde_json::from_str(
        &run_cli(
            &env,
            &[
                "task",
                "create",
                "Removed --job flag check",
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
    let id2 = created2["id"].as_str().unwrap();
    run_cli(&env, &["task", "claim", id2], Some(false), None).unwrap();
    run_cli(
        &env,
        &["task", "update", id2, "--state", "review"],
        Some(false),
        None,
    )
    .unwrap();

    let err = run_cli(
        &env,
        &["task", "update", id2, "--state", "green", "--job", "1"],
        Some(false),
        None,
    )
    .unwrap_err();
    assert!(
        format!("{err:#}").contains("agent task check"),
        "update --job err = {err:#}"
    );
}

#[test]
fn run_task_refuses_script_arguments_and_check_refuses_job_with_args() {
    let mut env = store_env("hub");
    env.change_cfg(|c| {
        c.tasks
            .checks
            .insert("demo-repo".into(), TaskCheckConfig::by_name("demo-check"));
    });
    let mut vars = agent_termd::testing::EnvGuard::lock();
    vars.set("AGENT_NAME", "worker");
    vars.remove("AI_AGENT");
    vars.remove("CLAUDECODE");

    let (_tmp, _bare, work) = init_scratch_repo();
    let work_canon = std::fs::canonicalize(&work).unwrap();
    let work_str = work_canon.to_str().unwrap();
    let head_sha = run_git(&work_canon, &["rev-parse", "HEAD"]);

    let scripts = temp_dir("agent-run-args-guard-");
    let ok_sh = write_script(scripts.path(), "ok.sh", "#!/bin/sh\nexit 0\n");
    let (rp, ep) = run_cli_with_cwd(
        &env,
        scripts.path(),
        &[
            "run",
            "--promote",
            ok_sh.to_str().unwrap(),
            "--as",
            "demo-check",
        ],
    );
    rp.unwrap_or_else(|e| panic!("promote: {e:#}\n{ep}"));

    let created: serde_json::Value = serde_json::from_str(
        &run_cli(
            &env,
            &[
                "task",
                "create",
                "No args for task check",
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
    run_cli(&env, &["task", "claim", id], Some(false), None).unwrap();
    run_cli(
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
            &head_sha,
            "--cwd",
            work_str,
            "--state",
            "review",
        ],
        Some(false),
        None,
    )
    .unwrap();

    // 1. Any trailing arguments after the script are refused with `--task`.
    for argv in [
        vec![
            "run",
            "--no-protect",
            "--task",
            id,
            "--dir",
            work_str,
            "demo-check",
            "--",
            "--list",
        ],
        vec![
            "run",
            "--no-protect",
            "--task",
            id,
            "--dir",
            work_str,
            "demo-check",
            "--list",
        ],
        vec![
            "run",
            "--no-protect",
            "--task",
            id,
            "--dir",
            work_str,
            "demo-check",
            "extra",
        ],
    ] {
        let (res, _) = run_cli_with_cwd(&env, scripts.path(), &argv);
        let msg = format!("{:#}", res.unwrap_err());
        assert!(
            msg.contains("does not allow script arguments"),
            "argv={argv:?} err={msg}"
        );
    }
    assert!(env.store().list_jobs(true).unwrap().is_empty());

    // 2. A plain `agent run` with arguments still works, and `agent task check` refuses it.
    let (res, err) = run_cli_with_cwd(
        &env,
        scripts.path(),
        &["run", "--no-protect", "demo-check", "--list"],
    );
    res.unwrap_or_else(|e| panic!("plain run with args failed: {e:#}\n{err}"));
    let chk_err = run_cli(
        &env,
        &["task", "check", id, "--job", "1"],
        Some(false),
        None,
    )
    .unwrap_err();
    assert!(
        format!("{chk_err:#}").contains("script arguments"),
        "task check args err = {chk_err:#}"
    );
}

#[test]
fn sample_worktree_flags_skip_worktree_and_assume_unchanged_as_local_changes() {
    let (_tmp, _bare, work) = init_scratch_repo();
    let work_canon = std::fs::canonicalize(&work).unwrap();
    let readme = work_canon.join("README.md");

    // Clean initially.
    assert!(
        !task_source::sample_worktree(&work_canon)
            .unwrap()
            .has_local_changes
    );

    // 1. `--skip-worktree` hides modifications from `git status --porcelain`,
    // but `sample_worktree` must still detect local changes via `git ls-files -v`.
    run_git(
        &work_canon,
        &["update-index", "--skip-worktree", "README.md"],
    );
    std::fs::write(&readme, "hidden edit via skip-worktree\n").unwrap();
    assert_eq!(
        run_git(&work_canon, &["status", "--porcelain"]),
        "",
        "sanity check: git status hides skip-worktree edits"
    );
    assert!(
        task_source::sample_worktree(&work_canon)
            .unwrap()
            .has_local_changes,
        "skip-worktree edit must count as local changes"
    );

    // Restore clean state.
    run_git(
        &work_canon,
        &["update-index", "--no-skip-worktree", "README.md"],
    );
    run_git(&work_canon, &["checkout", "--", "README.md"]);
    assert!(
        !task_source::sample_worktree(&work_canon)
            .unwrap()
            .has_local_changes
    );

    // 2. `--assume-unchanged` likewise hides edits from `git status --porcelain`,
    // and `sample_worktree` must detect it via lowercase tag in `git ls-files -v`.
    run_git(
        &work_canon,
        &["update-index", "--assume-unchanged", "README.md"],
    );
    std::fs::write(&readme, "hidden edit via assume-unchanged\n").unwrap();
    assert_eq!(
        run_git(&work_canon, &["status", "--porcelain"]),
        "",
        "sanity check: git status hides assume-unchanged edits"
    );
    assert!(
        task_source::sample_worktree(&work_canon)
            .unwrap()
            .has_local_changes,
        "assume-unchanged edit must count as local changes"
    );
}

#[test]
fn run_task_refuses_default_dir_when_ref_has_no_source_url() {
    let mut env = store_env("hub");
    env.change_cfg(|c| {
        c.tasks
            .checks
            .insert("demo-repo".into(), TaskCheckConfig::by_name("demo-check"));
    });
    let mut vars = agent_termd::testing::EnvGuard::lock();
    vars.set("AGENT_NAME", "worker");
    vars.remove("AI_AGENT");
    vars.remove("CLAUDECODE");

    // Create a git checkout with NO `origin` remote, named `demo-repo` (so last path segment matches).
    let tmp = temp_dir("agent-no-origin-");
    let local_repo = tmp.path().join("demo-repo");
    std::fs::create_dir_all(&local_repo).unwrap();
    run_git(&local_repo, &["init", "-b", "main"]);
    std::fs::write(local_repo.join("README.md"), "no origin\n").unwrap();
    run_git(&local_repo, &["add", "README.md"]);
    run_git(&local_repo, &["commit", "-m", "initial"]);
    let local_canon = std::fs::canonicalize(&local_repo).unwrap();
    let local_str = local_canon.to_str().unwrap();
    let head_sha = run_git(&local_canon, &["rev-parse", "HEAD"]);

    // Also create a second checkout WITH an origin URL ending in `/demo-repo`.
    let bare_dir = tmp.path().join("demo-repo.git");
    run_git(tmp.path(), &["init", "--bare", bare_dir.to_str().unwrap()]);
    let clone_with_origin = tmp.path().join("other-clone");
    run_git(
        tmp.path(),
        &[
            "clone",
            bare_dir.to_str().unwrap(),
            clone_with_origin.to_str().unwrap(),
        ],
    );
    std::fs::write(clone_with_origin.join("a.txt"), "x\n").unwrap();
    run_git(&clone_with_origin, &["add", "a.txt"]);
    run_git(&clone_with_origin, &["commit", "-m", "other"]);
    let clone_canon = std::fs::canonicalize(&clone_with_origin).unwrap();

    let scripts = temp_dir("agent-no-origin-scripts-");
    let ok_sh = write_script(scripts.path(), "ok.sh", "#!/bin/sh\nexit 0\n");
    let (rp, ep) = run_cli_with_cwd(
        &env,
        scripts.path(),
        &[
            "run",
            "--promote",
            ok_sh.to_str().unwrap(),
            "--as",
            "demo-check",
        ],
    );
    rp.unwrap_or_else(|e| panic!("promote: {e:#}\n{ep}"));

    let created: serde_json::Value = serde_json::from_str(
        &run_cli(
            &env,
            &[
                "task",
                "create",
                "Ref without origin_url",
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
    run_cli(&env, &["task", "claim", id], Some(false), None).unwrap();
    run_cli(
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
            &head_sha,
            "--cwd",
            local_str,
            "--state",
            "review",
        ],
        Some(false),
        None,
    )
    .unwrap();

    // Without `--dir`, even a checkout whose origin ends with `/demo-repo` (or the repo itself)
    // is refused because the head ref has no recorded source URL.
    for dir in [&clone_canon, &local_canon] {
        let (res, _) = run_cli_with_cwd(
            &env,
            dir,
            &["run", "--no-protect", "--task", id, "demo-check"],
        );
        let msg = format!("{:#}", res.unwrap_err());
        assert!(
            msg.contains("no source URL") && msg.contains("--dir"),
            "dir={} err={msg}",
            dir.display()
        );
    }

    // Passing explicit `--dir` succeeds and moves review -> green.
    let (res, err) = run_cli_with_cwd(
        &env,
        scripts.path(),
        &[
            "run",
            "--no-protect",
            "--task",
            id,
            "--dir",
            local_str,
            "demo-check",
        ],
    );
    res.unwrap_or_else(|e| panic!("explicit --dir failed: {e:#}\n{err}"));
    let det: serde_json::Value = serde_json::from_str(
        &run_cli(&env, &["task", "show", id, "--json"], Some(false), None).unwrap(),
    )
    .unwrap();
    assert_eq!(det["state"], "green");
    assert_eq!(det["green_revision"], head_sha);
}

#[test]
fn task_config_cli_register_pin_rm_floors_show_and_remote_bus_refusal() {
    let Some(busd) = busd_binary() else {
        eprintln!("skipping task config CLI+bus test: no agent-busd binary");
        return;
    };
    // Deliberately leave `hub_env` with EMPTY app config (`tasks.checks` and `tasks.floors`
    // default), mirroring `agent bus run --saved`!
    let hub_env = store_env("hub");
    let leaf_dir = super::testenv::socket_temp_dir("tlf-", "data/bus/bus.sock");
    let mut leaf_cfg = super::testenv::test_config(&leaf_dir.path().join("data"));
    leaf_cfg.host = "laptop".into();
    leaf_cfg.ensure_dirs().unwrap();

    let mut vars = agent_termd::testing::EnvGuard::lock();
    vars.set("AGENT_NAME", "lead");
    vars.remove("AI_AGENT");
    vars.remove("CLAUDECODE");

    // 1. Link hub <-> laptop via real TLS identities and agent-busd.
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
    .expect("hub daemon");
    let hub_url = format!("tls://{}", hub_d.leaf_addr());
    agent_bus::trust_peer(leaf_cfg.bus_dir(), hub_id.public_bundle(&hub_url)).unwrap();

    let _leaf_d = start_daemon(DaemonConfig {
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

    let run_leaf = |args: &[&str]| -> anyhow::Result<String> {
        let (out, err) = (SharedBuf::default(), SharedBuf::default());
        let mut ctx = Ctx::new(out.writer(), err.writer());
        ctx.base_cfg = Some(leaf_cfg.clone());
        ctx.set_termd(Arc::new(NoTerm));
        ctx.set_caller_chain(|| Ok(Vec::new()));
        ctx.attach_terminal = Some(false);
        let dir = leaf_cfg.bus_dir().to_string();
        ctx.set_bus_connect(move || agent_bus::connect_local(&dir, "laptop"));
        execute_ctx(&mut ctx, &words(args)).map(|()| out.contents())
    };

    // 2. Initially `task config show` has no checks and all-relay floors;
    // `task show` on a review task tells the user no check is registered yet.
    let show0 = run_cli(&hub_env, &["task", "config", "show"], Some(false), None).unwrap();
    assert!(
        show0.contains("checks: (none") && show0.contains("install: relay"),
        "initial config show:\n{show0}"
    );

    let (_tmp, _bare, work) = init_scratch_repo();
    let work_canon = std::fs::canonicalize(&work).unwrap();
    let work_str = work_canon.to_str().unwrap();
    let head_sha = run_git(&work_canon, &["rev-parse", "HEAD"]);

    let created: serde_json::Value = serde_json::from_str(
        &run_cli(
            &hub_env,
            &[
                "task",
                "create",
                "Store registry test",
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
    run_cli(&hub_env, &["task", "claim", id], Some(false), None).unwrap();
    run_cli(
        &hub_env,
        &[
            "task",
            "update",
            id,
            "--repo",
            "demo-repo",
            "--branch",
            "main",
            "--commit",
            &head_sha,
            "--cwd",
            work_str,
            "--state",
            "review",
        ],
        Some(false),
        None,
    )
    .unwrap();
    let task_show_unreg = run_cli(&hub_env, &["task", "show", id], Some(false), None).unwrap();
    assert!(
        task_show_unreg.contains("check: none registered for demo-repo")
            && task_show_unreg.contains("agent task config checks set demo-repo"),
        "unregistered review task show:\n{task_show_unreg}"
    );

    // 3. Promote `demo-check` on hub and register with `--pin` via `agent task config checks set`.
    let scripts = temp_dir("agent-cfg-scripts-");
    let ok_sh = write_script(scripts.path(), "ok.sh", "#!/bin/sh\nexit 0\n");
    let (rp, ep) = run_cli_with_cwd(
        &hub_env,
        scripts.path(),
        &[
            "run",
            "--promote",
            ok_sh.to_str().unwrap(),
            "--as",
            "demo-check",
        ],
    );
    rp.unwrap_or_else(|e| panic!("promote: {e:#}\n{ep}"));
    let set_out = run_cli(
        &hub_env,
        &[
            "task",
            "config",
            "checks",
            "set",
            "demo-repo",
            "demo-check",
            "--pin",
        ],
        Some(false),
        None,
    )
    .unwrap();
    assert!(
        set_out.contains("Registered check for source demo-repo: demo-check (pinned sha256="),
        "checks set out:\n{set_out}"
    );

    let cfg_show = run_cli(&hub_env, &["task", "config", "show"], Some(false), None).unwrap();
    assert!(
        cfg_show.contains("demo-repo -> demo-check (pinned sha256="),
        "config show:\n{cfg_show}"
    );
    let task_show_reg = run_cli(&hub_env, &["task", "show", id], Some(false), None).unwrap();
    assert!(
        task_show_reg.contains("check: demo-check (pinned sha256=")
            && task_show_reg.contains(&format!("agent run --task {id} [--dir DIR] demo-check")),
        "registered review task show:\n{task_show_reg}"
    );

    // 4. `agent run --task` uses the `task_meta` registry and moves `review -> green`.
    let (run_res, run_err) = run_cli_with_cwd(
        &hub_env,
        scripts.path(),
        &[
            "run",
            "--no-protect",
            "--task",
            id,
            "--dir",
            work_str,
            "demo-check",
        ],
    );
    run_res.unwrap_or_else(|e| panic!("run --task failed: {e:#}\n{run_err}"));
    let after: serde_json::Value = serde_json::from_str(
        &run_cli(&hub_env, &["task", "show", id, "--json"], Some(false), None).unwrap(),
    )
    .unwrap();
    assert_eq!(after["state"], "green");
    assert_eq!(after["green_revision"], head_sha);

    // 5. Floors set works for `person`/`relay` and refuses `signed`.
    let floor_out = run_cli(
        &hub_env,
        &["task", "config", "floors", "set", "install", "person"],
        Some(false),
        None,
    )
    .unwrap();
    assert!(
        floor_out.contains("Set decision floor for install to person"),
        "floors set out:\n{floor_out}"
    );
    let signed_err = run_cli(
        &hub_env,
        &["task", "config", "floors", "set", "install", "signed"],
        Some(false),
        None,
    )
    .unwrap_err();
    assert!(
        format!("{signed_err:#}").contains("no signing is configured"),
        "signed floor err = {signed_err:#}"
    );

    // 6. Remote leaf host (`laptop`) over the real bus can read `config show` and
    // `config sources show` but is refused on `checks set/rm`, `sources set/rm`, and `floors set`.
    let leaf_show = run_leaf(&["task", "config", "show"]).unwrap();
    assert!(
        leaf_show.contains("demo-repo -> demo-check") && leaf_show.contains("install: person"),
        "leaf config show:\n{leaf_show}"
    );
    let leaf_sources_show = run_leaf(&["task", "config", "sources", "show"]).unwrap();
    assert!(
        leaf_sources_show.contains("Task store sources (hub):"),
        "leaf config sources show:\n{leaf_sources_show}"
    );
    for argv in [
        vec!["task", "config", "checks", "set", "demo-repo", "demo-check"],
        vec!["task", "config", "checks", "rm", "demo-repo"],
        vec!["task", "config", "sources", "set", "demo-repo", work_str],
        vec!["task", "config", "sources", "rm", "demo-repo"],
        vec!["task", "config", "floors", "set", "push", "person"],
    ] {
        let err = run_leaf(&argv).unwrap_err();
        assert!(
            format!("{err:#}").contains("store host"),
            "leaf argv={argv:?} err={err:#}"
        );
    }

    // 7. Local `checks rm` removes the check cleanly.
    let rm_out = run_cli(
        &hub_env,
        &["task", "config", "checks", "rm", "demo-repo"],
        Some(false),
        None,
    )
    .unwrap();
    assert!(
        rm_out.contains("Removed registered check for source demo-repo"),
        "checks rm out:\n{rm_out}"
    );
    let cfg_after_rm: serde_json::Value = serde_json::from_str(
        &run_cli(
            &hub_env,
            &["task", "config", "show", "--json"],
            Some(false),
            None,
        )
        .unwrap(),
    )
    .unwrap();
    assert!(cfg_after_rm.get("checks").is_none());
}

#[test]
fn legacy_flags_and_artifact_aliases_work_and_emit_v2_neutral_json() {
    let env = store_env("hub");
    let mut vars = agent_termd::testing::EnvGuard::lock();
    vars.set("AGENT_NAME", "worker");
    vars.remove("AI_AGENT");
    vars.remove("CLAUDECODE");

    let (_tmp, _bare, work) = init_scratch_repo();
    let cwd = work.to_str().unwrap();
    let head_sha = run_git(&work, &["rev-parse", "HEAD"]);

    // 1. Create using legacy `--repo` flag; output JSON uses neutral `source` (not `repo`).
    let created: serde_json::Value = serde_json::from_str(
        &run_cli(
            &env,
            &[
                "task",
                "create",
                "Legacy CLI flags compat",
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
    assert_eq!(created["source"], "demo-repo");
    assert!(created.get("repo").is_none());

    // 2. List & ready accept legacy `--repo`.
    let listed = run_cli(
        &env,
        &["task", "list", "--repo", "demo-repo"],
        Some(false),
        None,
    )
    .unwrap();
    assert!(listed.contains("SOURCE") && listed.contains(id), "{listed}");
    let ready = run_cli(
        &env,
        &["task", "ready", "--repo", "demo-repo"],
        Some(false),
        None,
    )
    .unwrap();
    assert!(ready.contains(id), "{ready}");

    run_cli(&env, &["task", "claim", id], Some(false), None).unwrap();

    // 3. Update using legacy `--repo`, `--branch`, `--commit`, `--fetch` (as person), and
    // legacy artifact kinds `branch:` + `worktree:`.
    vars.remove("AGENT_NAME");
    let upd_out = run_cli(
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
            &head_sha,
            "--cwd",
            cwd,
            "--fetch",
            "--add-artifact",
            "branch:main",
            "--add-artifact",
            "worktree:/var/tmp/wt-legacy",
        ],
        Some(true),
        None,
    )
    .unwrap();
    assert!(upd_out.contains("published=yes"), "{upd_out}");

    // 4. `task show --json` emits ONLY v2 neutral field names and artifact kinds (`line`, `checkout`).
    let det: serde_json::Value = serde_json::from_str(
        &run_cli(&env, &["task", "show", id, "--json"], Some(false), None).unwrap(),
    )
    .unwrap();
    assert_eq!(det["source"], "demo-repo");
    assert!(det.get("repo").is_none());
    let r = &det["refs"][0];
    assert_eq!(r["source"], "demo-repo");
    assert_eq!(r["line"], "main");
    assert_eq!(r["revision"], head_sha);
    assert_eq!(r["published"], true);
    for old in [
        "repo",
        "branch",
        "commit_sha",
        "pushed_origin",
        "origin_url",
    ] {
        assert!(
            r.get(old).is_none(),
            "ref JSON leaked legacy key {old}: {r}"
        );
    }
    let art_kinds: Vec<&str> = det["artifacts"]
        .as_array()
        .unwrap()
        .iter()
        .map(|a| a["kind"].as_str().unwrap())
        .collect();
    assert!(art_kinds.contains(&"line") && art_kinds.contains(&"checkout"));
    assert!(!art_kinds.contains(&"branch") && !art_kinds.contains(&"worktree"));

    // 5. `task artifacts --kind branch` and `--kind worktree` filter the renamed records cleanly.
    let line_arts: serde_json::Value = serde_json::from_str(
        &run_cli(
            &env,
            &["task", "artifacts", "--kind", "branch", "--json"],
            Some(false),
            None,
        )
        .unwrap(),
    )
    .unwrap();
    assert_eq!(line_arts.as_array().unwrap().len(), 1);
    assert_eq!(line_arts[0]["kind"], "line");
    let checkout_arts: serde_json::Value = serde_json::from_str(
        &run_cli(
            &env,
            &["task", "artifacts", "--kind", "worktree", "--json"],
            Some(false),
            None,
        )
        .unwrap(),
    )
    .unwrap();
    assert_eq!(checkout_arts.as_array().unwrap().len(), 1);
    assert_eq!(checkout_arts[0]["kind"], "checkout");
}

#[test]
fn decide_record_cli_earlier_message_d15_and_person_proof() {
    let env = store_env("hub");
    let mut vars = agent_termd::testing::EnvGuard::lock();
    vars.set("AGENT_NAME", "lead");
    vars.remove("AI_AGENT");
    vars.remove("CLAUDECODE");

    let task: serde_json::Value = serde_json::from_str(
        &run_cli(
            &env,
            &["task", "create", "Direction change", "--json"],
            Some(false),
            None,
        )
        .unwrap(),
    )
    .unwrap();
    let task_id = task["id"].as_str().unwrap();

    // 1. Seed a person message that arrived 2 hours BEFORE the decision is recorded (d15's case).
    let two_hours_ago = Time((chrono::Utc::now() - chrono::Duration::hours(2)).into());
    let person_words = "Keep git out of the task layer: use revision, line, published, source.";
    let earlier_msg = insert_msg_at(
        &env,
        "user",
        "lead",
        &format!("[from a person on phone] {person_words}"),
        "phone",
        two_hours_ago,
    );

    // Also seed a non-person message (agent-sent) and a Claude-session message to confirm
    // `decide record` enforces every message-log check other than asked_at ordering.
    env.store()
        .create_agent(&Agent {
            name: "helper".into(),
            backend: "claude".into(),
            session_name: "agent-helper".into(),
            ..Default::default()
        })
        .unwrap();
    let agent_msg = insert_msg(&env, "helper", "lead", "[from helper@hub] Go ahead", "");
    let claude_msg = insert_msg(
        &env,
        "user",
        "lead",
        "[from a Claude session on hub] Go ahead",
        "",
    );

    // 2. Agent without `--relayed-from` is refused.
    let no_relay_err = run_cli(
        &env,
        &["decide", "record", "Use neutral terms?", "Yes"],
        Some(false),
        None,
    )
    .unwrap_err();
    assert!(
        format!("{no_relay_err:#}").contains("--relayed-from"),
        "agent without relay err = {no_relay_err:#}"
    );

    // 3. Invalid cited messages (missing, agent-sent, claude session) are still refused.
    for (label, bad_ref, expect) in [
        ("missing", "hub:99999".to_string(), "not found"),
        ("agent", format!("hub:{agent_msg}"), "sent by agent"),
        (
            "claude",
            format!("hub:{claude_msg}"),
            "[from a person on <host>]",
        ),
    ] {
        let err = run_cli(
            &env,
            &[
                "decide",
                "record",
                "Bad citation?",
                "--relayed-from",
                &bad_ref,
            ],
            Some(false),
            None,
        )
        .unwrap_err();
        assert!(format!("{err:#}").contains(expect), "{label} err = {err:#}");
    }

    // 4. Relayed `decide record` citing the 2-hour-old person message SUCCEEDS in one command,
    // sets `recorded_after_fact = true` + `relayed_msg_at`, stores person's words verbatim,
    // and stores optional relayer text as a `"relayer's reading"` note.
    let rec_json: serde_json::Value = serde_json::from_str(
        &run_cli(
            &env,
            &[
                "decide",
                "record",
                "Keep git terms out of the task layer?",
                "applies to schema v2, wire types, and CLI",
                "--task",
                task_id,
                "--opt",
                "A:Neutral terms",
                "--opt",
                "B:Backend-specific names",
                "--rec",
                "A",
                "--option",
                "A",
                "--relayed-from",
                &format!("hub:{earlier_msg}"),
                "--json",
            ],
            Some(false),
            None,
        )
        .unwrap(),
    )
    .unwrap();
    let rec_id = rec_json["id"].as_str().unwrap();
    let msg_at_str = rec_json["relayed_msg_at"]
        .as_str()
        .expect("relayed_msg_at must be stored on decision");
    assert_eq!(rec_json["status"], "answered");
    assert_eq!(rec_json["recorded_after_fact"], true);
    assert_eq!(rec_json["answer_verbatim"], person_words);
    assert_eq!(rec_json["chosen_option"], "A");
    assert_eq!(rec_json["proof_kind"], "relayed");
    assert_eq!(rec_json["relayed_from_host"], "phone");
    assert_eq!(rec_json["relayed_msg_ref"], format!("hub:{earlier_msg}"));

    let expected_after_fact = format!("recorded after the fact; message from {msg_at_str}");
    let show_text = run_cli(&env, &["decide", "show", rec_id], Some(false), None).unwrap();
    assert!(
        show_text.contains(&expected_after_fact)
            && show_text.contains("relayer's reading: applies to schema v2, wire types, and CLI"),
        "decide show text:\n{show_text}"
    );
    let list_text = run_cli(&env, &["decide", "list", "--all"], Some(false), None).unwrap();
    assert!(
        list_text.contains(&expected_after_fact),
        "decide list --all:\n{list_text}"
    );

    // 4b. Reusing the same cited message for a second `design` decision succeeds, showing
    // `recorded after the fact; message from <time>` AND listing the first decision's ID in
    // the reply, in a decision note, and in `decide show` of both decisions.
    let rec2_text = run_cli(
        &env,
        &[
            "decide",
            "record",
            "Rename artifact kinds to checkout and line?",
            "--task",
            task_id,
            "--relayed-from",
            &format!("hub:{earlier_msg}"),
        ],
        Some(false),
        None,
    )
    .unwrap();
    assert!(
        rec2_text.contains(&expected_after_fact)
            && rec2_text.contains(&format!("cited message also backs: {rec_id}")),
        "second decide record text:\n{rec2_text}"
    );
    let rec2_id = rec2_text
        .strip_prefix("Recorded decision ")
        .and_then(|s| s.split_whitespace().next())
        .unwrap();
    let show2 = run_cli(&env, &["decide", "show", rec2_id], Some(false), None).unwrap();
    assert!(
        show2.contains(&expected_after_fact)
            && show2.contains(&format!("cited message also backs: {rec_id}"))
            && show2.contains(&format!(
                "cited message hub:{earlier_msg} also backs: {rec_id}"
            )),
        "second decide show:\n{show2}"
    );
    let show1_after = run_cli(&env, &["decide", "show", rec_id], Some(false), None).unwrap();
    assert!(
        show1_after.contains(&format!("cited message also backs: {rec2_id}")),
        "first decide show after reuse:\n{show1_after}"
    );

    // 5. Relayed `decide record` is refused for non-`design` kinds (install, push, delete)
    // even when their floor is `relay`, and refused for `--needs person` on `design`.
    for non_design in ["install", "push", "delete"] {
        let kind_err = run_cli(
            &env,
            &[
                "decide",
                "record",
                &format!("Approve {non_design} after the fact?"),
                "--kind",
                non_design,
                "--relayed-from",
                &format!("hub:{earlier_msg}"),
            ],
            Some(false),
            None,
        )
        .unwrap_err();
        assert!(
            format!("{kind_err:#}").contains("only allowed for kind \"design\""),
            "non-design ({non_design}) err = {kind_err:#}"
        );
    }
    let person_needs_err = run_cli(
        &env,
        &[
            "decide",
            "record",
            "High-bar design decision?",
            "--kind",
            "design",
            "--needs",
            "person",
            "--relayed-from",
            &format!("hub:{earlier_msg}"),
        ],
        Some(false),
        None,
    )
    .unwrap_err();
    assert!(
        format!("{person_needs_err:#}").contains("relayed proof cannot satisfy"),
        "person needs err = {person_needs_err:#}"
    );

    // 6. Direct person at interactive TTY records an `install` / `--needs person` decision cleanly.
    vars.remove("AGENT_NAME");
    let person_out = run_cli(
        &env,
        &[
            "decide",
            "record",
            "Install hub binary after merge?",
            "Yes, install on hub.",
            "--kind",
            "install",
            "--needs",
            "person",
        ],
        Some(true),
        None,
    )
    .unwrap();
    assert!(
        person_out.contains("proof_kind=cli_unverified_person")
            && person_out.contains("recorded after the fact"),
        "direct person record out:\n{person_out}"
    );
}

#[test]
fn no_ref_task_cli_lifecycle_moves_cleanly_without_source() {
    let env = store_env("hub");
    let mut vars = agent_termd::testing::EnvGuard::lock();
    vars.set("AGENT_NAME", "worker");
    vars.remove("AI_AGENT");
    vars.remove("CLAUDECODE");

    let created: serde_json::Value = serde_json::from_str(
        &run_cli(
            &env,
            &["task", "create", "Ops checklist with no checkout", "--json"],
            Some(false),
            None,
        )
        .unwrap(),
    )
    .unwrap();
    let id = created["id"].as_str().unwrap();

    run_cli(&env, &["task", "claim", id], Some(false), None).unwrap();
    run_cli(
        &env,
        &[
            "task", "update", id, "--state", "review", "--note", "drafted",
        ],
        Some(false),
        None,
    )
    .unwrap();
    run_cli(
        &env,
        &["task", "block", id, "--reason", "waiting on ops window"],
        Some(false),
        None,
    )
    .unwrap();
    run_cli(
        &env,
        &["task", "update", id, "--unblock"],
        Some(false),
        None,
    )
    .unwrap();
    let done_out = run_cli(
        &env,
        &["task", "done", id, "--note", "completed ops checklist"],
        Some(false),
        None,
    )
    .unwrap();
    assert!(done_out.contains("(done,"), "done out:\n{done_out}");
    let show: serde_json::Value = serde_json::from_str(
        &run_cli(&env, &["task", "show", id, "--json"], Some(false), None).unwrap(),
    )
    .unwrap();
    assert_eq!(show["state"], "done");
}

#[test]
fn client_refuses_neutral_fields_against_schema_v1_store_host() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    let Some(busd) = busd_binary() else {
        eprintln!("skipping schema-v1 store guard bus test: no agent-busd binary");
        return;
    };

    struct SchemaStubHandler {
        schema_version: u32,
        info_calls: Arc<AtomicUsize>,
        other_calls: Arc<AtomicUsize>,
    }

    impl agent_bus::Handler for SchemaStubHandler {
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
        fn tasks(
            &self,
            _ctx: &agent_bus::Context,
            req: agent_bus::TaskRequest,
        ) -> anyhow::Result<agent_bus::TaskReply> {
            match req.action {
                agent_bus::TaskAction::Info => {
                    self.info_calls.fetch_add(1, Ordering::SeqCst);
                    Ok(agent_bus::TaskReply::Info(agent_bus::TaskStoreInfo {
                        store_host: "hub".into(),
                        prefixes: vec!["hub".into()],
                        schema_version: self.schema_version,
                        floors: Default::default(),
                        features: Default::default(),
                    }))
                }
                agent_bus::TaskAction::List(_) => {
                    self.other_calls.fetch_add(1, Ordering::SeqCst);
                    Ok(agent_bus::TaskReply::Items(vec![]))
                }
                agent_bus::TaskAction::Ready(_) => {
                    self.other_calls.fetch_add(1, Ordering::SeqCst);
                    Ok(agent_bus::TaskReply::Items(vec![]))
                }
                _ => {
                    self.other_calls.fetch_add(1, Ordering::SeqCst);
                    anyhow::bail!("unexpected non-info call on schema-stub store")
                }
            }
        }
    }

    let hub_dir = super::testenv::socket_temp_dir("th1-", "data/bus/bus.sock");
    let mut hub_cfg = super::testenv::test_config(&hub_dir.path().join("data"));
    hub_cfg.host = "hub".into();
    hub_cfg.ensure_dirs().unwrap();

    let leaf_dir = super::testenv::socket_temp_dir("tl2-", "data/bus/bus.sock");
    let mut leaf_cfg = super::testenv::test_config(&leaf_dir.path().join("data"));
    leaf_cfg.host = "laptop".into();
    leaf_cfg.ensure_dirs().unwrap();

    let mut vars = agent_termd::testing::EnvGuard::lock();
    vars.set("AGENT_NAME", "worker");
    vars.remove("AI_AGENT");
    vars.remove("CLAUDECODE");

    let hub_id = agent_bus::init_identity(hub_cfg.bus_dir(), "hub").unwrap();
    let leaf_id = agent_bus::init_identity(leaf_cfg.bus_dir(), "laptop").unwrap();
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

    agent_base::await_::until("laptop linked to v1 hub", || {
        let n = hub_d.linked_peers();
        (format!("{n} peers"), n == 1)
    });

    let hub_conn = agent_bus::connect_local(hub_cfg.bus_dir(), "hub").unwrap();
    let leaf_conn = agent_bus::connect_local(leaf_cfg.bus_dir(), "laptop").unwrap();

    let info_calls = Arc::new(AtomicUsize::new(0));
    let other_calls = Arc::new(AtomicUsize::new(0));
    let handler = Arc::new(SchemaStubHandler {
        schema_version: 1,
        info_calls: Arc::clone(&info_calls),
        other_calls: Arc::clone(&other_calls),
    });
    let rpc = agent_bus::serve_rpc(&hub_conn, "hub", handler, &[OP_TASKS]).unwrap();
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

    let (_tmp, _bare, work) = init_scratch_repo();
    let head_sha = run_git(&work, &["rev-parse", "HEAD"]);
    let work_str = work.to_str().unwrap();

    let run_leaf = |args: &[&str]| -> anyhow::Result<String> {
        let (out, err) = (SharedBuf::default(), SharedBuf::default());
        let mut ctx = Ctx::new(out.writer(), err.writer());
        ctx.base_cfg = Some(leaf_cfg.clone());
        ctx.set_termd(Arc::new(NoTerm));
        ctx.set_caller_chain(|| Ok(Vec::new()));
        ctx.attach_terminal = Some(false);
        let dir = leaf_cfg.bus_dir().to_string();
        ctx.set_bus_connect(move || agent_bus::connect_local(&dir, "laptop"));
        execute_ctx(&mut ctx, &words(args))?;
        Ok(out.contents())
    };

    // 1. Every CLI command carrying a v2 neutral field is refused BEFORE reaching the v1 store.
    let expected =
        "the store host hub runs an older agent that predates neutral names: upgrade it first";
    for argv in [
        vec!["task", "create", "Work", "--source", "rmuxai"],
        vec![
            "task",
            "update",
            "hub-t1",
            "--source",
            "rmuxai",
            "--revision",
            &head_sha,
            "--cwd",
            work_str,
        ],
        vec!["task", "list", "--source", "rmuxai"],
        vec!["task", "ready", "--source", "rmuxai"],
        vec!["task", "artifacts", "--source", "rmuxai"],
        vec!["task", "artifacts", "--kind", "checkout"],
    ] {
        let err = run_leaf(&argv).unwrap_err();
        assert!(
            format!("{err:#}").contains(expected),
            "argv={argv:?} err={err:#}"
        );
    }
    assert_eq!(
        other_calls.load(Ordering::SeqCst),
        0,
        "no neutral-field request may reach a schema-1 store host"
    );

    // 2. A filterless read (carries no neutral fields) still succeeds against schema-1 store.
    let plain_list = run_leaf(&["task", "list"]).unwrap();
    assert!(plain_list.contains("No tasks"), "plain list:\n{plain_list}");
    assert_eq!(other_calls.load(Ordering::SeqCst), 1);

    // 3. Reusing the same `Ctx` across multiple neutral-field ops caches the `Info` probe
    // (1 `Info` call for 2 neutral-field operations against a schema-2 store).
    drop(rpc);
    let info_v2 = Arc::new(AtomicUsize::new(0));
    let other_v2 = Arc::new(AtomicUsize::new(0));
    let handler_v2 = Arc::new(SchemaStubHandler {
        schema_version: 2,
        info_calls: Arc::clone(&info_v2),
        other_calls: Arc::clone(&other_v2),
    });
    let _rpc_v2 = agent_bus::serve_rpc(&hub_conn, "hub", handler_v2, &[OP_TASKS]).unwrap();
    hub_conn.flush().unwrap();

    let (out, err) = (SharedBuf::default(), SharedBuf::default());
    let shared_ctx = Ctx::new(out.writer(), err.writer());
    shared_ctx.set_cfg(leaf_cfg.clone());
    shared_ctx.set_termd(Arc::new(NoTerm));
    shared_ctx.set_caller_chain(|| Ok(Vec::new()));
    let dir = leaf_cfg.bus_dir().to_string();
    shared_ctx.set_bus_connect(move || agent_bus::connect_local(&dir, "laptop"));
    super::task_route::call_task_list(
        &shared_ctx,
        "",
        agent_bus::TaskListRequest {
            source: "rmuxai".into(),
            ..Default::default()
        },
    )
    .unwrap();
    super::task_route::call_task_ready(
        &shared_ctx,
        "",
        agent_bus::TaskReadyRequest {
            source: "rmuxai".into(),
            ..Default::default()
        },
    )
    .unwrap();
    assert_eq!(
        info_v2.load(Ordering::SeqCst),
        1,
        "Info probe must be cached and reused within a single invocation"
    );
    assert_eq!(other_v2.load(Ordering::SeqCst), 2);

    drop(_serves);
    drop(_rpc_v2);
    drop(leaf_d);
    drop(hub_d);
}

/// A checkout that can't be read is an error, never "no source URL" (which
/// would then compare as a different source).
#[test]
fn source_url_fails_loudly_when_the_checkout_cant_be_read() {
    let dir = tempfile::tempdir().unwrap();
    let err = crate::cli::task_source::source_url(dir.path()).unwrap_err();
    assert!(
        format!("{err:#}").contains("opening source checkout"),
        "{err:#}"
    );
}

/// Friction #90: run from a directory in no checkout, `task update
/// --revision`, `land-check` and `record-install` use the store host's
/// registered checkout of the source, and say so; with none registered, the
/// error names both `--dir` and `agent task config sources set`.
#[test]
fn task_commands_outside_a_checkout_use_the_registered_checkout() {
    let env = store_env("hub");
    let mut vars = agent_termd::testing::EnvGuard::lock();
    vars.remove("AGENT_NAME");
    vars.remove("AI_AGENT");
    vars.remove("CLAUDECODE");

    let (_tmp, _bare, work) = init_scratch_repo();
    let rev = run_git(&work, &["rev-parse", "HEAD"]);
    let elsewhere = temp_dir("not-a-checkout-");
    let elsewhere = elsewhere.path();

    let out = run_cli(
        &env,
        &[
            "task",
            "create",
            "Fix",
            "--source",
            "demo-repo",
            "--targets",
            "hub",
            "--json",
        ],
        Some(true),
        None,
    )
    .unwrap();
    let id = serde_json::from_str::<TaskItem>(&out).unwrap().id;
    run_cli(
        &env,
        &["task", "claim", &id, "--as", "lead@hub"],
        Some(true),
        None,
    )
    .unwrap();
    let update = [
        "task",
        "update",
        &id,
        "--source",
        "demo-repo",
        "--revision",
        &rev,
        "--line",
        "main",
        "--state",
        "review",
    ];

    // None registered: today's error, naming both ways out.
    let (res, _) = run_cli_with_cwd(&env, elsewhere, &update);
    let msg = format!("{:#}", res.unwrap_err());
    assert!(
        msg.contains("not inside a source checkout")
            && msg.contains("registers no checkout for source \"demo-repo\"")
            && msg.contains("pass --cwd DIR")
            && msg.contains("agent task config sources set demo-repo DIR"),
        "no registered checkout: {msg}"
    );
    let (res, _) = run_cli_with_cwd(
        &env,
        elsewhere,
        &["task", "land-check", "--source", "demo-repo"],
    );
    let msg = format!("{:#}", res.unwrap_err());
    assert!(
        msg.contains("pass --dir DIR")
            && msg.contains("agent task config sources set demo-repo DIR"),
        "land-check, no registered checkout: {msg}"
    );

    run_cli(
        &env,
        &[
            "task",
            "config",
            "sources",
            "set",
            "demo-repo",
            work.to_str().unwrap(),
        ],
        Some(true),
        None,
    )
    .unwrap();

    // Registered: each command works from outside a checkout and names it.
    let (res, err) = run_cli_with_cwd(&env, elsewhere, &update);
    res.unwrap();
    assert!(
        err.contains(
            "is not inside a source checkout: using source \"demo-repo\"'s registered checkout"
        ),
        "task update stderr: {err}"
    );
    run_cli(
        &env,
        &[
            "task", "update", &id, "--state", "green", "--no-job", "--note", "verified",
        ],
        Some(true),
        None,
    )
    .unwrap();
    let (res, err) = run_cli_with_cwd(
        &env,
        elsewhere,
        &["task", "land-check", "--source", "demo-repo"],
    );
    let out = res.unwrap();
    assert!(
        out.contains(&format!("landed {id}")),
        "land-check stdout: {out}"
    );
    assert!(
        err.contains("registered checkout"),
        "land-check stderr: {err}"
    );
    let (res, err) = run_cli_with_cwd(
        &env,
        elsewhere,
        &[
            "task",
            "record-install",
            &id,
            "--host",
            "hub",
            "--revision",
            &rev,
        ],
    );
    res.unwrap();
    assert!(
        err.contains("registered checkout"),
        "record-install stderr: {err}"
    );
}

#[test]
fn task_land_check_lands_contained_green_tasks_leaves_others_and_single_task_landed_works() {
    let env = store_env("hub");
    let mut vars = agent_termd::testing::EnvGuard::lock();
    vars.remove("AGENT_NAME");
    vars.remove("AI_AGENT");
    vars.remove("CLAUDECODE");

    let (_tmp, _bare, work) = init_scratch_repo();
    let work_str = work.to_str().unwrap();

    // Commit 1 on main (published to bare origin/main).
    std::fs::write(work.join("a.txt"), "one\n").unwrap();
    run_git(&work, &["add", "a.txt"]);
    run_git(&work, &["commit", "-m", "published fix"]);
    let rev_published = run_git(&work, &["rev-parse", "HEAD"]);
    run_git(&work, &["push", "origin", "main"]);

    // Commit 2 on a feature branch (NOT published to origin/main yet).
    run_git(&work, &["checkout", "-b", "feat-unlanded"]);
    std::fs::write(work.join("b.txt"), "two\n").unwrap();
    run_git(&work, &["add", "b.txt"]);
    run_git(&work, &["commit", "-m", "unlanded feature"]);
    let rev_unlanded = run_git(&work, &["rev-parse", "HEAD"]);

    // Commit 3 in a completely separate repo (unknown in `work`).
    let (_tmp_other, _bare_other, other_work) = init_scratch_repo();
    std::fs::write(other_work.join("c.txt"), "three\n").unwrap();
    run_git(&other_work, &["add", "c.txt"]);
    run_git(&other_work, &["commit", "-m", "other repo commit"]);
    let rev_other_repo = run_git(&other_work, &["rev-parse", "HEAD"]);

    // Helper: create a green task with optional revision ref.
    let make_green =
        |title: &str, checkout: Option<&Path>, rev: Option<&str>, line: Option<&str>| -> String {
            let out = run_cli(
                &env,
                &[
                    "task",
                    "create",
                    title,
                    "--source",
                    "rmuxai",
                    "--targets",
                    "hub,laptop",
                    "--json",
                ],
                Some(true),
                None,
            )
            .unwrap();
            let item: TaskItem = serde_json::from_str(&out).unwrap();
            run_cli(
                &env,
                &["task", "claim", &item.id, "--as", "lead@hub"],
                Some(true),
                None,
            )
            .unwrap();
            if let (Some(dir), Some(r)) = (checkout, rev) {
                let mut args = vec![
                    "task",
                    "update",
                    &item.id,
                    "--source",
                    "rmuxai",
                    "--revision",
                    r,
                    "--cwd",
                    dir.to_str().unwrap(),
                    "--state",
                    "review",
                ];
                if let Some(l) = line {
                    args.extend(["--line", l]);
                }
                run_cli(&env, &args, Some(true), None).unwrap();
            } else {
                run_cli(
                    &env,
                    &["task", "update", &item.id, "--state", "review"],
                    Some(true),
                    None,
                )
                .unwrap();
            }
            run_cli(
                &env,
                &[
                    "task",
                    "update",
                    &item.id,
                    "--state",
                    "green",
                    "--no-job",
                    "--note",
                    "person verified green",
                ],
                Some(true),
                None,
            )
            .unwrap();
            item.id
        };

    let t_contained = make_green(
        "Published fix",
        Some(&work),
        Some(&rev_published),
        Some("main"),
    );
    let t_unlanded = make_green(
        "Unlanded feature",
        Some(&work),
        Some(&rev_unlanded),
        Some("feat-unlanded"),
    );
    let t_no_ref = make_green("No-ref green task", None, None, None);
    let t_other = make_green(
        "Foreign repo green task",
        Some(&other_work),
        Some(&rev_other_repo),
        Some("main"),
    );

    // Agent caller attempting `--refresh` on `land-check` is refused.
    let (out, err) = (SharedBuf::default(), SharedBuf::default());
    let mut agent_ctx = Ctx::new(out.writer(), err.writer());
    agent_ctx.base_cfg = Some(env.ctx.cfg().clone());
    agent_ctx.set_termd(Arc::new(NoTerm));
    agent_ctx.set_caller_chain(|| Ok(Vec::new()));
    agent_ctx.attach_terminal = Some(false);
    agent_ctx.set_bus_connect(|| Err(agent_bus::ErrNoBus.into()));
    let refresh_err = execute_ctx(
        &mut agent_ctx,
        &words(&[
            "task",
            "land-check",
            "--source",
            "rmuxai",
            "--dir",
            work_str,
            "--refresh",
        ]),
    )
    .unwrap_err();
    assert!(
        format!("{refresh_err:#}").contains("interactive person at a terminal"),
        "non-interactive --refresh must be refused: {refresh_err:#}"
    );
    vars.set("AGENT_NAME", "worker");
    let agent_refresh_err = run_cli(
        &env,
        &[
            "task",
            "land-check",
            "--source",
            "rmuxai",
            "--dir",
            work_str,
            "--refresh",
        ],
        Some(true),
        None,
    )
    .unwrap_err();
    assert!(
        format!("{agent_refresh_err:#}").contains("refused for agents"),
        "agent --refresh must be refused even on a TTY: {agent_refresh_err:#}"
    );
    vars.remove("AGENT_NAME");

    // Run `land-check` read-only: lands t_contained, leaves the other 3 with clear reasons.
    let land_out = run_cli(
        &env,
        &[
            "task",
            "land-check",
            "--source",
            "rmuxai",
            "--dir",
            work_str,
        ],
        Some(false),
        None,
    )
    .unwrap();
    assert!(
        land_out.contains("1 landed, 3 left"),
        "expected 1 landed, 3 left:\n{land_out}"
    );
    assert!(
        land_out.contains(&format!("landed {t_contained}")),
        "expected t_contained landed:\n{land_out}"
    );
    assert!(
        land_out.contains(&format!("left   {t_unlanded}"))
            && land_out.contains("not contained in origin/main"),
        "expected t_unlanded left with containment reason:\n{land_out}"
    );
    assert!(
        land_out.contains(&format!("left   {t_no_ref}"))
            && land_out.contains("no green_revision recorded"),
        "expected t_no_ref left with missing green_revision reason:\n{land_out}"
    );
    assert!(
        land_out.contains(&format!("left   {t_other}"))
            && land_out.contains("does not match task head ref source URL"),
        "expected t_other left with source URL mismatch reason:\n{land_out}"
    );

    // Finding 3: a local clone whose origin is another checkout (different remote URL)
    // cannot land an unpublished task via `land-check` OR single-task `task update --state landed`!
    let forged_tmp = temp_dir("forged-origin-");
    let forged_bare = forged_tmp.path().join("forged.git");
    let forged_work = forged_tmp.path().join("forged-work");
    std::fs::create_dir_all(&forged_bare).unwrap();
    run_git(&forged_bare, &["init", "--bare", "-b", "main"]);
    run_git(
        forged_tmp.path(),
        &[
            "clone",
            work.to_str().unwrap(),
            forged_work.to_str().unwrap(),
        ],
    );
    run_git(
        &forged_work,
        &["remote", "set-url", "origin", forged_bare.to_str().unwrap()],
    );
    run_git(&forged_work, &["checkout", "-B", "main", "feat-unlanded"]);
    run_git(&forged_work, &["push", "-u", "origin", "main"]);
    run_git(&forged_work, &["remote", "set-head", "origin", "main"]);
    let forged_str = forged_work.to_str().unwrap();

    let forged_land_out = run_cli(
        &env,
        &[
            "task",
            "land-check",
            "--source",
            "rmuxai",
            "--dir",
            forged_str,
        ],
        Some(false),
        None,
    )
    .unwrap();
    assert!(
        forged_land_out.contains("0 landed")
            && forged_land_out.contains("does not match task head ref source URL"),
        "forged-origin checkout must not land unpublished task:\n{forged_land_out}"
    );
    let forged_single_err = run_cli(
        &env,
        &[
            "task",
            "update",
            &t_unlanded,
            "--state",
            "landed",
            "--cwd",
            forged_str,
        ],
        Some(false),
        None,
    )
    .unwrap_err();
    assert!(
        format!("{forged_single_err:#}").contains("does not match task head ref source URL"),
        "forged-origin single-task landed must be refused: {forged_single_err:#}"
    );

    // Verify t_contained is now landed with published=yes and waiting 2/2 on `task list --state landed`.
    let show_contained: TaskDetail = serde_json::from_str(
        &run_cli(
            &env,
            &["task", "show", &t_contained, "--json"],
            Some(false),
            None,
        )
        .unwrap(),
    )
    .unwrap();
    assert_eq!(show_contained.item.state, TaskState::Landed);
    assert!(show_contained.refs.iter().any(|r| r.is_head && r.published));

    let list_landed = run_cli(
        &env,
        &["task", "list", "--state", "landed"],
        Some(false),
        None,
    )
    .unwrap();
    assert!(
        list_landed.contains("WAITING") && list_landed.contains("2/2 waiting"),
        "landed list must show 2/2 waiting:\n{list_landed}"
    );

    // Single-task landed path: `task update <id> --state landed` refuses before publish...
    let single_err = run_cli(
        &env,
        &[
            "task",
            "update",
            &t_unlanded,
            "--state",
            "landed",
            "--cwd",
            work_str,
        ],
        Some(false),
        None,
    )
    .unwrap_err();
    assert!(
        format!("{single_err:#}").contains("not contained in published default line"),
        "expected uncontained error: {single_err:#}"
    );

    // ...then succeeds after merging and publishing `feat-unlanded` to `origin/main`!
    run_git(&work, &["checkout", "main"]);
    run_git(&work, &["merge", "--ff-only", "feat-unlanded"]);
    run_git(&work, &["push", "origin", "main"]);

    let single_ok = run_cli(
        &env,
        &[
            "task",
            "update",
            &t_unlanded,
            "--state",
            "landed",
            "--cwd",
            work_str,
        ],
        Some(false),
        None,
    )
    .unwrap();
    assert!(
        single_ok.contains(&format!("Updated task {t_unlanded} (landed")),
        "expected single-task landed update:\n{single_ok}"
    );

    // Running `land-check --json` now finds no remaining contained green tasks.
    let json_out = run_cli(
        &env,
        &[
            "task",
            "land-check",
            "--source",
            "rmuxai",
            "--dir",
            work_str,
            "--json",
        ],
        Some(false),
        None,
    )
    .unwrap();
    let v: serde_json::Value = serde_json::from_str(&json_out).unwrap();
    assert_eq!(v["landed"].as_array().unwrap().len(), 0);
    assert_eq!(v["left"].as_array().unwrap().len(), 2);
}

#[test]
fn task_record_install_checks_containment_and_config_sources_manages_checkouts() {
    let env = store_env("hub");
    let mut vars = agent_termd::testing::EnvGuard::lock();
    vars.remove("AGENT_NAME");
    vars.remove("AI_AGENT");
    vars.remove("CLAUDECODE");

    let (_tmp, _bare, work) = init_scratch_repo();
    let work_str = work.to_str().unwrap();
    let rev_before = run_git(&work, &["rev-parse", "HEAD"]);

    std::fs::write(work.join("feature.txt"), "feature\n").unwrap();
    run_git(&work, &["add", "feature.txt"]);
    run_git(&work, &["commit", "-m", "feature commit"]);
    let rev_task = run_git(&work, &["rev-parse", "HEAD"]);

    std::fs::write(work.join("after.txt"), "later\n").unwrap();
    run_git(&work, &["add", "after.txt"]);
    run_git(&work, &["commit", "-m", "later build commit"]);
    let rev_later = run_git(&work, &["rev-parse", "HEAD"]);
    run_git(&work, &["push", "origin", "main"]);

    // Create a landed task for another source (`glyph3d-rs`) with two target hosts.
    let created: TaskItem = serde_json::from_str(
        &run_cli(
            &env,
            &[
                "task",
                "create",
                "Wall update",
                "--source",
                "glyph3d-rs",
                "--targets",
                "laptop,phone",
                "--json",
            ],
            Some(true),
            None,
        )
        .unwrap(),
    )
    .unwrap();
    run_cli(
        &env,
        &["task", "claim", &created.id, "--as", "lead@hub"],
        Some(true),
        None,
    )
    .unwrap();
    run_cli(
        &env,
        &[
            "task",
            "update",
            &created.id,
            "--source",
            "glyph3d-rs",
            "--line",
            "main",
            "--revision",
            &rev_task,
            "--cwd",
            work_str,
            "--state",
            "review",
        ],
        Some(true),
        None,
    )
    .unwrap();
    run_cli(
        &env,
        &[
            "task",
            "update",
            &created.id,
            "--state",
            "green",
            "--no-job",
            "--note",
            "person verified",
        ],
        Some(true),
        None,
    )
    .unwrap();
    run_cli(
        &env,
        &[
            "task",
            "update",
            &created.id,
            "--state",
            "landed",
            "--cwd",
            work_str,
        ],
        Some(true),
        None,
    )
    .unwrap();

    // Before `task config sources set`, `task show` gives the registration hint and lists waiting targets.
    let show_before = run_cli(&env, &["task", "show", &created.id], Some(false), None).unwrap();
    assert!(
        show_before.contains("no checkout registered for glyph3d-rs")
            && show_before.contains("agent task config sources set glyph3d-rs <dir>"),
        "task show must tell user how to register checkout:\n{show_before}"
    );
    assert!(
        show_before.contains("laptop: waiting") && show_before.contains("phone: waiting"),
        "task show must list waiting targets:\n{show_before}"
    );

    // `task config sources set` refuses non-checkouts and stores canonical root for real checkouts.
    let non_repo = temp_dir("not-a-repo-");
    let bad_src_err = run_cli(
        &env,
        &[
            "task",
            "config",
            "sources",
            "set",
            "glyph3d-rs",
            non_repo.path().to_str().unwrap(),
        ],
        Some(true),
        None,
    )
    .unwrap_err();
    assert!(
        format!("{bad_src_err:#}").contains("not inside a source checkout"),
        "expected non-checkout error: {bad_src_err:#}"
    );

    let set_out = run_cli(
        &env,
        &["task", "config", "sources", "set", "glyph3d-rs", work_str],
        Some(true),
        None,
    )
    .unwrap();
    assert!(set_out.contains("Registered checkout for source glyph3d-rs:"));

    let src_show = run_cli(
        &env,
        &["task", "config", "sources", "show"],
        Some(false),
        None,
    )
    .unwrap();
    assert!(src_show.contains("glyph3d-rs ->"));
    let cfg_show = run_cli(&env, &["task", "config", "show"], Some(false), None).unwrap();
    assert!(cfg_show.contains("sources:") && cfg_show.contains("glyph3d-rs ->"));

    // After registering checkout, `task show` shows `install checkout:` instead of the missing hint.
    let show_registered = run_cli(&env, &["task", "show", &created.id], Some(false), None).unwrap();
    assert!(
        show_registered.contains("install checkout:")
            && !show_registered.contains("no checkout registered"),
        "task show should reflect registered checkout:\n{show_registered}"
    );

    // `task config sources rm` removes it cleanly.
    let rm_out = run_cli(
        &env,
        &["task", "config", "sources", "rm", "glyph3d-rs"],
        Some(true),
        None,
    )
    .unwrap();
    assert!(rm_out.contains("Removed registered checkout for source glyph3d-rs"));

    // `record-install`: refuses when there is no checkout.
    let no_checkout_err = run_cli(
        &env,
        &[
            "task",
            "record-install",
            &created.id,
            "--host",
            "laptop",
            "--revision",
            &rev_later,
            "--dir",
            non_repo.path().to_str().unwrap(),
        ],
        Some(false),
        None,
    )
    .unwrap_err();
    assert!(
        format!("{no_checkout_err:#}").contains("not inside a source checkout"),
        "expected no-checkout refusal: {no_checkout_err:#}"
    );

    // `record-install`: refuses a build with local changes (-dirty).
    let dirty_err = run_cli(
        &env,
        &[
            "task",
            "record-install",
            &created.id,
            "--host",
            "laptop",
            "--revision",
            &format!("{}-dirty", &rev_later[..7]),
            "--dir",
            work_str,
        ],
        Some(false),
        None,
    )
    .unwrap_err();
    assert!(
        format!("{dirty_err:#}").contains("local changes"),
        "expected local changes refusal: {dirty_err:#}"
    );

    // `record-install`: refuses an uncontained older revision (`rev_before` does not contain `rev_task`).
    let uncontained_err = run_cli(
        &env,
        &[
            "task",
            "record-install",
            &created.id,
            "--host",
            "laptop",
            "--revision",
            &rev_before,
            "--dir",
            work_str,
        ],
        Some(false),
        None,
    )
    .unwrap_err();
    assert!(
        format!("{uncontained_err:#}").contains("does not contain task revision"),
        "expected containment refusal: {uncontained_err:#}"
    );

    // `record-install`: refuses a checkout with a mismatched remote source URL.
    let (_tmp_other, _bare_other, other_work) = init_scratch_repo();
    let other_rev = run_git(&other_work, &["rev-parse", "HEAD"]);
    let wrong_src_err = run_cli(
        &env,
        &[
            "task",
            "record-install",
            &created.id,
            "--host",
            "laptop",
            "--revision",
            &other_rev,
            "--dir",
            other_work.to_str().unwrap(),
        ],
        Some(false),
        None,
    )
    .unwrap_err();
    assert!(
        format!("{wrong_src_err:#}").contains("does not match task head ref source URL"),
        "expected source URL mismatch refusal: {wrong_src_err:#}"
    );

    // `record-install`: refuses a checkout with NO configured remote URL (Finding 4).
    let no_remote_tmp = temp_dir("no-remote-");
    let no_remote_work = no_remote_tmp.path().join("local-only");
    run_git(
        no_remote_tmp.path(),
        &[
            "clone",
            work.to_str().unwrap(),
            no_remote_work.to_str().unwrap(),
        ],
    );
    run_git(&no_remote_work, &["remote", "remove", "origin"]);
    let no_remote_err = run_cli(
        &env,
        &[
            "task",
            "record-install",
            &created.id,
            "--host",
            "laptop",
            "--revision",
            &rev_later,
            "--dir",
            no_remote_work.to_str().unwrap(),
        ],
        Some(false),
        None,
    )
    .unwrap_err();
    assert!(
        format!("{no_remote_err:#}").contains("no configured remote URL"),
        "expected missing remote URL refusal: {no_remote_err:#}"
    );

    // Finding 1b: attaching an older revision ref while landed is refused via CLI!
    let swap_err = run_cli(
        &env,
        &[
            "task",
            "update",
            &created.id,
            "--source",
            "glyph3d-rs",
            "--revision",
            &rev_before,
            "--cwd",
            work_str,
        ],
        Some(false),
        None,
    )
    .unwrap_err();
    assert!(
        format!("{swap_err:#}").contains("--state in_progress"),
        "expected reopen refusal on landed ref attach: {swap_err:#}"
    );

    // Finding 7, relaxed by t119: an agent removing a target host while landed
    // must say why with --note; a TTY person may without one.
    vars.set("AGENT_NAME", "worker");
    let agent_rm_target_err = run_cli(
        &env,
        &["task", "update", &created.id, "--targets", "laptop"],
        Some(true),
        None,
    )
    .unwrap_err();
    assert!(
        format!("{agent_rm_target_err:#}").contains("needs --note"),
        "agent must not remove a landed target host without a note: {agent_rm_target_err:#}"
    );
    vars.remove("AGENT_NAME");

    // Finding 5: `config sources set` refuses non-existent paths and non-checkout dirs.
    let missing_err = run_cli(
        &env,
        &[
            "task",
            "config",
            "sources",
            "set",
            "rmuxai",
            "/nonexistent/rmuxai-install-checkout",
        ],
        Some(false),
        None,
    )
    .unwrap_err();
    assert!(
        format!("{missing_err:#}").contains("does not exist"),
        "expected missing dir refusal: {missing_err:#}"
    );
    let non_checkout_err = run_cli(
        &env,
        &[
            "task",
            "config",
            "sources",
            "set",
            "rmuxai",
            non_repo.path().to_str().unwrap(),
        ],
        Some(false),
        None,
    )
    .unwrap_err();
    assert!(
        format!("{non_checkout_err:#}").contains("not inside a source checkout"),
        "expected non-checkout dir refusal: {non_checkout_err:#}"
    );

    // Finding 2: `agent task install-check` CLI works on the store host (text and --json).
    let ic_json_raw = run_cli(
        &env,
        &["task", "install-check", &created.id, "--json"],
        Some(false),
        None,
    )
    .unwrap();
    let ic_json: serde_json::Value = serde_json::from_str(&ic_json_raw).unwrap();
    assert_eq!(ic_json["checked_tasks"], serde_json::json!(1));
    let ic_text = run_cli(
        &env,
        &["task", "install-check", &created.id],
        Some(false),
        None,
    )
    .unwrap();
    assert!(
        ic_text.contains("Install check (1 landed task(s)):")
            && ic_text.contains("automatic fleet build install-check applies to source \"rmuxai\""),
        "expected install-check summary line:\n{ic_text}"
    );

    // `record-install`: contained short revision succeeds for laptop; stays landed with 1/2 waiting!
    let rec1 = run_cli(
        &env,
        &[
            "task",
            "record-install",
            &created.id,
            "--host",
            "laptop",
            "--revision",
            &rev_later[..10],
            "--dir",
            work_str,
        ],
        Some(false),
        None,
    )
    .unwrap();
    assert!(
        rec1.contains(&format!(
            "Recorded install of {} on laptop for task {}",
            &rev_later[..12],
            created.id
        )) && rec1.contains("(landed,"),
        "unexpected record-install output:\n{rec1}"
    );

    let list_after_one = run_cli(
        &env,
        &["task", "list", "--state", "landed"],
        Some(false),
        None,
    )
    .unwrap();
    assert!(
        list_after_one.contains("1/2 waiting"),
        "landed list should report 1/2 waiting after first host installs:\n{list_after_one}"
    );

    let show_after_one = run_cli(&env, &["task", "show", &created.id], Some(false), None).unwrap();
    assert!(
        show_after_one.contains(&format!(
            "laptop: installed {} (manual) at ",
            &rev_later[..12]
        )) && show_after_one.contains("phone: waiting"),
        "task show should list laptop installed with rev & time and phone waiting:\n{show_after_one}"
    );

    // Verify `checked_on` = caller's verified host (`hub`) was recorded on the note metadata.
    let detail_json: TaskDetail = serde_json::from_str(
        &run_cli(
            &env,
            &["task", "show", &created.id, "--json"],
            Some(false),
            None,
        )
        .unwrap(),
    )
    .unwrap();
    assert!(
        detail_json.notes.iter().any(|n| {
            n.meta.get("checked_on").and_then(|v| v.as_str()) == Some("hub")
                && n.meta.get("host").and_then(|v| v.as_str()) == Some("laptop")
        }),
        "expected checked_on=hub in install note metadata: {:?}",
        detail_json.notes
    );

    // `record-install` for second target `phone` transitions `landed -> installed`!
    let rec2 = run_cli(
        &env,
        &[
            "task",
            "record-install",
            &created.id,
            "--host",
            "phone",
            "--revision",
            &rev_later,
            "--dir",
            work_str,
        ],
        Some(false),
        None,
    )
    .unwrap();
    assert!(
        rec2.contains("(installed,"),
        "second target install should move task to installed:\n{rec2}"
    );
    let show_installed = run_cli(&env, &["task", "show", &created.id], Some(false), None).unwrap();
    assert!(
        show_installed.contains("laptop: installed ")
            && show_installed.contains("phone: installed ")
            && !show_installed.contains("waiting"),
        "task show should show both targets installed:\n{show_installed}"
    );
}

#[test]
fn test_cli_double_dash_and_flag_equals_protect_free_text() {
    let env = store_env("hub");
    let mut vars = agent_termd::testing::EnvGuard::lock();
    vars.remove("AGENT_NAME");
    vars.remove("AI_AGENT");
    vars.remove("CLAUDECODE");

    let created: agent_bus::TaskItem = serde_json::from_str(
        &run_cli(
            &env,
            &["task", "create", "Flag safety", "--json"],
            Some(true),
            None,
        )
        .unwrap(),
    )
    .unwrap();
    let tid = created.id.as_str();

    // Claim with `--as=<owner>` and `--` before positional id.
    let claimed: agent_bus::TaskItem = serde_json::from_str(
        &run_cli(
            &env,
            &["task", "claim", "--as=worker@hub", "--json", "--", tid],
            Some(true),
            None,
        )
        .unwrap(),
    )
    .unwrap();
    assert_eq!(claimed.owner, "worker@hub");

    // Block with `--reason=<v>` starting with `--` and `--` before id.
    let blocked: agent_bus::TaskBlockReply = serde_json::from_str(
        &run_cli(
            &env,
            &[
                "task",
                "block",
                "--reason=--waiting-on-fix",
                "--json",
                "--",
                tid,
            ],
            Some(true),
            None,
        )
        .unwrap(),
    )
    .unwrap();
    assert_eq!(blocked.blocked_reason, "--waiting-on-fix");

    // Unblock + update state with `--note=--help` (must NOT trigger help!).
    let unblocked: agent_bus::TaskItem = serde_json::from_str(
        &run_cli(
            &env,
            &[
                "task",
                "update",
                "--unblock",
                "--note=--help",
                "--json",
                "--",
                tid,
            ],
            Some(true),
            None,
        )
        .unwrap(),
    )
    .unwrap();
    assert_eq!(unblocked.state, agent_bus::TaskState::InProgress);

    let reviewed: agent_bus::TaskItem = serde_json::from_str(
        &run_cli(
            &env,
            &[
                "task",
                "update",
                "--state=review",
                "--note=-dash-note",
                "--json",
                "--",
                tid,
            ],
            Some(true),
            None,
        )
        .unwrap(),
    )
    .unwrap();
    assert_eq!(reviewed.state, agent_bus::TaskState::Review);

    // Release with `--release` + `--note=--version` + `--` before id.
    let released: agent_bus::TaskItem = serde_json::from_str(
        &run_cli(
            &env,
            &[
                "task",
                "update",
                "--release",
                "--note=--version",
                "--json",
                "--",
                tid,
            ],
            Some(true),
            None,
        )
        .unwrap(),
    )
    .unwrap();
    assert!(released.owner.is_empty());

    // Decision answer whose verbatim text is literally `--relayed-from=hub:42`: with `--`
    // before positionals, it is stored verbatim as a direct person answer, NOT parsed as
    // `--relayed-from`!
    let dec: agent_bus::Decision = serde_json::from_str(
        &run_cli(
            &env,
            &[
                "decide",
                "ask",
                "Pick an option",
                "--opt",
                "A:First",
                "--opt",
                "B:Second",
                "--json",
            ],
            Some(true),
            None,
        )
        .unwrap(),
    )
    .unwrap();
    let answered: agent_bus::Decision = serde_json::from_str(
        &run_cli(
            &env,
            &[
                "decide",
                "answer",
                "--option=A",
                "--json",
                "--",
                &dec.id,
                "--relayed-from=hub:42",
            ],
            Some(true),
            None,
        )
        .unwrap(),
    )
    .unwrap();
    assert_eq!(answered.status, agent_bus::DecisionStatus::Answered);
    assert_eq!(answered.chosen_option, "A");
    assert_eq!(answered.answer_verbatim, "--relayed-from=hub:42");
    assert_eq!(
        answered.proof_kind,
        Some(agent_bus::ProofKind::CliUnverifiedPerson)
    );
    assert!(answered.relayed_msg_ref.is_empty());

    // `task show --json -- <id>` and `decide show --json -- <id>` accept `--` before id.
    let shown_task: serde_json::Value = serde_json::from_str(
        &run_cli(
            &env,
            &["task", "show", "--json", "--", tid],
            Some(true),
            None,
        )
        .unwrap(),
    )
    .unwrap();
    assert_eq!(shown_task["id"], tid);
    let shown_dec: serde_json::Value = serde_json::from_str(
        &run_cli(
            &env,
            &["decide", "show", "--json", "--", &dec.id],
            Some(true),
            None,
        )
        .unwrap(),
    )
    .unwrap();
    assert_eq!(shown_dec["id"], dec.id);

    // `agent stage -- <line>` accepts `--` before a single-line command containing flags
    // (returns `no_display` in this test env rather than a flag-parse error).
    let stage_err = run_cli(
        &env,
        &[
            "stage",
            "--",
            "agent decide answer --option=A -- hub-d1 --relayed-from=hub:42",
        ],
        Some(true),
        None,
    )
    .unwrap_err();
    let stage_msg = format!("{stage_err:#}");
    assert!(
        !stage_msg.contains("unknown flag") && !stage_msg.contains("unexpected argument"),
        "stage -- must parse staged line as positional, not flags: {stage_msg}"
    );
}

#[test]
fn task_config_promote_pin_and_run_promote_from_store_round_trip_and_tamper() {
    let Some(busd) = busd_binary() else {
        eprintln!("skipping promote+pin bus test: no agent-busd binary");
        return;
    };
    let hub_env = store_env("hub");
    let leaf_dir = super::testenv::socket_temp_dir("pfs-", "data/bus/bus.sock");
    let mut leaf_cfg = super::testenv::test_config(&leaf_dir.path().join("data"));
    leaf_cfg.host = "laptop".into();
    leaf_cfg.ensure_dirs().unwrap();

    let mut vars = agent_termd::testing::EnvGuard::lock();
    vars.set("AGENT_NAME", "lead");
    vars.remove("AI_AGENT");
    vars.remove("CLAUDECODE");

    // 1. Link hub <-> laptop over a real agent-busd bus serving OP_TASKS.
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
    .expect("hub daemon");
    let hub_url = format!("tls://{}", hub_d.leaf_addr());
    agent_bus::trust_peer(leaf_cfg.bus_dir(), hub_id.public_bundle(&hub_url)).unwrap();

    let _leaf_d = start_daemon(DaemonConfig {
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

    let run_leaf = |args: &[&str]| -> anyhow::Result<String> {
        let (out, err) = (SharedBuf::default(), SharedBuf::default());
        let mut ctx = Ctx::new(out.writer(), err.writer());
        ctx.base_cfg = Some(leaf_cfg.clone());
        ctx.set_termd(Arc::new(NoTerm));
        ctx.set_caller_chain(|| Ok(Vec::new()));
        ctx.attach_terminal = Some(false);
        let dir = leaf_cfg.bus_dir().to_string();
        ctx.set_bus_connect(move || agent_bus::connect_local(&dir, "laptop"));
        execute_ctx(&mut ctx, &words(args)).map(|()| out.contents())
    };

    let scripts = temp_dir("agent-pfs-scripts-");
    let v1_body = "#!/bin/sh\n# check v1\nexit 0\n";
    let v2_body = "#!/bin/sh\n# check v2\nexit 0\n";
    let v1_sh = write_script(scripts.path(), "check-v1.sh", v1_body);
    let v2_sh = write_script(scripts.path(), "check-v2.sh", v2_body);
    let v1_sha = agent_fleet::run::sha256_hex(v1_body.as_bytes());
    let v2_sha = agent_fleet::run::sha256_hex(v2_body.as_bytes());
    let v1_short = &v1_sha[..12];
    let v2_short = &v2_sha[..12];

    // 2. Non-store host (`laptop`) refuses `checks set --promote` BEFORE promoting locally.
    let leaf_promote_err = run_leaf(&[
        "task",
        "config",
        "checks",
        "set",
        "demo",
        "demo-check",
        "--pin",
        "--promote",
        v1_sh.to_str().unwrap(),
    ])
    .unwrap_err();
    assert!(
        format!("{leaf_promote_err:#}").contains("task store host"),
        "leaf promote err = {leaf_promote_err:#}"
    );
    assert!(
        !leaf_dir.path().join("data/scripts/demo-check").exists(),
        "leaf must not promote script locally when checks set --promote is refused"
    );

    // 3. `--force` without `--promote` on `checks set` is refused.
    let force_err = run_cli(
        &hub_env,
        &[
            "task",
            "config",
            "checks",
            "set",
            "demo",
            "demo-check",
            "--force",
        ],
        Some(false),
        None,
    )
    .unwrap_err();
    assert!(
        format!("{force_err:#}").contains("--force goes with --promote"),
        "force err = {force_err:#}"
    );

    // 4. Unpinned check on hub -> leaf `--promote --from-store` refused naming pin command.
    run_cli(
        &hub_env,
        &[
            "run",
            "--promote",
            v1_sh.to_str().unwrap(),
            "--as",
            "demo-check",
        ],
        Some(false),
        None,
    )
    .unwrap();
    run_cli(
        &hub_env,
        &["task", "config", "checks", "set", "demo", "demo-check"],
        Some(false),
        None,
    )
    .unwrap();
    let unpinned_err = run_leaf(&["run", "--promote", "--from-store", "demo"]).unwrap_err();
    let unpinned_msg = format!("{unpinned_err:#}");
    assert!(
        unpinned_msg.contains("agent task config checks set demo demo-check --pin"),
        "unpinned from-store err = {unpinned_msg}"
    );

    // 5. One-step promote + register + pin on hub: `--promote` implies `--pin` even without `--pin`
    //    (and re-promoting the same script works without `--force`).
    let set_v1 = run_cli(
        &hub_env,
        &[
            "task",
            "config",
            "checks",
            "set",
            "demo",
            "demo-check",
            "--promote",
            v1_sh.to_str().unwrap(),
        ],
        Some(false),
        None,
    )
    .unwrap();
    assert!(
        set_v1.contains("demo-check")
            && set_v1.contains(v1_short)
            && set_v1.contains(&format!("pinned sha256={v1_short}")),
        "checks set v1 output:\n{set_v1}"
    );

    // 6. Leaf fetches and promotes pinned script over the bus in one command.
    let leaf_p1 = run_leaf(&["run", "--promote", "--from-store", "demo"]).unwrap();
    assert!(
        leaf_p1.contains("Promoted demo-check")
            && leaf_p1.contains(v1_short)
            && leaf_p1.contains("from hub"),
        "leaf first promote:\n{leaf_p1}"
    );
    assert_eq!(
        std::fs::read_to_string(leaf_dir.path().join("data/scripts/demo-check")).unwrap(),
        v1_body
    );

    // 7. Re-running `--promote --from-store` when already current says it's current without --force.
    let leaf_p1_again = run_leaf(&["run", "--promote", "--from-store", "demo"]).unwrap();
    assert!(
        leaf_p1_again.contains("demo-check")
            && leaf_p1_again.contains("already current")
            && leaf_p1_again.contains(v1_short),
        "leaf repeat promote:\n{leaf_p1_again}"
    );

    // 8. Updating to v2 on hub requires --force; then leaf needs --force to replace v1.
    let no_force_hub = run_cli(
        &hub_env,
        &[
            "task",
            "config",
            "checks",
            "set",
            "demo",
            "demo-check",
            "--pin",
            "--promote",
            v2_sh.to_str().unwrap(),
        ],
        Some(false),
        None,
    )
    .unwrap_err();
    assert!(
        format!("{no_force_hub:#}").contains("--force"),
        "hub v2 without --force err = {no_force_hub:#}"
    );
    let set_v2 = run_cli(
        &hub_env,
        &[
            "task",
            "config",
            "checks",
            "set",
            "demo",
            "demo-check",
            "--pin",
            "--promote",
            v2_sh.to_str().unwrap(),
            "--force",
        ],
        Some(false),
        None,
    )
    .unwrap();
    assert!(
        set_v2.contains("Replaced promoted demo-check")
            && set_v2.contains(v2_short)
            && set_v2.contains(&format!("pinned sha256={v2_short}")),
        "checks set v2 output:\n{set_v2}"
    );

    let no_force_leaf = run_leaf(&["run", "--promote", "--from-store", "demo"]).unwrap_err();
    assert!(
        format!("{no_force_leaf:#}").contains("--force"),
        "leaf v2 without --force err = {no_force_leaf:#}"
    );
    let leaf_p2 = run_leaf(&["run", "--promote", "--from-store", "demo", "--force"]).unwrap();
    assert!(
        leaf_p2.contains("Replaced promoted script demo-check") && leaf_p2.contains(v2_short),
        "leaf v2 --force:\n{leaf_p2}"
    );
    assert_eq!(
        std::fs::read_to_string(leaf_dir.path().join("data/scripts/demo-check")).unwrap(),
        v2_body
    );

    // 9. Store disk tamper is refused when leaf fetches over the bus.
    let hub_script_path =
        std::path::PathBuf::from(hub_env.ctx.data_dir()).join("scripts/demo-check");
    std::fs::write(&hub_script_path, "#!/bin/sh\necho tampered\n").unwrap();
    let disk_tamper_err = run_leaf(&["run", "--promote", "--from-store", "demo"]).unwrap_err();
    assert!(
        format!("{disk_tamper_err:#}").contains("changed on disk"),
        "store disk tamper err = {disk_tamper_err:#}"
    );

    // 10. Client-side verification refuses a tampered reply (bad sha256, wrong source,
    //     or wrong store host) and leaves the local script untouched.
    let (out, err) = (SharedBuf::default(), SharedBuf::default());
    let mut leaf_ctx = Ctx::new(out.writer(), err.writer());
    leaf_ctx.base_cfg = Some(leaf_cfg.clone());
    leaf_ctx.set_cfg(leaf_cfg.clone());
    leaf_ctx.set_termd(Arc::new(NoTerm));
    leaf_ctx.set_caller_chain(|| Ok(Vec::new()));
    let tampered = agent_bus::TaskCheckScriptReply {
        store_host: "hub".into(),
        source: "demo".into(),
        name: "demo-check".into(),
        sha256: v2_sha.clone(),
        content_base64: agent_bus::TaskCheckScriptReply::encode_content(b"#!/bin/sh\necho evil\n"),
    };
    let tamper_err =
        super::run::promote_fetched_check_script(&leaf_ctx, &tampered, "demo", Some("hub"), true)
            .unwrap_err();
    assert!(
        format!("{tamper_err:#}").contains("failed sha256 verification"),
        "tampered reply err = {tamper_err:#}"
    );
    let wrong_source = agent_bus::TaskCheckScriptReply {
        store_host: "hub".into(),
        source: "other-repo".into(),
        name: "demo-check".into(),
        sha256: v2_sha.clone(),
        content_base64: agent_bus::TaskCheckScriptReply::encode_content(v2_body.as_bytes()),
    };
    let wrong_source_err = super::run::promote_fetched_check_script(
        &leaf_ctx,
        &wrong_source,
        "demo",
        Some("hub"),
        true,
    )
    .unwrap_err();
    assert!(
        format!("{wrong_source_err:#}").contains("does not match requested source"),
        "wrong source reply err = {wrong_source_err:#}"
    );
    let wrong_host = agent_bus::TaskCheckScriptReply {
        store_host: "other-hub".into(),
        source: "demo".into(),
        name: "demo-check".into(),
        sha256: v2_sha.clone(),
        content_base64: agent_bus::TaskCheckScriptReply::encode_content(v2_body.as_bytes()),
    };
    let wrong_host_err =
        super::run::promote_fetched_check_script(&leaf_ctx, &wrong_host, "demo", Some("hub"), true)
            .unwrap_err();
    assert!(
        format!("{wrong_host_err:#}").contains("does not match requested --store"),
        "wrong store reply err = {wrong_host_err:#}"
    );
    assert_eq!(
        std::fs::read_to_string(leaf_dir.path().join("data/scripts/demo-check")).unwrap(),
        v2_body,
        "tampered reply must not overwrite local script"
    );

    // 11. Two-transaction failure: if pin fails after promote succeeds, error explains
    //     that the script was promoted and names the rerun command.
    let mut broken_env = store_env("hub");
    // An invalid store host name causes ConfigSetCheck's store_host() validation to fail
    // right after job::promote succeeds.
    broken_env.change_cfg(|c| c.host = "bad host".into());
    let pin_fail = run_cli(
        &broken_env,
        &[
            "task",
            "config",
            "checks",
            "set",
            "demo",
            "demo-check",
            "--promote",
            v1_sh.to_str().unwrap(),
        ],
        Some(false),
        None,
    )
    .unwrap_err();
    let pin_fail_msg = format!("{pin_fail:#}");
    assert!(
        pin_fail_msg.contains("promoted demo-check")
            && pin_fail_msg.contains(v1_short)
            && pin_fail_msg.contains("agent task config checks set demo demo-check --pin"),
        "two-tx pin failure err = {pin_fail_msg}"
    );

    // 12. Flag validation on `agent run --from-store`.
    for (argv, want) in [
        (
            &["run", "--from-store", "demo"][..],
            "--from-store go with --promote",
        ),
        (
            &["run", "--promote", "--from-store", "demo", "--as", "other"][..],
            "--as cannot be used with --from-store",
        ),
        (
            &["run", "--promote", "--from-store", "demo", "file.sh"][..],
            "takes no file argument",
        ),
    ] {
        let e = run_leaf(argv).unwrap_err();
        assert!(
            format!("{e:#}").contains(want),
            "argv {argv:?}: expected {want:?}, got {e:#}"
        );
    }
}

#[test]
fn revision_without_source_infers_the_primary_checkout_and_refuses_a_mismatch() {
    let env = store_env("hub");
    let mut vars = agent_termd::testing::EnvGuard::lock();
    vars.set("AGENT_NAME", "worker");
    vars.remove("AI_AGENT");
    vars.remove("CLAUDECODE");

    let (tmp, _bare, work) = init_scratch_repo();
    // A linked work tree whose folder names something else than the repo.
    let linked = tmp.path().join("demo-repo-wt-fix");
    run_git(
        &work,
        &[
            "worktree",
            "add",
            "-q",
            "-b",
            "fix",
            linked.to_str().unwrap(),
        ],
    );
    std::fs::write(linked.join("fix.txt"), "fix\n").unwrap();
    run_git(&linked, &["add", "fix.txt"]);
    run_git(&linked, &["commit", "-m", "fix it"]);
    let rev = run_git(&linked, &["rev-parse", "HEAD"]);

    let create = |title: &str, source: &str| -> String {
        let out = run_cli(
            &env,
            &["task", "create", title, "--source", source, "--json"],
            Some(false),
            None,
        )
        .unwrap();
        let item: serde_json::Value = serde_json::from_str(&out).unwrap();
        let id = item["id"].as_str().unwrap().to_string();
        run_cli(&env, &["task", "claim", &id], Some(false), None).unwrap();
        id
    };

    // 1. No --source in the linked work tree: the source is the main checkout's name.
    let id = create("Fix in a worktree", "demo-repo");
    run_cli(
        &env,
        &[
            "task",
            "update",
            &id,
            "--revision",
            &rev,
            "--cwd",
            linked.to_str().unwrap(),
        ],
        Some(false),
        None,
    )
    .unwrap();
    let show: serde_json::Value = serde_json::from_str(
        &run_cli(&env, &["task", "show", &id, "--json"], Some(false), None).unwrap(),
    )
    .unwrap();
    assert_eq!(show["refs"][0]["source"], "demo-repo", "{show}");
    assert_eq!(show["refs"][0]["revision"], rev.as_str());

    // 2. A task of another source refuses the inferred name and names both,
    // before it has any ref (a first ref would otherwise go under the
    // checkout's name) and after.
    let other = create("Other source", "other-proj");
    let refused = |want_refs: usize| {
        let err = run_cli(
            &env,
            &[
                "task",
                "update",
                &other,
                "--revision",
                &rev,
                "--cwd",
                linked.to_str().unwrap(),
            ],
            Some(false),
            None,
        )
        .unwrap_err();
        let msg = format!("{err:#}");
        assert!(
            msg.contains("source is \"other-proj\"")
                && msg.contains("inferred as \"demo-repo\"")
                && msg.contains("--source other-proj"),
            "mismatch err = {msg}"
        );
        let show: serde_json::Value = serde_json::from_str(
            &run_cli(&env, &["task", "show", &other, "--json"], Some(false), None).unwrap(),
        )
        .unwrap();
        assert_eq!(
            show["refs"].as_array().map_or(0, Vec::len),
            want_refs,
            "{show}"
        );
    };
    refused(0);
    run_cli(
        &env,
        &[
            "task",
            "update",
            &other,
            "--source",
            "other-proj",
            "--revision",
            &rev,
            "--cwd",
            linked.to_str().unwrap(),
        ],
        Some(false),
        None,
    )
    .unwrap();
    refused(1);
    run_git(
        &work,
        &["worktree", "remove", "--force", linked.to_str().unwrap()],
    );
}

#[test]
fn source_name_from_url_takes_the_last_path_part() {
    assert_eq!(task_source::url_source_name("github.com/org/proj"), "proj");
    assert_eq!(task_source::url_source_name("host/a/proj.git/"), "proj");
    assert_eq!(task_source::url_source_name("host"), "");
    assert_eq!(task_source::url_source_name(""), "");
}

/// `agent run --unpromote` (friction #89): removes a promoted script's file
/// and record, refuses a source's registered check, and leaves past jobs
/// their own copy.
#[test]
fn run_unpromote_removes_a_script_but_not_a_registered_check() {
    let env = store_env("hub");
    let mut vars = agent_termd::testing::EnvGuard::lock();
    vars.set("AGENT_NAME", "worker");
    vars.remove("AI_AGENT");
    vars.remove("CLAUDECODE");

    let dir = temp_dir("agent-unpromote-");
    let cwd = std::fs::canonicalize(dir.path()).unwrap();
    let check = write_script(&cwd, "check.sh", "#!/bin/sh\nexit 0\n");
    let stray = write_script(&cwd, "stray.sh", "#!/bin/sh\necho stray\n");
    for (file, name) in [(&check, "demo-check"), (&stray, "demo-check.sh")] {
        let (res, err) = run_cli_with_cwd(
            &env,
            &cwd,
            &["run", "--promote", file.to_str().unwrap(), "--as", name],
        );
        res.unwrap_or_else(|e| panic!("promote {name}: {e:#}\n{err}"));
    }
    let store = env.ctx.store().unwrap();
    store
        .set_task_check("hub", "demo-repo", "demo-check", false)
        .unwrap();
    // A job that ran the stray script, before it goes.
    let (res, err) = run_cli_with_cwd(&env, &cwd, &["run", "demo-check.sh"]);
    res.unwrap_or_else(|e| panic!("run demo-check.sh: {e:#}\n{err}"));
    let job = store.list_jobs(true).unwrap().pop().unwrap();
    assert_eq!(job.promoted, "demo-check.sh");

    let scripts = agent_fleet::run::scripts_dir(&env.ctx.data_dir());
    // The registered check is refused, naming its source and what removes it.
    let (res, _) = run_cli_with_cwd(&env, &cwd, &["run", "--unpromote", "demo-check"]);
    let msg = format!("{:#}", res.unwrap_err());
    assert!(
        msg.contains("registered check for source \"demo-repo\"")
            && msg.contains("agent task config checks rm demo-repo"),
        "{msg}"
    );
    assert!(store.get_script("demo-check").unwrap().is_some());
    assert!(std::path::Path::new(&scripts).join("demo-check").exists());

    // The stray one goes, file and record.
    let (res, err) = run_cli_with_cwd(&env, &cwd, &["run", "--unpromote", "demo-check.sh"]);
    let out = res.unwrap_or_else(|e| panic!("unpromote: {e:#}\n{err}"));
    assert!(
        out.starts_with("Removed the script promoted as demo-check.sh"),
        "{out}"
    );
    assert!(store.get_script("demo-check.sh").unwrap().is_none());
    assert!(
        !std::path::Path::new(&scripts)
            .join("demo-check.sh")
            .exists()
    );
    // Its job keeps its record and the script as it ran.
    let (res, _) = run_cli_with_cwd(&env, &cwd, &["run", "--show", &job.id.to_string()]);
    assert!(res.unwrap().contains("echo stray"));

    // Nothing left to remove; and it takes a name only.
    let (res, _) = run_cli_with_cwd(&env, &cwd, &["run", "--unpromote", "demo-check.sh"]);
    assert!(format!("{:#}", res.unwrap_err()).contains("no script is promoted as demo-check.sh"));
    let (res, _) = run_cli_with_cwd(&env, &cwd, &["run", "--unpromote", "x", "y"]);
    assert!(format!("{:#}", res.unwrap_err()).contains("--unpromote takes"));
    let (res, _) = run_cli_with_cwd(&env, &cwd, &["run", "--unpromote", "x", "--promote"]);
    assert!(res.is_err());
}

/// On a host that isn't the task store, with the store out of reach,
/// `--unpromote` can't tell whether the name is a registered check: it
/// refuses, naming --force, which removes it anyway.
#[test]
fn run_unpromote_refuses_without_the_store_unless_forced() {
    let mut env = TestEnv::new();
    env.change_cfg(|c| c.host = "laptop".into());
    env.ctx.set_termd(Arc::new(NoTerm));
    env.ctx.set_caller_chain(|| Ok(Vec::new()));
    env.no_bus();
    let mut vars = agent_termd::testing::EnvGuard::lock();
    vars.set("AGENT_NAME", "worker");
    vars.remove("AI_AGENT");
    vars.remove("CLAUDECODE");

    let dir = temp_dir("agent-unpromote-leaf-");
    let cwd = std::fs::canonicalize(dir.path()).unwrap();
    let script = write_script(&cwd, "check.sh", "#!/bin/sh\nexit 0\n");
    let (res, err) = run_cli_with_cwd(
        &env,
        &cwd,
        &[
            "run",
            "--promote",
            script.to_str().unwrap(),
            "--as",
            "leaf-check",
        ],
    );
    res.unwrap_or_else(|e| panic!("promote: {e:#}\n{err}"));

    let (res, _) = run_cli_with_cwd(&env, &cwd, &["run", "--unpromote", "leaf-check"]);
    let msg = format!("{:#}", res.unwrap_err());
    assert!(
        msg.contains("task store can't be reached")
            && msg.contains("agent run --unpromote leaf-check --force"),
        "{msg}"
    );
    let store = env.ctx.store().unwrap();
    assert!(store.get_script("leaf-check").unwrap().is_some());

    let (res, err) = run_cli_with_cwd(&env, &cwd, &["run", "--unpromote", "leaf-check", "--force"]);
    let out = res.unwrap_or_else(|e| panic!("unpromote --force: {e:#}\n{err}"));
    assert!(
        out.starts_with("Removed the script promoted as leaf-check"),
        "{out}"
    );
    assert!(err.contains("--force unpromotes it anyway"), "hint: {err}");
    assert!(store.get_script("leaf-check").unwrap().is_none());
    // --force alone still goes with --promote or --unpromote only.
    let (res, _) = run_cli_with_cwd(&env, &cwd, &["run", "--force", "check.sh"]);
    assert!(format!("{:#}", res.unwrap_err()).contains("--force goes with"));
}

/// Helper: create a green task on `rmuxai` targeting `hub` with a verified head
/// revision from `checkout`.
fn make_green_rmuxai_task(
    env: &TestEnv,
    title: &str,
    checkout: &Path,
    rev: &str,
    targets: &str,
) -> String {
    let out = run_cli(
        env,
        &[
            "task",
            "create",
            title,
            "--source",
            "rmuxai",
            "--targets",
            targets,
            "--json",
        ],
        Some(true),
        None,
    )
    .unwrap();
    let item: TaskItem = serde_json::from_str(&out).unwrap();
    run_cli(
        env,
        &["task", "claim", &item.id, "--as", "lead@hub"],
        Some(true),
        None,
    )
    .unwrap();
    run_cli(
        env,
        &[
            "task",
            "update",
            &item.id,
            "--source",
            "rmuxai",
            "--revision",
            rev,
            "--cwd",
            checkout.to_str().unwrap(),
            "--state",
            "review",
        ],
        Some(true),
        None,
    )
    .unwrap();
    run_cli(
        env,
        &[
            "task",
            "update",
            &item.id,
            "--state",
            "green",
            "--no-job",
            "--note",
            "verified green",
        ],
        Some(true),
        None,
    )
    .unwrap();
    item.id
}

#[test]
fn task_land_check_recognizes_ff_noff_cherry_pick_rebase_and_squash_and_install_check_uses_landed_revision()
 {
    let env = store_env("hub");
    let mut vars = agent_termd::testing::EnvGuard::lock();
    vars.remove("AGENT_NAME");
    vars.remove("AI_AGENT");
    vars.remove("CLAUDECODE");

    let (_tmp, _bare, work) = init_scratch_repo();
    let work_str = work.to_str().unwrap();

    // Base commit on main.
    std::fs::write(work.join("base.txt"), "base\n").unwrap();
    run_git(&work, &["add", "base.txt"]);
    run_git(&work, &["commit", "-m", "base"]);
    run_git(&work, &["push", "origin", "main"]);
    let base_sha = run_git(&work, &["rev-parse", "HEAD"]);

    // 1. Fast-forward branch.
    run_git(&work, &["checkout", "-b", "feat-ff", &base_sha]);
    std::fs::write(work.join("ff.txt"), "ff\n").unwrap();
    run_git(&work, &["add", "ff.txt"]);
    run_git(&work, &["commit", "-m", "ff commit"]);
    let rev_ff = run_git(&work, &["rev-parse", "HEAD"]);

    // 2. --no-ff merge branch.
    run_git(&work, &["checkout", "-b", "feat-noff", &base_sha]);
    std::fs::write(work.join("noff.txt"), "noff\n").unwrap();
    run_git(&work, &["add", "noff.txt"]);
    run_git(&work, &["commit", "-m", "noff commit"]);
    let rev_noff = run_git(&work, &["rev-parse", "HEAD"]);

    // 3. Cherry-pick branch (2 commits).
    run_git(&work, &["checkout", "-b", "feat-cp", &base_sha]);
    std::fs::write(work.join("cp1.txt"), "cp1\n").unwrap();
    run_git(&work, &["add", "cp1.txt"]);
    run_git(&work, &["commit", "-m", "cp 1"]);
    let cp_c1 = run_git(&work, &["rev-parse", "HEAD"]);
    std::fs::write(work.join("cp2.txt"), "cp2\n").unwrap();
    run_git(&work, &["add", "cp2.txt"]);
    run_git(&work, &["commit", "-m", "cp 2"]);
    let rev_cp = run_git(&work, &["rev-parse", "HEAD"]);

    // 4. Rebase-then-ff branch (2 commits).
    run_git(&work, &["checkout", "-b", "feat-rebase", &base_sha]);
    std::fs::write(work.join("rb1.txt"), "rb1\n").unwrap();
    run_git(&work, &["add", "rb1.txt"]);
    run_git(&work, &["commit", "-m", "rb 1"]);
    std::fs::write(work.join("rb2.txt"), "rb2\n").unwrap();
    run_git(&work, &["add", "rb2.txt"]);
    run_git(&work, &["commit", "-m", "rb 2"]);
    let rev_rebase_orig = run_git(&work, &["rev-parse", "HEAD"]);

    // 5. Squash branch (2 commits combined into 1 on main).
    run_git(&work, &["checkout", "-b", "feat-squash", &base_sha]);
    std::fs::write(work.join("sq1.txt"), "sq1\n").unwrap();
    run_git(&work, &["add", "sq1.txt"]);
    run_git(&work, &["commit", "-m", "sq 1"]);
    std::fs::write(work.join("sq2.txt"), "sq2\n").unwrap();
    run_git(&work, &["add", "sq2.txt"]);
    run_git(&work, &["commit", "-m", "sq 2"]);
    let rev_squash = run_git(&work, &["rev-parse", "HEAD"]);

    // Create 5 green tasks pointing at the original branch tips.
    let t_ff = make_green_rmuxai_task(&env, "ff task", &work, &rev_ff, "hub");
    let t_noff = make_green_rmuxai_task(&env, "noff task", &work, &rev_noff, "hub");
    let t_cp = make_green_rmuxai_task(&env, "cp task", &work, &rev_cp, "hub");
    let t_rebase = make_green_rmuxai_task(&env, "rebase task", &work, &rev_rebase_orig, "hub");
    let t_squash = make_green_rmuxai_task(&env, "squash task", &work, &rev_squash, "hub");

    // Land all 5 onto main using each strategy and push to origin/main.
    run_git(&work, &["checkout", "main"]);
    run_git(&work, &["merge", "--ff-only", "feat-ff"]);
    run_git(
        &work,
        &["merge", "--no-ff", "-m", "merge noff", "feat-noff"],
    );

    run_git(&work, &["cherry-pick", &cp_c1, &rev_cp]);
    let landed_cp_sha = run_git(&work, &["rev-parse", "HEAD"]);

    // Rebase a copy of feat-rebase onto current main, then fast-forward main.
    run_git(
        &work,
        &["checkout", "-b", "feat-rebase-2", &rev_rebase_orig],
    );
    run_git(&work, &["rebase", "main"]);
    let landed_rebase_sha = run_git(&work, &["rev-parse", "HEAD"]);
    run_git(&work, &["checkout", "main"]);
    run_git(&work, &["merge", "--ff-only", "feat-rebase-2"]);

    // Squash feat-squash into one commit on main.
    run_git(&work, &["merge", "--squash", "feat-squash"]);
    run_git(&work, &["commit", "-m", "squash feat-squash"]);
    let landed_squash_sha = run_git(&work, &["rev-parse", "HEAD"]);

    run_git(&work, &["push", "origin", "main"]);
    let main_tip = run_git(&work, &["rev-parse", "origin/main"]);

    // Run `agent task land-check --source rmuxai --dir <work> --json`.
    let out = run_cli(
        &env,
        &[
            "task",
            "land-check",
            "--source",
            "rmuxai",
            "--dir",
            work_str,
            "--json",
        ],
        Some(false),
        None,
    )
    .unwrap();
    let val: serde_json::Value = serde_json::from_str(&out).unwrap();
    assert_eq!(val["left"].as_array().unwrap().len(), 0, "left = {out}");
    let landed = val["landed"].as_array().unwrap();
    assert_eq!(landed.len(), 5, "landed = {out}");

    let find = |id: &str| -> &serde_json::Value {
        landed
            .iter()
            .find(|e| e["id"].as_str() == Some(id))
            .unwrap_or_else(|| panic!("missing {id} in {out}"))
    };
    assert_eq!(find(&t_ff)["match_kind"], "contained");
    assert!(find(&t_ff).get("landed_revision").is_none());

    assert_eq!(find(&t_noff)["match_kind"], "contained");
    assert!(find(&t_noff).get("landed_revision").is_none());

    assert_eq!(find(&t_cp)["match_kind"], "patch_id");
    assert_eq!(find(&t_cp)["landed_revision"], landed_cp_sha);

    assert_eq!(find(&t_rebase)["match_kind"], "patch_id");
    assert_eq!(find(&t_rebase)["landed_revision"], landed_rebase_sha);

    assert_eq!(find(&t_squash)["match_kind"], "squash_patch_id");
    assert_eq!(find(&t_squash)["landed_revision"], landed_squash_sha);

    // `task show` prints `landed_revision` for rewritten landings and omits it on contained.
    let show_sq = run_cli(&env, &["task", "show", &t_squash], Some(false), None).unwrap();
    assert!(
        show_sq.contains(&format!("landed_revision: {landed_squash_sha}")),
        "show squash:\n{show_sq}"
    );
    let show_ff = run_cli(&env, &["task", "show", &t_ff], Some(false), None).unwrap();
    assert!(
        !show_ff.contains("landed_revision:"),
        "contained task should not print landed_revision:\n{show_ff}"
    );

    // Register checkout on store host and run `install-check` with a build at
    // `origin/main` tip (which does NOT contain the pre-rewrite `green_revision`
    // of t_cp, t_rebase, or t_squash, ONLY their `landed_revision`!).
    run_cli(
        &env,
        &["task", "config", "sources", "set", "rmuxai", work_str],
        Some(true),
        None,
    )
    .unwrap();
    let svc = env.ctx.service().unwrap();
    let build_tip = main_tip.clone();
    let local_build: super::bus_installs::LocalBuildFn =
        Arc::new(move || super::bus_installs::HostBuild {
            build: build_tip[..7].to_string(),
            build_revision: build_tip.clone(),
            local_changes: false,
        });
    let summary = super::bus_installs::run_install_check_once(
        svc,
        "hub",
        "lead",
        None,
        None,
        None,
        &local_build,
    )
    .unwrap();
    assert_eq!(summary.installed.len(), 5, "summary = {summary:?}");
    assert!(summary.skipped.is_empty(), "summary = {summary:?}");
    for id in [&t_ff, &t_noff, &t_cp, &t_rebase, &t_squash] {
        let det: TaskDetail = serde_json::from_str(
            &run_cli(&env, &["task", "show", id, "--json"], Some(false), None).unwrap(),
        )
        .unwrap();
        assert_eq!(
            det.item.state,
            TaskState::Installed,
            "task {id} not installed"
        );
    }
}

#[test]
fn task_land_check_partial_merges_cap_and_missing_local_rev() {
    let env = store_env("hub");
    let mut vars = agent_termd::testing::EnvGuard::lock();
    vars.remove("AGENT_NAME");
    vars.remove("AI_AGENT");
    vars.remove("CLAUDECODE");

    let (_tmp, bare, work) = init_scratch_repo();
    let work_str = work.to_str().unwrap();

    std::fs::write(work.join("base.txt"), "base\n").unwrap();
    run_git(&work, &["add", "base.txt"]);
    run_git(&work, &["commit", "-m", "base"]);
    run_git(&work, &["push", "origin", "main"]);
    let base_sha = run_git(&work, &["rev-parse", "HEAD"]);

    // 1. Partial landing: 3 commits on branch, only 2 cherry-picked onto main.
    run_git(&work, &["checkout", "-b", "feat-partial", &base_sha]);
    std::fs::write(work.join("p1.txt"), "p1\n").unwrap();
    run_git(&work, &["add", "p1.txt"]);
    run_git(&work, &["commit", "-m", "partial commit 1"]);
    let p1 = run_git(&work, &["rev-parse", "HEAD"]);
    std::fs::write(work.join("p2.txt"), "p2\n").unwrap();
    run_git(&work, &["add", "p2.txt"]);
    run_git(&work, &["commit", "-m", "partial commit 2"]);
    let p2 = run_git(&work, &["rev-parse", "HEAD"]);
    std::fs::write(work.join("p3.txt"), "p3\n").unwrap();
    run_git(&work, &["add", "p3.txt"]);
    run_git(&work, &["commit", "-m", "missing third piece"]);
    let p3 = run_git(&work, &["rev-parse", "HEAD"]);

    // 2. Merge commit inside T..G: feat-side merged into feat-with-merge.
    run_git(&work, &["checkout", "-b", "feat-side", &base_sha]);
    std::fs::write(work.join("side.txt"), "side\n").unwrap();
    run_git(&work, &["add", "side.txt"]);
    run_git(&work, &["commit", "-m", "side work"]);
    let side_rev = run_git(&work, &["rev-parse", "HEAD"]);

    run_git(&work, &["checkout", "-b", "feat-with-merge", &base_sha]);
    std::fs::write(work.join("wm.txt"), "wm\n").unwrap();
    run_git(&work, &["add", "wm.txt"]);
    run_git(&work, &["commit", "-m", "wm work"]);
    let wm_rev = run_git(&work, &["rev-parse", "HEAD"]);
    run_git(
        &work,
        &["merge", "--no-ff", "-m", "merge side into wm", "feat-side"],
    );
    let rev_with_merge = run_git(&work, &["rev-parse", "HEAD"]);

    // 3. Unpushed branch for testing "missing locally" in a separate clean clone.
    run_git(&work, &["checkout", "-b", "feat-local-only", &base_sha]);
    std::fs::write(work.join("local.txt"), "local\n").unwrap();
    run_git(&work, &["add", "local.txt"]);
    run_git(&work, &["commit", "-m", "local only"]);
    let rev_local_only = run_git(&work, &["rev-parse", "HEAD"]);

    // 4. Branch forked from base_sha that will fall >500 commits behind main.
    run_git(&work, &["checkout", "-b", "feat-stale", &base_sha]);
    std::fs::write(work.join("stale.txt"), "stale\n").unwrap();
    run_git(&work, &["add", "stale.txt"]);
    run_git(&work, &["commit", "-m", "stale work"]);
    let rev_stale = run_git(&work, &["rev-parse", "HEAD"]);

    let t_partial = make_green_rmuxai_task(&env, "partial task", &work, &p3, "hub");
    let t_merge =
        make_green_rmuxai_task(&env, "merge-in-branch task", &work, &rev_with_merge, "hub");
    let t_missing =
        make_green_rmuxai_task(&env, "missing-local task", &work, &rev_local_only, "hub");

    // Advance main with an unrelated commit first so cherry-picks rewrite SHAs
    // (instead of fast-forwarding p1/p2 onto main as direct ancestors), then
    // cherry-pick p1 & p2 (NOT p3) and cherry-pick side_rev & wm_rev (NOT
    // squashed, so feat-with-merge skips step 2 due to its merge commit and
    // fails step 3 because cumulative diff doesn't match any single commit).
    run_git(&work, &["checkout", "main"]);
    std::fs::write(work.join("main-advance.txt"), "advance\n").unwrap();
    run_git(&work, &["add", "main-advance.txt"]);
    run_git(&work, &["commit", "-m", "advance main"]);
    run_git(&work, &["cherry-pick", &p1, &p2]);
    run_git(&work, &["cherry-pick", &side_rev, &wm_rev]);
    run_git(&work, &["push", "origin", "main"]);

    // Check partial + merge-in-branch from `work`.
    let out = run_cli(
        &env,
        &[
            "task",
            "land-check",
            "--source",
            "rmuxai",
            "--dir",
            work_str,
        ],
        Some(false),
        None,
    )
    .unwrap();
    assert!(out.contains("0 landed, 3 left"), "out:\n{out}");
    assert!(
        out.contains(&format!("left   {t_partial}"))
            && out.contains("partially landed on origin/main (2/3 commits matched by patch-id")
            && out.contains(&p3[..12])
            && out.contains("missing third piece"),
        "expected partial-landing diagnostic:\n{out}"
    );
    assert!(
        out.contains(&format!("left   {t_merge}"))
            && out.contains("contains merge commit(s) ahead of origin/main"),
        "expected merge-in-branch diagnostic (step 2 skipped):\n{out}"
    );

    // Check missing local revision from a fresh clone of `bare` (which only has origin/main).
    let clone_tmp = temp_dir("clean-clone-");
    let clean_clone = clone_tmp.path().join("clean");
    run_git(
        clone_tmp.path(),
        &[
            "clone",
            bare.to_str().unwrap(),
            clean_clone.to_str().unwrap(),
        ],
    );
    let clean_out = run_cli(
        &env,
        &[
            "task",
            "land-check",
            "--source",
            "rmuxai",
            "--dir",
            clean_clone.to_str().unwrap(),
        ],
        Some(false),
        None,
    )
    .unwrap();
    assert!(
        clean_out.contains(&format!("left   {t_missing}"))
            && clean_out.contains("not found in checkout"),
        "expected missing-locally diagnostic:\n{clean_out}"
    );

    // Now test scan cap exceeded (>500 commits on main since base_sha):
    // generate 505 fast commits on main via `git fast-import` (zero sleeps, ~30ms).
    let t_stale = make_green_rmuxai_task(&env, "stale task", &work, &rev_stale, "hub");
    let cur_main = run_git(&work, &["rev-parse", "refs/heads/main"]);
    let mut stream = String::new();
    for i in 1..=505usize {
        let ts = 1_700_000_000 + i;
        stream.push_str(&format!(
            "commit refs/heads/main\n\
             committer Test User <noreply@example.com> {ts} +0000\n\
             data <<EOF\n\
             bulk {i}\n\
             EOF\n"
        ));
        if i == 1 {
            stream.push_str(&format!("from {cur_main}\n"));
        }
        stream.push_str(&format!(
            "M 100644 inline bulk.txt\n\
             data <<EOF\n\
             line {i}\n\
             EOF\n\n"
        ));
    }
    let mut fi = std::process::Command::new("git")
        .args(["-C", work_str, "fast-import", "--quiet"])
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .unwrap();
    {
        use std::io::Write as _;
        fi.stdin
            .take()
            .unwrap()
            .write_all(stream.as_bytes())
            .unwrap();
    }
    let fi_out = fi.wait_with_output().unwrap();
    assert!(
        fi_out.status.success(),
        "fast-import failed: {}",
        String::from_utf8_lossy(&fi_out.stderr)
    );
    run_git(&work, &["reset", "--hard", "refs/heads/main"]);
    run_git(&work, &["push", "origin", "main"]);

    let cap_out = run_cli(
        &env,
        &[
            "task",
            "land-check",
            "--source",
            "rmuxai",
            "--dir",
            work_str,
        ],
        Some(false),
        None,
    )
    .unwrap();
    assert!(
        cap_out.contains(&format!("left   {t_stale}"))
            && cap_out.contains(">500 commits behind origin/main"),
        "expected scan-cap diagnostic:\n{cap_out}"
    );
}

#[test]
fn task_update_landed_via_accepted_and_refused() {
    let env = store_env("hub");
    let mut vars = agent_termd::testing::EnvGuard::lock();
    vars.remove("AGENT_NAME");
    vars.remove("AI_AGENT");
    vars.remove("CLAUDECODE");

    let (_tmp, _bare, work) = init_scratch_repo();
    let work_str = work.to_str().unwrap();

    std::fs::write(work.join("shared.txt"), "line1\n").unwrap();
    run_git(&work, &["add", "shared.txt"]);
    run_git(&work, &["commit", "-m", "base"]);
    run_git(&work, &["push", "origin", "main"]);
    let base_sha = run_git(&work, &["rev-parse", "HEAD"]);

    // Feature branch edits shared.txt.
    run_git(&work, &["checkout", "-b", "feat-conflict", &base_sha]);
    std::fs::write(work.join("shared.txt"), "line1\nfrom-feat\n").unwrap();
    run_git(&work, &["add", "shared.txt"]);
    run_git(&work, &["commit", "-m", "feat edit"]);
    let rev_feat = run_git(&work, &["rev-parse", "HEAD"]);

    // Unpublished commit on another branch (not on origin/main).
    run_git(&work, &["checkout", "-b", "unpub", &base_sha]);
    std::fs::write(work.join("unpub.txt"), "unpub\n").unwrap();
    run_git(&work, &["add", "unpub.txt"]);
    run_git(&work, &["commit", "-m", "unpublished"]);
    let rev_unpub = run_git(&work, &["rev-parse", "HEAD"]);

    // Main edits shared.txt differently (conflict-resolved landing -> different patch-id).
    run_git(&work, &["checkout", "main"]);
    std::fs::write(
        work.join("shared.txt"),
        "line1\nfrom-main\nfrom-feat-resolved\n",
    )
    .unwrap();
    run_git(&work, &["add", "shared.txt"]);
    run_git(&work, &["commit", "-m", "conflict-resolved landing"]);
    let rev_landed_main = run_git(&work, &["rev-parse", "HEAD"]);
    run_git(&work, &["push", "origin", "main"]);

    // Create a review task (NOT green) and a green task.
    let review_out = run_cli(
        &env,
        &[
            "task",
            "create",
            "Still in review",
            "--source",
            "rmuxai",
            "--targets",
            "laptop",
            "--json",
        ],
        Some(true),
        None,
    )
    .unwrap();
    let review_item: TaskItem = serde_json::from_str(&review_out).unwrap();
    run_cli(
        &env,
        &["task", "claim", &review_item.id, "--as", "lead@hub"],
        Some(true),
        None,
    )
    .unwrap();
    run_cli(
        &env,
        &[
            "task",
            "update",
            &review_item.id,
            "--source",
            "rmuxai",
            "--revision",
            &rev_feat,
            "--cwd",
            work_str,
            "--state",
            "review",
        ],
        Some(true),
        None,
    )
    .unwrap();

    let t_green =
        make_green_rmuxai_task(&env, "Conflict-resolved task", &work, &rev_feat, "laptop");

    // Automatic land-check does NOT match because conflict resolution changed the diff.
    let lc = run_cli(
        &env,
        &[
            "task",
            "land-check",
            "--source",
            "rmuxai",
            "--dir",
            work_str,
        ],
        Some(false),
        None,
    )
    .unwrap();
    assert!(lc.contains("0 landed, 1 left"), "lc:\n{lc}");

    // Refusal 1: --landed-via without --state landed.
    let err = run_cli(
        &env,
        &[
            "task",
            "update",
            &t_green,
            "--landed-via",
            &rev_landed_main,
            "--note",
            "why",
            "--cwd",
            work_str,
        ],
        Some(false),
        None,
    )
    .unwrap_err();
    assert!(
        format!("{err:#}").contains("--landed-via requires --state landed"),
        "{err:#}"
    );

    // Refusal 2: --landed-via without --note.
    let err = run_cli(
        &env,
        &[
            "task",
            "update",
            &t_green,
            "--state",
            "landed",
            "--landed-via",
            &rev_landed_main,
            "--cwd",
            work_str,
        ],
        Some(false),
        None,
    )
    .unwrap_err();
    assert!(
        format!("{err:#}").contains("--landed-via requires a non-empty --note"),
        "{err:#}"
    );

    // Refusal 3: --job without --landed-via.
    let err = run_cli(
        &env,
        &["task", "update", &t_green, "--job", "12"],
        Some(false),
        None,
    )
    .unwrap_err();
    assert!(
        format!("{err:#}").contains("no longer supported"),
        "{err:#}"
    );

    // Refusal 4: --landed-via with non-positive --job.
    let err = run_cli(
        &env,
        &[
            "task",
            "update",
            &t_green,
            "--state",
            "landed",
            "--landed-via",
            &rev_landed_main,
            "--note",
            "why",
            "--job",
            "-3",
            "--cwd",
            work_str,
        ],
        Some(false),
        None,
    )
    .unwrap_err();
    assert!(format!("{err:#}").contains("positive integer"), "{err:#}");

    // Refusal 5: --landed-via on a non-green (review) task.
    let err = run_cli(
        &env,
        &[
            "task",
            "update",
            &review_item.id,
            "--state",
            "landed",
            "--landed-via",
            &rev_landed_main,
            "--note",
            "conflict resolved",
            "--cwd",
            work_str,
        ],
        Some(false),
        None,
    )
    .unwrap_err();
    assert!(
        format!("{err:#}").contains("requires a green -> landed transition"),
        "{err:#}"
    );

    // Refusal 6: --landed-via pointing to an unpublished commit not in origin/main.
    let err = run_cli(
        &env,
        &[
            "task",
            "update",
            &t_green,
            "--state",
            "landed",
            "--landed-via",
            &rev_unpub,
            "--note",
            "unpublished attempt",
            "--cwd",
            work_str,
        ],
        Some(false),
        None,
    )
    .unwrap_err();
    assert!(
        format!("{err:#}").contains("is not contained in published default line origin/main"),
        "{err:#}"
    );

    // Acceptance: green + --state landed + --landed-via <published> + --note + --job 42.
    let ok_json = run_cli(
        &env,
        &[
            "task",
            "update",
            &t_green,
            "--state",
            "landed",
            "--landed-via",
            &rev_landed_main,
            "--note",
            "conflict-resolved cherry-pick",
            "--job",
            "42",
            "--cwd",
            work_str,
            "--json",
        ],
        Some(false),
        None,
    )
    .unwrap();
    let landed_item: TaskItem = serde_json::from_str(&ok_json).unwrap();
    assert_eq!(landed_item.state, TaskState::Landed);
    assert_eq!(landed_item.green_revision, rev_feat);
    assert_eq!(landed_item.landed_revision, rev_landed_main);

    let det: TaskDetail = serde_json::from_str(
        &run_cli(
            &env,
            &["task", "show", &t_green, "--json"],
            Some(false),
            None,
        )
        .unwrap(),
    )
    .unwrap();
    let trans = det
        .notes
        .iter()
        .rev()
        .find(|n| n.kind == TaskNoteKind::Transition)
        .unwrap();
    assert!(trans.body.contains("check job 42"), "body = {}", trans.body);
    assert_eq!(trans.meta.get("match_kind").unwrap(), "explicit");
    assert_eq!(trans.meta.get("landed_revision").unwrap(), &rev_landed_main);
    assert_eq!(trans.meta.get("check_job_id").unwrap(), 42);

    // `record-install` against a build containing `rev_landed_main` (NOT `rev_feat`)
    // succeeds via `landed_revision` and moves `landed -> installed`.
    let rec_out = run_cli(
        &env,
        &[
            "task",
            "record-install",
            &t_green,
            "--host",
            "laptop",
            "--revision",
            &rev_landed_main,
            "--dir",
            work_str,
            "--json",
        ],
        Some(false),
        None,
    )
    .unwrap();
    let installed_item: TaskItem = serde_json::from_str(&rec_out).unwrap();
    assert_eq!(installed_item.state, TaskState::Installed);

    // Refusal 7 (Blocker #1): `--state landed --landed-via` on an already-landed
    // task is refused loudly (never silently dropped as a no-op).
    let t_already = make_green_rmuxai_task(&env, "Already landed task", &work, &base_sha, "laptop");
    run_cli(
        &env,
        &[
            "task", "update", &t_already, "--state", "landed", "--cwd", work_str,
        ],
        Some(false),
        None,
    )
    .unwrap();
    let already_err = run_cli(
        &env,
        &[
            "task",
            "update",
            &t_already,
            "--state",
            "landed",
            "--landed-via",
            &rev_landed_main,
            "--note",
            "correction",
            "--job",
            "99",
            "--cwd",
            work_str,
        ],
        Some(false),
        None,
    )
    .unwrap_err();
    assert!(
        format!("{already_err:#}").contains("requires a green -> landed transition"),
        "expected already-landed refusal: {already_err:#}"
    );
}

#[test]
fn task_land_check_multiset_multiplicity_duplicate_tasks_and_landed_via_refresh() {
    let env = store_env("hub");
    let mut vars = agent_termd::testing::EnvGuard::lock();
    vars.remove("AGENT_NAME");
    vars.remove("AI_AGENT");
    vars.remove("CLAUDECODE");

    let (_tmp, bare, work) = init_scratch_repo();
    let work_str = work.to_str().unwrap();

    std::fs::write(work.join("ws.txt"), "hello\n").unwrap();
    run_git(&work, &["add", "ws.txt"]);
    run_git(&work, &["commit", "-m", "base"]);
    run_git(&work, &["push", "origin", "main"]);
    let base_sha = run_git(&work, &["rev-parse", "HEAD"]);

    // 1. Multiset multiplicity: task branch has 2 commits with identical
    //    `git patch-id --stable` (`ws1` and `ws2`) plus a third commit `ws3` on
    //    a second file (so cumulative diff differs from any single commit);
    //    main gets only `ws1` and `ws3` (1 of the 2 `ws` patch-ids) -> must
    //    stay green as partial (2/3), never falsely landing via set membership.
    run_git(&work, &["checkout", "-b", "feat-multiset", &base_sha]);
    std::fs::write(work.join("ws.txt"), "  hello\n").unwrap();
    run_git(&work, &["add", "ws.txt"]);
    run_git(&work, &["commit", "-m", "ws edit 1"]);
    let ws1 = run_git(&work, &["rev-parse", "HEAD"]);
    std::fs::write(work.join("ws.txt"), "    hello\n").unwrap();
    run_git(&work, &["add", "ws.txt"]);
    run_git(&work, &["commit", "-m", "ws edit 2"]);
    let ws2 = run_git(&work, &["rev-parse", "HEAD"]);
    std::fs::write(work.join("ws-extra.txt"), "extra\n").unwrap();
    run_git(&work, &["add", "ws-extra.txt"]);
    run_git(&work, &["commit", "-m", "ws extra"]);
    let ws3 = run_git(&work, &["rev-parse", "HEAD"]);

    // 2. Duplicate-patch tasks: two distinct branches with distinct green_revisions
    //    carrying the exact same patch; only one is cherry-picked onto main.
    run_git(&work, &["checkout", "-b", "feat-dup-a", &base_sha]);
    std::fs::write(work.join("dup.txt"), "same patch\n").unwrap();
    run_git(&work, &["add", "dup.txt"]);
    run_git(&work, &["commit", "-m", "dup a"]);
    let dup_a = run_git(&work, &["rev-parse", "HEAD"]);

    run_git(&work, &["checkout", "-b", "feat-dup-b", &base_sha]);
    std::fs::write(work.join("dup.txt"), "same patch\n").unwrap();
    run_git(&work, &["add", "dup.txt"]);
    run_git(&work, &["commit", "-m", "dup b"]);
    let dup_b = run_git(&work, &["rev-parse", "HEAD"]);
    assert_ne!(dup_a, dup_b);

    let t_multiset = make_green_rmuxai_task(&env, "Multiset task", &work, &ws3, "hub");
    let t_dup_a = make_green_rmuxai_task(&env, "Dup task A", &work, &dup_a, "hub");
    let t_dup_b = make_green_rmuxai_task(&env, "Dup task B", &work, &dup_b, "hub");

    // Advance main first so cherry-picks rewrite SHAs, then cherry-pick ONLY ws1
    // (1 of 2 identical-patch commits) and ONLY dup_a (1 published commit for 2 tasks).
    run_git(&work, &["checkout", "main"]);
    std::fs::write(work.join("other.txt"), "advance\n").unwrap();
    run_git(&work, &["add", "other.txt"]);
    run_git(&work, &["commit", "-m", "advance main"]);
    run_git(&work, &["cherry-pick", &ws1, &ws3]);
    run_git(&work, &["cherry-pick", &dup_a]);
    let dup_landed = run_git(&work, &["rev-parse", "HEAD"]);
    run_git(&work, &["push", "origin", "main"]);

    let lc = run_cli(
        &env,
        &[
            "task",
            "land-check",
            "--source",
            "rmuxai",
            "--dir",
            work_str,
        ],
        Some(false),
        None,
    )
    .unwrap();
    assert!(lc.contains("0 landed, 3 left"), "lc:\n{lc}");
    assert!(
        lc.contains(&format!("left   {t_multiset}"))
            && lc.contains("partially landed on origin/main (2/3 commits matched by patch-id")
            && (lc.contains(&ws1[..12]) || lc.contains(&ws2[..12])),
        "expected multiset 2/3 partial diagnostic:\n{lc}"
    );
    assert!(
        lc.contains(&format!("left   {t_dup_a}"))
            && lc.contains(&format!("left   {t_dup_b}"))
            && lc.contains("ambiguous patch-id match")
            && lc.contains(&dup_landed[..12]),
        "expected ambiguous duplicate-patch diagnostic:\n{lc}"
    );

    // 3. `--landed-via <newly-pushed-sha> --refresh` (Medium #5): push a new
    //    commit to `bare` from a second clone so `work` doesn't have it locally
    //    yet; running `--landed-via <new-sha> --refresh` as a TTY person fetches
    //    BEFORE resolving `<new-sha>` and lands the task.
    let clone2_tmp = temp_dir("second-clone-");
    let clone2 = clone2_tmp.path().join("c2");
    run_git(
        clone2_tmp.path(),
        &["clone", bare.to_str().unwrap(), clone2.to_str().unwrap()],
    );
    std::fs::write(clone2.join("remote-new.txt"), "pushed elsewhere\n").unwrap();
    run_git(&clone2, &["add", "remote-new.txt"]);
    run_git(&clone2, &["commit", "-m", "remote commit"]);
    let rev_remote_new = run_git(&clone2, &["rev-parse", "HEAD"]);
    run_git(&clone2, &["push", "origin", "main"]);

    let ok_json = run_cli(
        &env,
        &[
            "task",
            "update",
            &t_dup_a,
            "--state",
            "landed",
            "--landed-via",
            &rev_remote_new,
            "--note",
            "fetched via refresh",
            "--refresh",
            "--cwd",
            work_str,
            "--json",
        ],
        Some(true),
        None,
    )
    .unwrap();
    let landed: TaskItem = serde_json::from_str(&ok_json).unwrap();
    assert_eq!(landed.state, TaskState::Landed);
    assert_eq!(landed.landed_revision, rev_remote_new);
}

#[test]
fn task_batch_run_check_update_batch_land_check_squash_and_record_install() {
    let env = store_env("hub");
    let mut vars = agent_termd::testing::EnvGuard::lock();
    vars.remove("AGENT_NAME");
    vars.remove("AI_AGENT");
    vars.remove("CLAUDECODE");

    let (_tmp, _bare, work) = init_scratch_repo();
    let work_str = work.to_str().unwrap();

    // Base commit on main.
    std::fs::write(work.join("base.txt"), "base\n").unwrap();
    run_git(&work, &["add", "base.txt"]);
    run_git(&work, &["commit", "-m", "base"]);
    run_git(&work, &["push", "origin", "main"]);
    let base_sha = run_git(&work, &["rev-parse", "HEAD"]);

    // Register checkout and promoted check script on the store host.
    let check_script = _tmp.path().join("pass.sh");
    std::fs::write(&check_script, "#!/usr/bin/env sh\nexit 0\n").unwrap();
    run_cli(
        &env,
        &[
            "run",
            "--promote",
            check_script.to_str().unwrap(),
            "--as",
            "rmuxai-check",
        ],
        Some(true),
        None,
    )
    .unwrap();
    run_cli(
        &env,
        &["task", "config", "checks", "set", "rmuxai", "rmuxai-check"],
        Some(true),
        None,
    )
    .unwrap();
    run_cli(
        &env,
        &["task", "config", "sources", "set", "rmuxai", work_str],
        Some(true),
        None,
    )
    .unwrap();

    // Create batch branch with two child commits (`c1`, `c2`) and a diverged
    // sibling branch (`unmerged`).
    run_git(&work, &["checkout", "-b", "batch-int", &base_sha]);
    std::fs::write(work.join("c1.txt"), "lane 1\n").unwrap();
    run_git(&work, &["add", "c1.txt"]);
    run_git(&work, &["commit", "-m", "lane 1"]);
    let rev_c1 = run_git(&work, &["rev-parse", "HEAD"]);

    std::fs::write(work.join("c2.txt"), "lane 2\n").unwrap();
    run_git(&work, &["add", "c2.txt"]);
    run_git(&work, &["commit", "-m", "lane 2"]);
    let rev_c2 = run_git(&work, &["rev-parse", "HEAD"]);

    std::fs::write(work.join("batch.txt"), "integration tip\n").unwrap();
    run_git(&work, &["add", "batch.txt"]);
    run_git(&work, &["commit", "-m", "integration tip"]);
    let rev_batch = run_git(&work, &["rev-parse", "HEAD"]);

    run_git(&work, &["checkout", "-b", "unmerged", &base_sha]);
    std::fs::write(work.join("unmerged.txt"), "not merged\n").unwrap();
    run_git(&work, &["add", "unmerged.txt"]);
    run_git(&work, &["commit", "-m", "unmerged"]);
    let rev_unmerged = run_git(&work, &["rev-parse", "HEAD"]);

    // Leave checkout on `batch-int` (clean) for `agent run --task PARENT`.
    run_git(&work, &["checkout", "batch-int"]);

    let create = |title: &str, parent: &str| -> String {
        let mut args = vec![
            "task",
            "create",
            title,
            "--source",
            "rmuxai",
            "--targets",
            "laptop",
            "--json",
        ];
        if !parent.is_empty() {
            args.push("--parent");
            args.push(parent);
        }
        let out = run_cli(&env, &args, Some(false), None).unwrap();
        serde_json::from_str::<TaskItem>(&out).unwrap().id
    };

    let parent_id = create("Tools batch", "");
    let c1_id = create("Lane 1", &parent_id);
    let c2_id = create("Lane 2 (late)", &parent_id);
    let c3_id = create("Lane 3 (unmerged)", &parent_id);

    for (tid, line_name, rev, st) in [
        (&parent_id, "batch-int", &rev_batch, "review"),
        (&c1_id, "batch-int", &rev_c1, "review"),
        (&c2_id, "batch-int", &rev_c2, ""),
        (&c3_id, "unmerged", &rev_unmerged, "review"),
    ] {
        run_cli(&env, &["task", "claim", tid], Some(false), None).unwrap();
        let mut args = vec![
            "task",
            "update",
            tid,
            "--source",
            "rmuxai",
            "--line",
            line_name,
            "--revision",
            rev,
            "--cwd",
            work_str,
        ];
        if !st.is_empty() {
            args.push("--state");
            args.push(st);
        }
        run_cli(&env, &args, Some(false), None).unwrap();
    }

    // 1. `agent run --task PARENT --dir <work> rmuxai-check`: moves PARENT +
    //    ancestor review child `c1` to green; skips `c2` (in_progress) & `c3` (unmerged).
    let (res, err) = run_cli_with_cwd(
        &env,
        &work,
        &[
            "run",
            "--task",
            &parent_id,
            "--dir",
            work_str,
            "rmuxai-check",
        ],
    );
    res.unwrap();
    assert!(
        err.contains(&format!("moved task {parent_id} review -> green")),
        "stderr = {err}"
    );
    assert!(
        err.contains(&c1_id),
        "expected batch child in stderr: {err}"
    );

    let show_state = |tid: &str| -> TaskItem {
        let raw = run_cli(&env, &["task", "show", tid, "--json"], Some(false), None).unwrap();
        serde_json::from_str::<TaskDetail>(&raw).unwrap().item
    };
    assert_eq!(show_state(&parent_id).state, TaskState::Green);
    assert_eq!(show_state(&c1_id).state, TaskState::Green);
    assert_eq!(show_state(&c1_id).green_revision, rev_c1);
    assert_eq!(show_state(&c2_id).state, TaskState::InProgress);
    assert_eq!(show_state(&c3_id).state, TaskState::Review);

    // 2. Late child `c2` enters review and goes green via `--batch PARENT`;
    //    non-ancestor `c3` is refused.
    run_cli(
        &env,
        &["task", "update", &c2_id, "--state", "review"],
        Some(false),
        None,
    )
    .unwrap();
    run_cli(
        &env,
        &[
            "task", "update", &c2_id, "--state", "green", "--batch", &parent_id, "--cwd", work_str,
        ],
        Some(false),
        None,
    )
    .unwrap();
    assert_eq!(show_state(&c2_id).state, TaskState::Green);
    assert_eq!(show_state(&c2_id).green_revision, rev_c2);

    let c3_err = run_cli(
        &env,
        &[
            "task", "update", &c3_id, "--state", "green", "--batch", &parent_id, "--cwd", work_str,
        ],
        Some(false),
        None,
    )
    .unwrap_err();
    assert!(
        format!("{c3_err:#}").contains("not an ancestor"),
        "expected non-ancestor refusal: {c3_err:#}"
    );

    // 3. Squash-merge `batch-int` onto `main` and push: `land-check` must move
    //    PARENT (via squash_patch_id) AND both batch children `c1`, `c2` (via
    //    batch -> landed_revision = rev_squash) to `landed` together!
    run_git(&work, &["checkout", "main"]);
    run_git(&work, &["merge", "--squash", "batch-int"]);
    run_git(&work, &["commit", "-m", "squash batch"]);
    run_git(&work, &["push", "origin", "main"]);
    let rev_squash = run_git(&work, &["rev-parse", "HEAD"]);

    let lc_out = run_cli(
        &env,
        &[
            "task",
            "land-check",
            "--source",
            "rmuxai",
            "--dir",
            work_str,
        ],
        Some(false),
        None,
    )
    .unwrap();
    assert!(lc_out.contains("3 landed, 0 left"), "lc_out = {lc_out}");
    assert_eq!(show_state(&parent_id).state, TaskState::Landed);
    assert_eq!(show_state(&parent_id).landed_revision, rev_squash);
    assert_eq!(show_state(&c1_id).state, TaskState::Landed);
    assert_eq!(show_state(&c1_id).landed_revision, rev_squash);
    assert_eq!(show_state(&c2_id).state, TaskState::Landed);
    assert_eq!(show_state(&c2_id).landed_revision, rev_squash);

    // 4. `record-install PARENT` auto-propagates to contained landed children
    //    `c1` and `c2`, moving all three `landed -> installed` together and
    //    saying so in output.
    let ri_out = run_cli(
        &env,
        &[
            "task",
            "record-install",
            &parent_id,
            "--host",
            "laptop",
            "--revision",
            &rev_squash,
            "--dir",
            work_str,
        ],
        Some(false),
        None,
    )
    .unwrap();
    assert!(
        ri_out.contains("Also recorded on 2 contained batch children"),
        "ri_out = {ri_out}"
    );
    assert!(ri_out.contains(&c1_id), "ri_out = {ri_out}");
    assert!(ri_out.contains(&c2_id), "ri_out = {ri_out}");
    assert_eq!(show_state(&parent_id).state, TaskState::Installed);
    assert_eq!(show_state(&c1_id).state, TaskState::Installed);
    assert_eq!(show_state(&c2_id).state, TaskState::Installed);
}

#[test]
fn task_batch_standalone_run_dir_basename_proofs_and_single_child_non_ff_squash_land_check() {
    let env = store_env("hub");
    let mut vars = agent_termd::testing::EnvGuard::lock();
    vars.remove("AGENT_NAME");
    vars.remove("AI_AGENT");
    vars.remove("CLAUDECODE");

    let (tmp, bare, work) = init_scratch_repo();
    let work_str = work.to_str().unwrap();

    // Base commit on main in `work` (registered store checkout).
    std::fs::write(work.join("base.txt"), "base\n").unwrap();
    run_git(&work, &["add", "base.txt"]);
    run_git(&work, &["commit", "-m", "base"]);
    run_git(&work, &["push", "origin", "main"]);
    let base_sha = run_git(&work, &["rev-parse", "HEAD"]);

    // Clone a separate checkout whose directory basename ("tools-batch-wt")
    // does NOT match the task source name ("rmuxai"), and whose local commits
    // are NOT in `work` so `store_src` is `None` during `task check`.
    let wt = tmp.path().join("tools-batch-wt");
    run_git(
        tmp.path(),
        &["clone", bare.to_str().unwrap(), wt.to_str().unwrap()],
    );
    let wt_str = wt.to_str().unwrap();

    // Register check script and `work` as the store's `rmuxai` checkout.
    let check_script = tmp.path().join("pass.sh");
    std::fs::write(&check_script, "#!/usr/bin/env sh\nexit 0\n").unwrap();
    run_cli(
        &env,
        &[
            "run",
            "--promote",
            check_script.to_str().unwrap(),
            "--as",
            "rmuxai-check",
        ],
        Some(true),
        None,
    )
    .unwrap();
    run_cli(
        &env,
        &["task", "config", "checks", "set", "rmuxai", "rmuxai-check"],
        Some(true),
        None,
    )
    .unwrap();
    run_cli(
        &env,
        &["task", "config", "sources", "set", "rmuxai", work_str],
        Some(true),
        None,
    )
    .unwrap();

    // Single-child non-FF merge batch inside `wt`:
    //   base -> child_branch (c1)
    //   base -> batch_branch --no-ff merge of child_branch (m1, m1 != c1, identical cumulative diff)
    run_git(&wt, &["checkout", "-b", "child-lane", &base_sha]);
    std::fs::write(wt.join("feature.txt"), "single child change\n").unwrap();
    run_git(&wt, &["add", "feature.txt"]);
    run_git(&wt, &["commit", "-m", "child feature"]);
    let rev_child = run_git(&wt, &["rev-parse", "HEAD"]);

    run_git(&wt, &["checkout", "-b", "batch-non-ff", &base_sha]);
    run_git(
        &wt,
        &["merge", "--no-ff", "child-lane", "-m", "merge child"],
    );
    let rev_parent = run_git(&wt, &["rev-parse", "HEAD"]);
    assert_ne!(rev_child, rev_parent);

    let create = |title: &str, parent: &str| -> String {
        let mut args = vec!["task", "create", title, "--source", "rmuxai", "--json"];
        if !parent.is_empty() {
            args.push("--parent");
            args.push(parent);
        }
        let out = run_cli(&env, &args, Some(false), None).unwrap();
        serde_json::from_str::<TaskItem>(&out).unwrap().id
    };
    let parent_id = create("Single-child batch", "");
    let child_id = create("Single child", &parent_id);

    // Put child into review with its head ref, and claim parent WITHOUT
    // attaching parent's head ref yet.
    run_cli(&env, &["task", "claim", &parent_id], Some(false), None).unwrap();
    run_cli(&env, &["task", "claim", &child_id], Some(false), None).unwrap();
    run_cli(
        &env,
        &[
            "task",
            "update",
            &child_id,
            "--source",
            "rmuxai",
            "--line",
            "child-lane",
            "--revision",
            &rev_child,
            "--cwd",
            wt_str,
            "--state",
            "review",
        ],
        Some(false),
        None,
    )
    .unwrap();

    // M3: Run `agent run --task <parent> --dir <wt> rmuxai-check` before parent
    // has a head ref, so `run.rs` records `j.source = "tools-batch-wt"` (the
    // worktree directory basename) rather than `"rmuxai"`. Then attach parent's
    // head ref, move parent to `review`, and run `agent task check <parent> --job 1`.
    // Because `wt` commits are not in `work`, child greening relies on
    // `collect_batch_child_proofs` not over-filtering by `j.source`.
    let (res, _err) = run_cli_with_cwd(
        &env,
        &wt,
        &["run", "--task", &parent_id, "--dir", wt_str, "rmuxai-check"],
    );
    res.unwrap();
    let job = env.ctx.store().unwrap().get_job(1).unwrap().unwrap();
    assert_eq!(job.source, "tools-batch-wt");

    run_cli(
        &env,
        &[
            "task",
            "update",
            &parent_id,
            "--source",
            "rmuxai",
            "--line",
            "batch-non-ff",
            "--revision",
            &rev_parent,
            "--cwd",
            wt_str,
            "--state",
            "review",
        ],
        Some(false),
        None,
    )
    .unwrap();

    let check_out = run_cli(
        &env,
        &["task", "check", &parent_id, "--job", "1"],
        Some(false),
        None,
    )
    .unwrap();
    assert!(
        check_out.contains(&child_id),
        "expected batch child greened when job.source is worktree basename: {check_out}"
    );

    let show_state = |tid: &str| -> TaskItem {
        let raw = run_cli(&env, &["task", "show", tid, "--json"], Some(false), None).unwrap();
        serde_json::from_str::<TaskDetail>(&raw).unwrap().item
    };
    assert_eq!(show_state(&parent_id).state, TaskState::Green);
    assert_eq!(show_state(&child_id).state, TaskState::Green);
    assert_eq!(show_state(&child_id).green_revision, rev_child);

    // L6: Squash-merge `batch-non-ff` onto `main` and push. Both `parent`
    // (`m1`) and `child` (`c1`) have identical cumulative diff `main..HEAD`,
    // yet `land-check` must NOT reject them as ambiguous: it lands `parent`
    // via `squash_patch_id` and `child` via `batch` together.
    run_git(&wt, &["checkout", "main"]);
    run_git(&wt, &["merge", "--squash", "batch-non-ff"]);
    run_git(&wt, &["commit", "-m", "squash single-child batch"]);
    run_git(&wt, &["push", "origin", "main"]);
    let rev_squash = run_git(&wt, &["rev-parse", "HEAD"]);

    let lc_out = run_cli(
        &env,
        &["task", "land-check", "--source", "rmuxai", "--dir", wt_str],
        Some(false),
        None,
    )
    .unwrap();
    assert!(
        lc_out.contains("2 landed, 0 left"),
        "expected single-child non-FF squash batch to land cleanly without ambiguity, got:\n{lc_out}"
    );
    assert_eq!(show_state(&parent_id).state, TaskState::Landed);
    assert_eq!(show_state(&parent_id).landed_revision, rev_squash);
    assert_eq!(show_state(&child_id).state, TaskState::Landed);
    assert_eq!(show_state(&child_id).landed_revision, rev_squash);
}
