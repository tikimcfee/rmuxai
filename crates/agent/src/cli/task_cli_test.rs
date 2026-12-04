//! Unit and integration tests for `agent task` and `agent decide` CLI verbs,
//! git-checked refs, message-log relay verification, local vs bus routing,
//! output sanitization, and pre-allowed command lists (`docs/TASKS.md` 1c).

use std::io::Cursor;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Arc;
use std::time::{Duration, Instant};

use agent_allowcmd::Checker;
use agent_bus::{DaemonConfig, OP_TASKS, start_daemon, subject_serves};
use agent_service::new_rpc_handler;
use agent_store::{Agent, MESSAGE_STATUS_DELIVERED, Message, Time};

use super::bus_identity::{BusSettings, save_bus_settings};
use super::friction_links::friction_links_test::NoTerm;
use super::root::{Ctx, SharedBuf, execute_ctx};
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

fn insert_msg(
    env: &TestEnv,
    sender_id: &str,
    receiver_id: &str,
    content: &str,
    origin: &str,
) -> i64 {
    let mut msg = Message {
        sender_id: sender_id.into(),
        receiver_id: receiver_id.into(),
        content: content.into(),
        status: MESSAGE_STATUS_DELIVERED,
        created_at: Time::now(),
        origin: origin.into(),
        ..Default::default()
    };
    env.store()
        .create_message_recording(&mut msg, false, 0, None)
        .unwrap();
    msg.id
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

    // 7. Valid real person message closes `relay` decision, records answered_by=lead@hub,
    // relayed_from_host=phone (from row), relayed_msg_ref=hub:<N>, and auto-unblocks task!
    let ans_json: serde_json::Value = serde_json::from_str(
        &run_cli(
            &env,
            &[
                "decide",
                "answer",
                &d_relay,
                "Do A first.",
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
    assert_eq!(ans_json["answered_by"], "lead@hub");
    assert_eq!(ans_json["relayed_from_host"], "phone");
    assert_eq!(ans_json["relayed_msg_ref"], format!("hub:{msg_real_phone}"));
    assert_eq!(ans_json["unblocked"], serde_json::json!([task_id]));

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
    assert!(note_out.contains("Added note #1"), "{note_out}");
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
                "Ship it.",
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
    assert_eq!(ans["answered_by"], "lead@hub");
    assert_eq!(ans["relayed_from_host"], "hub");
    assert_eq!(ans["relayed_msg_ref"], format!("hub:{local_msg_id}"));
}
