//! Integration tests for Practice Store wiring inside `agent-service`:
//! - `PreToolUse` `stop-by-pid` guardrail for interactive Claude, spawned Claude,
//!   and spawned `agy` sessions.
//! - Multi-harness launch: `aider` (`--read`), `GenericBackend` (`instructions_flag`),
//!   and `instructions.md` deduplication vs inline fallback + `--role` injection.
//! - Single-authority `practice_ver` / `cli_version` recording & staleness detection.

use std::collections::HashMap;
use std::fs;
use std::path::Path;
use std::sync::{Arc, Mutex};

use agent_allowcmd::Checker;
use agent_backend::{GenericConfig, Registry, new_generic_backend};
use agent_base::config::Config;
use agent_practice::materialize::{ApplyOptions, execute_apply};
use agent_practice::snapshot::{load_active, publish};
use agent_service::{
    AGENT_SAFE_COMMANDS, AgentService, Context, HookSession, STATE_KEY_PRACTICE_VER,
    STATE_KEY_ROLE, SpawnOptions,
};
use agent_store::{Agent, Store, Time};
use agent_termd::{Ops, Session};
use tempfile::TempDir;

#[derive(Default)]
struct FakeOps {
    created_env: Mutex<HashMap<String, HashMap<String, String>>>,
    sent_lines: Mutex<Vec<(String, String)>>,
    sessions: Mutex<HashMap<String, bool>>,
}

impl Ops for FakeOps {
    fn namespace(&self) -> &str {
        "agents"
    }
    fn create_session(&self, name: &str, env: &HashMap<String, String>) -> anyhow::Result<()> {
        self.create_session_in(name, "", env)
    }
    fn create_session_in(
        &self,
        name: &str,
        _dir: &str,
        env: &HashMap<String, String>,
    ) -> anyhow::Result<()> {
        self.sessions.lock().unwrap().insert(name.to_string(), true);
        self.created_env
            .lock()
            .unwrap()
            .insert(name.to_string(), env.clone());
        Ok(())
    }
    fn kill_session(&self, name: &str) -> anyhow::Result<()> {
        self.sessions.lock().unwrap().remove(name);
        Ok(())
    }
    fn respawn_pane(&self, _session: &str) -> anyhow::Result<()> {
        Ok(())
    }
    fn session_exists(&self, name: &str) -> anyhow::Result<bool> {
        Ok(self.sessions.lock().unwrap().contains_key(name))
    }
    fn list_sessions(&self) -> anyhow::Result<Vec<Session>> {
        Ok(self
            .sessions
            .lock()
            .unwrap()
            .keys()
            .map(|name| Session {
                name: name.clone(),
                ..Default::default()
            })
            .collect())
    }
    fn send_keys(&self, name: &str, keys: &str) -> anyhow::Result<()> {
        self.sent_lines
            .lock()
            .unwrap()
            .push((name.to_string(), keys.to_string()));
        Ok(())
    }
    fn send_special_key(&self, _name: &str, _key: &str) -> anyhow::Result<()> {
        Ok(())
    }
    fn paste_text(&self, name: &str, text: &str) -> anyhow::Result<()> {
        self.sent_lines
            .lock()
            .unwrap()
            .push((name.to_string(), text.to_string()));
        Ok(())
    }
    fn capture(&self, _session: &str, _lines: i32) -> anyhow::Result<String> {
        Ok(String::new())
    }
    fn capture_styled(&self, _session: &str, _lines: i32) -> anyhow::Result<String> {
        Ok(String::new())
    }
    fn pane_pids(&self) -> anyhow::Result<HashMap<i32, String>> {
        Ok(HashMap::new())
    }
}

fn write_file(base: &Path, rel: &str, content: &str) {
    let p = base.join(rel);
    if let Some(parent) = p.parent() {
        fs::create_dir_all(parent).unwrap();
    }
    fs::write(&p, content).unwrap();
}

fn seed_practice_store(root: &Path, rule_line: &str) {
    write_file(
        root,
        "practice.toml",
        r#"schema_version = 1
store_id = "svc-test"
"#,
    );
    write_file(
        root,
        "rules/10-core.md",
        &format!(
            "---\nid: 10-core\nscope: global\ntrigger: always\nharnesses: [claude, agy, aider, shell]\npriority: 10\n---\n\n# Core\n{rule_line}\n"
        ),
    );
    write_file(
        root,
        "hooks/policies.toml",
        r#"schema_version = 1

[policies.stop-by-pid]
enabled = true
action = "deny"
harnesses = ["claude", "agy"]
kind = "shell_guard"
reason = "Stop processes by PID only."
"#,
    );
    write_file(
        root,
        "roles/reviewer.md",
        "---\nname: reviewer\ndescription: Independent reviewer\n---\n\nCheck edge cases and tests.\n",
    );
    write_file(
        root,
        "INDEX.md",
        "# Index\n- rules/10-core.md\n- roles/reviewer.md\n- stop-by-pid\n",
    );
}

fn make_service(
    data_dir: &Path,
    ops: Arc<FakeOps>,
    backends: Registry,
) -> (AgentService, Arc<Store>) {
    let p = |name: &str| data_dir.join(name).to_string_lossy().into_owned();
    let cfg = Config {
        database_path: p("rmuxai.db"),
        log_dir: p("logs"),
        state_dir: p("state"),
        session_prefix: "agent-".into(),
        host: "hub".into(),
        agent_binary: "/usr/local/bin/agent".into(),
        ..Default::default()
    };
    cfg.ensure_dirs().unwrap();
    let store = Arc::new(Store::open(&cfg.database_path).unwrap());
    let svc = AgentService::new(
        cfg,
        Arc::clone(&store),
        ops,
        Arc::new(backends),
        "test-build",
    );
    (svc, store)
}

#[test]
fn pre_tool_use_blocks_stop_by_pid_for_interactive_claude_and_spawned_agy() {
    let tmp = TempDir::new().unwrap();
    let data = tmp.path().join("data");
    let store_src = tmp.path().join("store");
    seed_practice_store(&store_src, "Follow repository conventions.");

    let ops = Arc::new(FakeOps::default());
    let (svc, store) = make_service(&data, Arc::clone(&ops), Registry::new());

    let pkill_claude = br#"{"hook_event_name":"PreToolUse","session_id":"s1","tool_name":"Bash","tool_input":{"command":"pkill -f worker"}}"#;

    // Inactive practice -> no deny.
    let (out, res) = svc.handle_claude_hook(&HookSession::default(), pkill_claude, Time::now());
    assert!(res.is_ok());
    assert!(out.is_none());

    // Publish practice -> interactive (unowned) Claude session is now blocked.
    publish(&store_src, &data, false).unwrap();
    let (out, res) = svc.handle_claude_hook(&HookSession::default(), pkill_claude, Time::now());
    assert!(res.is_ok());
    let out = out.expect("interactive claude deny output");
    let v: serde_json::Value = serde_json::from_slice(&out).unwrap();
    assert_eq!(v["hookSpecificOutput"]["permissionDecision"], "deny");

    // Spawned agy agent is also blocked by handle_hook on PreToolUse — both
    // agy's real double-encoded JSON CommandLine (H1) and plain form.
    let agy_agent = Agent {
        name: "helper".into(),
        session_name: "agent-helper".into(),
        backend: "agy".into(),
        created_at: Time::now(),
        ..Default::default()
    };
    store.create_agent(&agy_agent).unwrap();
    let agy_double_encoded =
        br#"{"toolCall":{"name":"run_command","args":{"CommandLine":"\"pkill -f worker\""}}}"#;
    let (out, res) = svc.handle_hook("helper", "", "PreToolUse", agy_double_encoded);
    assert!(res.is_ok());
    let out = out.expect("spawned agy double-encoded deny output");
    let v: serde_json::Value = serde_json::from_slice(&out).unwrap();
    assert_eq!(v["decision"], "deny");
    assert!(v["reason"].as_str().unwrap().contains("pkill"));

    let agy_payload = br#"{"tool_call":{"name":"run_command","args":{"CommandLine":"bash -lc 'killall worker'"}}}"#;
    let (out, res) = svc.handle_hook("helper", "", "PreToolUse", agy_payload);
    assert!(res.is_ok());
    let out = out.expect("spawned agy deny output");
    let v: serde_json::Value = serde_json::from_slice(&out).unwrap();
    assert_eq!(v["decision"], "deny");
    assert!(v["reason"].as_str().unwrap().contains("killall"));
}

#[test]
fn spawn_records_practice_ver_dedups_when_applied_and_detects_staleness() {
    let tmp = TempDir::new().unwrap();
    let data = tmp.path().join("data");
    let home = tmp.path().join("home");
    let store_src = tmp.path().join("store");
    seed_practice_store(&store_src, "Rule alpha v1.");
    publish(&store_src, &data, false).unwrap();

    let ops = Arc::new(FakeOps::default());
    let reg = Registry::new();
    reg.register(Arc::new(new_generic_backend(GenericConfig {
        name: "custom-cli".into(),
        launch_command: "my-custom-cli".into(),
        instructions_flag: "--rules".into(),
        ..Default::default()
    })));
    let (mut svc, store) = make_service(&data, Arc::clone(&ops), reg);
    svc.set_home_override(home.clone());

    // Unknown --role fails fast before spawning a session.
    let err = svc
        .spawn(
            &Context::background(),
            SpawnOptions {
                name: "badrole".into(),
                backend: "aider".into(),
                role: "nonexistent".into(),
                ..Default::default()
            },
        )
        .unwrap_err();
    assert!(
        err.to_string().contains("unknown practice role"),
        "unexpected error: {err:#}"
    );

    // Spawn aider (unapplied) -> rules inlined into instructions.md and passed via `--read`.
    let aider = svc
        .spawn(
            &Context::background(),
            SpawnOptions {
                name: "aid".into(),
                backend: "aider".into(),
                role: "reviewer".into(),
                ..Default::default()
            },
        )
        .unwrap();
    assert_eq!(
        store
            .get_state(&aider.name, STATE_KEY_PRACTICE_VER)
            .unwrap()
            .unwrap()
            .value,
        "1"
    );
    assert_eq!(
        store
            .get_state(&aider.name, STATE_KEY_ROLE)
            .unwrap()
            .unwrap()
            .value,
        "reviewer"
    );

    let launch_sh = fs::read_to_string(data.join("agents/aid/launch.sh")).unwrap();
    assert!(
        launch_sh.contains("--read "),
        "aider launch should use --read: {launch_sh}"
    );
    let inst = fs::read_to_string(data.join("agents/aid/instructions.md")).unwrap();
    assert!(inst.contains("Rule alpha v1."));
    assert!(inst.contains("## Role: reviewer"));
    assert!(inst.contains("Practice snapshot: svc-test v1"));

    // Session env exposes RMUXAI_PRACTICE_DIR and RMUXAI_PRACTICE_VER (e.g. for shell).
    let env_map = ops
        .created_env
        .lock()
        .unwrap()
        .get("agent-aid")
        .cloned()
        .unwrap();
    assert_eq!(
        env_map.get("RMUXAI_PRACTICE_VER").map(String::as_str),
        Some("v1")
    );
    assert!(env_map.contains_key("RMUXAI_PRACTICE_DIR"));

    // Custom backend with instructions_flag receives instructions.md too.
    let custom = svc
        .spawn(
            &Context::background(),
            SpawnOptions {
                name: "cust".into(),
                backend: "custom-cli".into(),
                ..Default::default()
            },
        )
        .unwrap();
    assert_eq!(
        store
            .get_state(&custom.name, STATE_KEY_PRACTICE_VER)
            .unwrap()
            .unwrap()
            .value,
        "1"
    );
    let sent = ops.sent_lines.lock().unwrap().clone();
    assert!(
        sent.iter()
            .any(|(s, cmd)| s == "agent-cust" && cmd.contains("my-custom-cli --rules ")),
        "custom backend should receive --rules: {sent:?}"
    );

    // Apply practice for agy -> spawning agy deduplicates global rules out of instructions.md.
    let active = load_active(&data).unwrap().unwrap();
    execute_apply(
        &active,
        &data,
        &ApplyOptions {
            host: "hub".into(),
            home: home.clone(),
            claude_config_dir: None,
            agent_binary: "/usr/local/bin/agent".into(),
            agent_skill_markdown: None,
            harnesses: vec!["agy".into()],
            repo_dir: None,
            include_global: false,
            adopt_existing: true,
            force: false,
        },
    )
    .unwrap();
    let agy_agent = svc
        .spawn(
            &Context::background(),
            SpawnOptions {
                name: "gy".into(),
                backend: "agy".into(),
                ..Default::default()
            },
        )
        .unwrap();
    let agy_inst = fs::read_to_string(data.join("agents/gy/instructions.md")).unwrap();
    assert!(
        !agy_inst.contains("Rule alpha v1."),
        "applied agy should not duplicate global rules inline"
    );
    assert!(agy_inst.contains("Practice snapshot: svc-test v1"));

    // Not stale yet.
    assert!(!svc.agent_staleness(&agy_agent, false).practice_stale);

    // Publish v2 without re-applying agy -> running agents immediately report
    // practice_stale = true, and a newly spawned agy agent during drift avoids
    // dual rule sources (loads v1 from disk, honestly records _practice_ver=1).
    seed_practice_store(&store_src, "Rule alpha v2.");
    publish(&store_src, &data, false).unwrap();
    let st = svc.agent_staleness(&agy_agent, false);
    assert!(st.practice_stale);
    assert_eq!(st.practice_ver, 1);
    assert_eq!(st.active_practice_ver, 2);
    // Ended agents are never flagged stale.
    assert!(!svc.agent_staleness(&agy_agent, true).practice_stale);

    let drifted_agy = svc
        .spawn(
            &Context::background(),
            SpawnOptions {
                name: "gy2".into(),
                backend: "agy".into(),
                ..Default::default()
            },
        )
        .unwrap();
    let gy2_inst = fs::read_to_string(data.join("agents/gy2/instructions.md")).unwrap();
    assert!(
        !gy2_inst.contains("Rule alpha v2."),
        "drifted agy should not inline a second conflicting rule copy"
    );
    assert!(gy2_inst.contains("applied on disk; host active is v2"));
    let gy2_st = svc.agent_staleness(&drifted_agy, false);
    assert_eq!(gy2_st.practice_ver, 1);
    assert!(gy2_st.practice_stale);

    // Adopted pre-practice agents are not nagged as stale forever.
    let adopted = Agent {
        name: "legacy".into(),
        session_name: "agent-legacy".into(),
        backend: "claude".into(),
        adopted: true,
        created_at: Time::now(),
        ..Default::default()
    };
    store.create_agent(&adopted).unwrap();
    assert!(!svc.agent_staleness(&adopted, false).practice_stale);
}

#[test]
fn inline_practice_and_aider_repo_rules_stay_within_briefing_budget() {
    let tmp = TempDir::new().unwrap();
    let data = tmp.path().join("data");
    let home = tmp.path().join("home");
    let store_src = tmp.path().join("store");
    let repo = tmp.path().join("repo");

    // Near-20KB practice store (store's own cap) + 4KB machine note + 30KB repo AGENTS.md.
    let big_body = (0..220)
        .map(|i| {
            format!(
                "- Standing guideline item number {i:03}: verify expected behavior before merging."
            )
        })
        .collect::<Vec<_>>()
        .join("\n");
    assert!(big_body.len() > 17_000 && big_body.len() < 19_500);
    seed_practice_store(&store_src, &big_body);
    publish(&store_src, &data, false).unwrap();

    // Machine start-here note.
    let mem_dir = data.join("memory");
    fs::create_dir_all(&mem_dir).unwrap();
    let machine_note = (0..60)
        .map(|i| format!("- Machine note entry {i:02}: example host-local note details."))
        .collect::<Vec<_>>()
        .join("\n");
    fs::write(mem_dir.join("start_here.md"), &machine_note).unwrap();

    // Oversized repo AGENTS.md (30 KB).
    fs::create_dir_all(&repo).unwrap();
    fs::write(repo.join("AGENTS.md"), "R".repeat(30_000)).unwrap();

    let ops = Arc::new(FakeOps::default());
    let (mut svc, _store) = make_service(&data, Arc::clone(&ops), Registry::new());
    svc.set_home_override(home);

    for (name, backend) in [("big-agy", "agy"), ("big-aider", "aider")] {
        svc.spawn(
            &Context::background(),
            SpawnOptions {
                name: name.into(),
                backend: backend.into(),
                cwd: repo.to_string_lossy().into_owned(),
                ..Default::default()
            },
        )
        .unwrap();
        let inst = fs::read_to_string(data.join(format!("agents/{name}/instructions.md"))).unwrap();
        assert!(
            inst.len() <= 22_000,
            "{backend} briefing exceeded MAX_BRIEFING_BYTES (22000): {} B",
            inst.len()
        );
        assert!(
            inst.contains("# Coordinating agents with `agent`"),
            "{backend} briefing lost agent skill text"
        );
        assert!(
            inst.contains("Machine note entry 00"),
            "{backend} briefing starved machine note"
        );
        assert!(
            inst.contains("practice rules truncated to fit briefing budget"),
            "{backend} briefing should point to full practice rules when truncated"
        );
    }
}

#[test]
fn safe_commands_allow_practice_status_only() {
    let mut checker = Checker::new("/usr/local/bin/agent", AGENT_SAFE_COMMANDS);
    // Use real existing path for canonicalization check by creating a temp executable.
    let tmp = TempDir::new().unwrap();
    let fake_bin = tmp.path().join("agent");
    fs::write(&fake_bin, "#!/bin/sh\n").unwrap();
    checker.program = fake_bin.to_string_lossy().into_owned();
    let bin = fake_bin.to_string_lossy().into_owned();

    assert!(
        checker
            .check(&format!("{bin} practice status"), "/")
            .is_ok()
    );
    assert!(
        checker
            .check(&format!("{bin} practice status --json"), "/")
            .is_ok()
    );
    for prompted in [
        format!("{bin} practice check"),
        format!("{bin} practice render --harness claude"),
        format!("{bin} practice publish"),
        format!("{bin} practice apply --apply"),
        format!("{bin} practice set-source /tmp/p"),
    ] {
        assert!(
            checker.check(&prompted, "/").is_err(),
            "should prompt: {prompted}"
        );
    }
}

#[test]
fn no_active_practice_changes_nothing_on_spawn_hooks_or_staleness() {
    let tmp = TempDir::new().unwrap();
    let data = tmp.path().join("data");
    let ops = Arc::new(FakeOps::default());
    let (svc, store) = make_service(&data, Arc::clone(&ops), Registry::new());

    // Spawning agy and aider without any published practice store must write
    // no practice directory, no practice/cli state keys, no RMUXAI_PRACTICE_*
    // env vars, no `--read` on aider, and keep the built-in How-to-work block.
    let agy_agent = svc
        .spawn(
            &Context::background(),
            SpawnOptions {
                name: "plain-agy".into(),
                backend: "agy".into(),
                ..Default::default()
            },
        )
        .unwrap();
    let aider_agent = svc
        .spawn(
            &Context::background(),
            SpawnOptions {
                name: "plain-aider".into(),
                backend: "aider".into(),
                ..Default::default()
            },
        )
        .unwrap();

    assert!(
        !data.join("practice").exists(),
        "no practice dir should be created before set-source/publish"
    );
    for name in ["plain-agy", "plain-aider"] {
        assert!(
            store
                .get_state(name, STATE_KEY_PRACTICE_VER)
                .unwrap()
                .is_none()
        );
        assert!(store.get_state(name, "_practice_sha").unwrap().is_none());
        assert!(store.get_state(name, "_cli_version").unwrap().is_none());
    }
    let agy_env = ops
        .created_env
        .lock()
        .unwrap()
        .get("agent-plain-agy")
        .cloned()
        .unwrap();
    assert!(!agy_env.contains_key("RMUXAI_PRACTICE_DIR"));
    assert!(!agy_env.contains_key("RMUXAI_PRACTICE_VER"));

    let agy_inst = fs::read_to_string(data.join("agents/plain-agy/instructions.md")).unwrap();
    assert!(agy_inst.contains("## How to work here"));
    assert!(!agy_inst.contains("Practice snapshot:"));

    let aider_launch = fs::read_to_string(data.join("agents/plain-aider/launch.sh")).unwrap();
    assert!(
        !aider_launch.contains("--read"),
        "aider should remain unchanged without active practice: {aider_launch}"
    );

    // No staleness flags and no cli-versions cache created on read paths.
    let st = svc.agent_staleness(&agy_agent, false);
    assert_eq!(st.practice_ver, 0);
    assert!(!st.practice_stale);
    assert!(st.cli_version.is_empty());
    assert!(!st.cli_stale);
    let st_aider = svc.agent_staleness(&aider_agent, false);
    assert!(!st_aider.practice_stale && !st_aider.cli_stale);
    assert!(!data.join("practice").exists());

    // PreToolUse hooks do nothing without an active practice snapshot.
    let pkill_agy =
        br#"{"toolCall":{"name":"run_command","args":{"CommandLine":"\"pkill -f worker\""}}}"#;
    let (out, res) = svc.handle_hook("plain-agy", "", "PreToolUse", pkill_agy);
    assert!(res.is_ok());
    assert!(out.is_none());
}

#[test]
fn spawn_inlines_worktree_repo_overlay_and_skips_when_already_applied() {
    use std::process::Command;

    let tmp = TempDir::new().unwrap();
    let src = tmp.path().join("store");
    let data = tmp.path().join("data");
    let home = tmp.path().join("home");
    fs::create_dir_all(home.join(".claude")).unwrap();

    write_file(
        &src,
        "practice.toml",
        r#"schema_version = 1
store_id = "wt-test"

[places.wire-stack]
repos = ["demo-core"]
"#,
    );
    write_file(
        &src,
        "rules/10-core.md",
        "---\nid: 10-core\nscope: global\ntrigger: always\nharnesses: [claude, agy]\npriority: 10\n---\n\n# Global\nGLOBAL_INVARIANT_TOKEN\n",
    );
    write_file(
        &src,
        "places/wire-stack.md",
        "---\nid: place-wire-stack\nscope: place:wire-stack\ntrigger: always\nharnesses: [claude, agy]\npriority: 40\n---\n\n# Wire Stack\nWORKTREE_OVERLAY_TOKEN\n",
    );
    write_file(
        &src,
        "skills/wire-check/SKILL.md",
        "---\nname: wire-check\ndescription: Verify wire framing.\nscope: place:wire-stack\n---\n\n# Wire Check\nCheck wire framing.\n",
    );
    write_file(
        &src,
        "INDEX.md",
        "# Index\n- rules/10-core.md\n- places/wire-stack.md\n- skills/wire-check/SKILL.md\n",
    );
    publish(&src, &data, false).unwrap();
    let active = load_active(&data).unwrap().unwrap();

    // Create a git repo `demo-core` + a linked worktree with an unrelated folder name.
    let main_repo = tmp.path().join("demo-core");
    fs::create_dir_all(&main_repo).unwrap();
    for args in [
        vec!["init", "-q"],
        vec!["config", "user.email", "test"],
        vec!["config", "user.name", "Test"],
    ] {
        assert!(
            Command::new("git")
                .args(&args)
                .current_dir(&main_repo)
                .status()
                .unwrap()
                .success()
        );
    }
    write_file(&main_repo, "README.md", "hi\n");
    assert!(
        Command::new("git")
            .args(["add", "README.md"])
            .current_dir(&main_repo)
            .status()
            .unwrap()
            .success()
    );
    assert!(
        Command::new("git")
            .args(["commit", "-q", "-m", "init"])
            .current_dir(&main_repo)
            .status()
            .unwrap()
            .success()
    );
    let wt = tmp.path().join("temp-branch-77");
    assert!(
        Command::new("git")
            .args(["worktree", "add", "-q", "-b", "b77", &wt.to_string_lossy()])
            .current_dir(&main_repo)
            .status()
            .unwrap()
            .success()
    );

    // Apply global agy rules only (NOT `--repo`), then spawn in the linked worktree.
    let mut opts = ApplyOptions {
        host: "testhost".into(),
        home: home.clone(),
        claude_config_dir: Some(home.join(".claude")),
        agent_binary: "/usr/local/bin/agent".into(),
        agent_skill_markdown: None,
        harnesses: vec!["claude".into(), "agy".into()],
        repo_dir: None,
        include_global: false,
        adopt_existing: true,
        force: false,
    };
    execute_apply(&active, &data, &opts).unwrap();

    let ops = Arc::new(FakeOps::default());
    let (svc, _) = make_service(&data, Arc::clone(&ops), Registry::new());
    svc.spawn(
        &Context::background(),
        SpawnOptions {
            name: "wt-worker-1".into(),
            backend: "agy".into(),
            cwd: wt.to_string_lossy().into_owned(),
            ..Default::default()
        },
    )
    .unwrap();
    let inst1 = fs::read_to_string(data.join("agents/wt-worker-1/instructions.md")).unwrap();
    assert!(
        inst1.contains("WORKTREE_OVERLAY_TOKEN"),
        "expected worktree place overlay in briefing, got:\n{inst1}"
    );
    assert!(
        inst1.contains("## Repository Skills")
            && inst1.contains("wire-check")
            && inst1.contains("SKILL.md"),
        "expected un-applied worktree briefing to advertise scoped repo skills (C4), got:\n{inst1}"
    );

    // Now apply `--repo` into the linked worktree -> overlay is on disk at active ver/sha
    // for both claude and agy, so a subsequent spawn in `wt` must NOT duplicate it.
    opts.repo_dir = Some(wt.clone());
    execute_apply(&active, &data, &opts).unwrap();
    assert!(agent_practice::materialize::is_repo_overlay_applied_at(
        "claude", &active, &wt
    ));
    assert!(agent_practice::materialize::is_repo_overlay_applied_at(
        "agy", &active, &wt
    ));
    svc.spawn(
        &Context::background(),
        SpawnOptions {
            name: "wt-worker-2".into(),
            backend: "agy".into(),
            cwd: wt.to_string_lossy().into_owned(),
            ..Default::default()
        },
    )
    .unwrap();
    let inst2 = fs::read_to_string(data.join("agents/wt-worker-2/instructions.md")).unwrap();
    assert!(
        !inst2.contains("WORKTREE_OVERLAY_TOKEN"),
        "overlay already applied on disk should not duplicate in briefing:\n{inst2}"
    );
    assert!(
        !inst2.contains("## Repository Skills"),
        "applied repo skills should not duplicate in briefing:\n{inst2}"
    );

    // C3: publish v2 without re-applying `--repo` -> `wt` still holds a managed v1 overlay
    // on disk, so spawning in `wt` must emit a stale-overlay banner note instead of
    // duplicating v2 inline alongside the loaded v1 overlay.
    write_file(
        &src,
        "places/wire-stack.md",
        "---\nid: place-wire-stack\nscope: place:wire-stack\ntrigger: always\nharnesses: [claude, agy]\npriority: 40\n---\n\n# Wire Stack\nWORKTREE_OVERLAY_V2_TOKEN\n",
    );
    publish(&src, &data, false).unwrap();
    svc.spawn(
        &Context::background(),
        SpawnOptions {
            name: "wt-worker-3".into(),
            backend: "agy".into(),
            cwd: wt.to_string_lossy().into_owned(),
            ..Default::default()
        },
    )
    .unwrap();
    let inst3 = fs::read_to_string(data.join("agents/wt-worker-3/instructions.md")).unwrap();
    assert!(
        !inst3.contains("WORKTREE_OVERLAY_V2_TOKEN"),
        "managed older repo overlay on disk should not inline duplicate v2 overlay (C3):\n{inst3}"
    );
    assert!(
        inst3.contains("Repo overlay on disk is v1")
            && inst3.contains("practice apply --apply")
            && inst3.contains("practice apply --repo")
            && inst3.contains("--latest --apply"),
        "when global is older than active, stale repo overlay note must advise global apply or --latest (D1), got:\n{inst3}"
    );

    // Once global is applied at v2 (without re-applying `--repo`), the banner
    // advises plain `practice apply --repo <wt> --apply` (no `--latest` needed).
    let active_v2 = load_active(&data).unwrap().unwrap();
    opts.repo_dir = None;
    execute_apply(&active_v2, &data, &opts).unwrap();
    svc.spawn(
        &Context::background(),
        SpawnOptions {
            name: "wt-worker-4".into(),
            backend: "agy".into(),
            cwd: wt.to_string_lossy().into_owned(),
            ..Default::default()
        },
    )
    .unwrap();
    let inst4 = fs::read_to_string(data.join("agents/wt-worker-4/instructions.md")).unwrap();
    assert!(
        inst4.contains(
            "Repo overlay on disk is v1; run `/usr/local/bin/agent practice apply --repo"
        ) && !inst4.contains("--latest"),
        "when global matches active, stale repo overlay note should advise plain --repo --apply, got:\n{inst4}"
    );
}

#[test]
fn practice_warn_and_ask_guards_never_preempt_dream_confinement() {
    let tmp = TempDir::new().unwrap();
    let data = tmp.path().join("data");
    let src = tmp.path().join("store");
    write_file(
        &src,
        "practice.toml",
        "schema_version = 1\nstore_id = \"confine-guard-test\"\n",
    );
    write_file(
        &src,
        "rules/10-core.md",
        "---\nid: 10-core\nscope: global\ntrigger: always\nharnesses: [claude, agy]\npriority: 10\n---\n\n# Core\nRule body.\n",
    );
    write_file(
        &src,
        "hooks/policies.toml",
        r#"schema_version = 1

[policies.stop-by-pid]
action = "deny"
enabled = true
harnesses = ["claude", "agy"]
reason = "Stop processes by PID only."

[policies.no-bare-pip-venv]
action = "ask"
enabled = true
harnesses = ["claude", "agy"]
reason = "Confirm bare pip/venv usage."
"#,
    );
    write_file(
        &src,
        "INDEX.md",
        "# Index\n- rules/10-core.md\n- stop-by-pid\n- no-bare-pip-venv\n",
    );
    publish(&src, &data, false).unwrap();

    let ops = Arc::new(FakeOps::default());
    let (svc, store) = make_service(&data, ops, Registry::new());

    // Open a dream confining an agy agent.
    let dream = store
        .open_dream("hub", &[], |id| format!("dream-{id}"))
        .unwrap();
    let dream_agent = Agent {
        name: dream.agent.clone(),
        session_name: format!("agent-{}", dream.agent),
        backend: "agy".into(),
        created_at: Time::now(),
        ..Default::default()
    };
    store.create_agent(&dream_agent).unwrap();

    // `ask` policy matches `pip install foo`, but dream confinement MUST win with `deny`.
    let ask_payload =
        br#"{"toolCall":{"name":"run_command","args":{"CommandLine":"\"pip install foo\""}}}"#;
    let (out, res) = svc.handle_hook(&dream.agent, "", "PreToolUse", ask_payload);
    assert!(res.is_ok());
    let v: serde_json::Value =
        serde_json::from_slice(&out.expect("confined deny for ask match")).unwrap();
    assert_eq!(
        v["decision"], "deny",
        "ask must not preempt confinement: {v}"
    );
    assert!(
        v["reason"].as_str().unwrap_or("").contains("dream"),
        "expected dream confinement reason, got: {v}"
    );

    // `deny` policy matches `pkill -f worker` and denies first.
    let deny_payload =
        br#"{"toolCall":{"name":"run_command","args":{"CommandLine":"\"pkill -f worker\""}}}"#;
    let (out, res) = svc.handle_hook(&dream.agent, "", "PreToolUse", deny_payload);
    assert!(res.is_ok());
    let v: serde_json::Value = serde_json::from_slice(&out.expect("stop-by-pid deny")).unwrap();
    assert_eq!(v["decision"], "deny");
    assert!(
        v["reason"]
            .as_str()
            .unwrap_or("")
            .contains("Stop processes by PID")
    );

    // Now switch `no-bare-pip-venv` to `warn` and publish v2.
    write_file(
        &src,
        "hooks/policies.toml",
        r#"schema_version = 1

[policies.stop-by-pid]
action = "deny"
enabled = true
harnesses = ["claude", "agy"]
reason = "Stop processes by PID only."

[policies.no-bare-pip-venv]
action = "warn"
enabled = true
harnesses = ["claude", "agy"]
reason = "Prefer uv venv over python -m venv."
"#,
    );
    publish(&src, &data, false).unwrap();

    // `warn` policy matches `python3 -m venv .venv`, and dream confinement MUST still deny.
    let warn_payload =
        br#"{"toolCall":{"name":"run_command","args":{"CommandLine":"\"python3 -m venv .venv\""}}}"#;
    let (out, res) = svc.handle_hook(&dream.agent, "", "PreToolUse", warn_payload);
    assert!(res.is_ok());
    let v: serde_json::Value =
        serde_json::from_slice(&out.expect("confined deny for warn match")).unwrap();
    assert_eq!(
        v["decision"], "deny",
        "warn must not preempt confinement: {v}"
    );
    assert!(
        v["reason"].as_str().unwrap_or("").contains("dream"),
        "expected dream confinement reason, got: {v}"
    );

    // Unconfined agy agent with `warn` match returns None (never emits `"decision": "allow"`).
    let free_agent = Agent {
        name: "free-agy".into(),
        session_name: "agent-free-agy".into(),
        backend: "agy".into(),
        created_at: Time::now(),
        ..Default::default()
    };
    store.create_agent(&free_agent).unwrap();
    let (out, res) = svc.handle_hook("free-agy", "", "PreToolUse", warn_payload);
    assert!(res.is_ok());
    assert!(
        out.is_none(),
        "agy warn must not emit explicit allow decision, got: {:?}",
        out.map(|b| String::from_utf8_lossy(&b).into_owned())
    );

    // Interactive Claude with `warn` match emits advisory message with NO permissionDecision.
    let claude_warn = br#"{"hook_event_name":"PreToolUse","session_id":"s-warn","tool_name":"Bash","tool_input":{"command":"python3 -m venv .venv"}}"#;
    let (out, res) = svc.handle_claude_hook(&HookSession::default(), claude_warn, Time::now());
    assert!(res.is_ok());
    let v: serde_json::Value = serde_json::from_slice(&out.expect("claude advisory warn")).unwrap();
    assert!(
        v["hookSpecificOutput"].get("permissionDecision").is_none(),
        "claude warn must not emit permissionDecision: {v}"
    );
    assert!(
        v["systemMessage"]
            .as_str()
            .unwrap_or("")
            .contains("Prefer uv venv")
    );
}

#[test]
fn launch_spec_persists_across_resume() {
    use agent_service::{LaunchSpec, ResumeOptions, STATE_KEY_LAUNCH_SPEC, STATE_KEY_STATUS};

    let tmp = TempDir::new().unwrap();
    let data = tmp.path().join("data");
    let ops = Arc::new(FakeOps::default());
    let (svc, store) = make_service(&data, Arc::clone(&ops), Registry::new());

    svc.spawn(
        &Context::background(),
        SpawnOptions {
            name: "spec-agent".into(),
            backend: "agy".into(),
            model: "gemini-4-neon".into(),
            effort: "high".into(),
            skip_permissions: true,
            trust_workspace: true,
            allow_tools: vec!["Read(//tmp/**)".into()],
            deny_tools: vec!["Edit".into()],
            ..Default::default()
        },
    )
    .unwrap();

    let saved = svc.launch_spec("spec-agent");
    assert_eq!(
        saved,
        LaunchSpec {
            skip_permissions: true,
            trust_workspace: true,
            permission_mode: String::new(),
            allow_tools: vec!["Read(//tmp/**)".into()],
            deny_tools: vec!["Edit".into()],
            confined: false,
            model: "gemini-4-neon".into(),
            effort: "high".into(),
            role: String::new(),
        }
    );
    assert!(
        store
            .get_state("spec-agent", STATE_KEY_LAUNCH_SPEC)
            .unwrap()
            .is_some()
    );
    let launch1 = fs::read_to_string(data.join("agents/spec-agent/launch.sh")).unwrap();
    assert!(
        launch1.contains("--dangerously-skip-permissions"),
        "launch1: {launch1}"
    );
    assert!(
        launch1.contains("\"trustedWorkspaces\""),
        "launch1 must pass trustedWorkspaces via --settings when trust_workspace is set: {launch1}"
    );

    // Mark agent ended so resume accepts it, and resume WITHOUT passing
    // skip_permissions/trust_workspace again -> saved LaunchSpec must restore them!
    store
        .set_state(&agent_store::StateEntry {
            agent_name: "spec-agent".into(),
            key: STATE_KEY_STATUS.into(),
            value: "ended".into(),
            updated_at: Time::now(),
        })
        .unwrap();
    ops.sessions.lock().unwrap().remove("agent-spec-agent");

    svc.resume(
        &Context::background(),
        ResumeOptions {
            name: "spec-agent".into(),
            session_id: "conv-123".into(),
            cwd: tmp.path().to_string_lossy().into_owned(),
            skip_permissions: false,
            trust_workspace: false,
        },
    )
    .unwrap();

    let launch2 = fs::read_to_string(data.join("agents/spec-agent/launch.sh")).unwrap();
    assert!(
        launch2.contains("--dangerously-skip-permissions"),
        "resume lost persisted skip_permissions: {launch2}"
    );
    let (_, after_settings) = launch2
        .split_once("--settings '")
        .unwrap_or_else(|| panic!("resume launch2 missing --settings: {launch2}"));
    let settings_raw = after_settings
        .split_once("' ")
        .map(|(s, _)| s)
        .unwrap_or(after_settings);
    let settings_json: serde_json::Value = serde_json::from_str(settings_raw)
        .unwrap_or_else(|e| panic!("invalid --settings JSON {settings_raw}: {e}"));
    let tw = settings_json["trustedWorkspaces"]
        .as_array()
        .expect("resume launch2 must carry trustedWorkspaces array in --settings");
    let expected_cwd = tmp.path().to_string_lossy().into_owned();
    assert!(
        tw.iter().any(|v| v.as_str() == Some(expected_cwd.as_str())),
        "resume trustedWorkspaces {tw:?} missing {expected_cwd}"
    );
    assert!(
        launch2.contains("conv-123"),
        "resume did not pass session id: {launch2}"
    );
    assert_eq!(svc.launch_spec("spec-agent"), saved);

    // An agy agent spawned WITHOUT trust_workspace must NOT get trustedWorkspaces in --settings.
    svc.spawn(
        &Context::background(),
        SpawnOptions {
            name: "untrusted-agy".into(),
            backend: "agy".into(),
            cwd: tmp.path().to_string_lossy().into_owned(),
            trust_workspace: false,
            ..Default::default()
        },
    )
    .unwrap();
    let launch_untrusted = fs::read_to_string(data.join("agents/untrusted-agy/launch.sh")).unwrap();
    assert!(
        !launch_untrusted.contains("trustedWorkspaces"),
        "untrusted agy spawn must omit trustedWorkspaces: {launch_untrusted}"
    );
}
