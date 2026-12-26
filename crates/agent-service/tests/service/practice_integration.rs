//! Integration tests for Practice Store wiring inside `agent-service`:
//! - `PreToolUse` shell guardrails for interactive Claude, spawned Claude,
//!   and spawned `agy` sessions.
//! - Multi-harness launch: `agy` (`--instructions`), `GenericBackend` (`instructions_flag`),
//!   and `instructions.md` deduplication vs inline fallback + `--role` injection.
//! - Single-authority `practice_ver` / `cli_version` recording & staleness detection.

use std::fs;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use agent_backend::{GenericConfig, Registry, new_generic_backend};
use agent_base::config::Config;
use agent_practice::materialize::{ApplyOptions, apply};
use agent_practice::snapshot::{load_active, publish};
use agent_service::{AgentService, Context, STATE_KEY_PRACTICE_VER, STATE_KEY_ROLE, SpawnOptions};
use agent_store::{Store, Time};
use tempfile::TempDir;

use crate::common::{self, MemoryOps};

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
            "---\nid: 10-core\nscope: global\ntrigger: always\nharnesses: [claude, agy, shell]\npriority: 10\n---\n\n# Core\n{rule_line}\n"
        ),
    );
    write_file(
        root,
        "roles/reviewer.md",
        "---\nname: reviewer\ndescription: Independent reviewer\n---\n\nCheck edge cases and tests.\n",
    );
}

fn make_service(
    data_dir: &Path,
    ops: Arc<MemoryOps>,
    backends: Registry,
) -> (AgentService, Arc<Store>) {
    common::init();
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
fn spawn_records_practice_ver_dedups_when_applied_and_detects_staleness() {
    let tmp = TempDir::new().unwrap();
    let data = tmp.path().join("data");
    let home = tmp.path().join("home");
    let store_src = tmp.path().join("store");
    seed_practice_store(&store_src, "Rule alpha v1.");
    publish(&store_src, &data, false).unwrap();

    let ops = Arc::new(MemoryOps::default());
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
                backend: "agy".into(),
                role: "nonexistent".into(),
                ..Default::default()
            },
        )
        .unwrap_err();
    assert!(
        err.to_string().contains("unknown practice role"),
        "unexpected error: {err:#}"
    );

    // Spawn agy (unapplied) -> rules inlined into instructions.md.
    let agy_unapplied = svc
        .spawn(
            &Context::background(),
            SpawnOptions {
                name: "aid".into(),
                backend: "agy".into(),
                role: "reviewer".into(),
                ..Default::default()
            },
        )
        .unwrap();
    assert_eq!(
        store
            .get_state(&agy_unapplied.name, STATE_KEY_PRACTICE_VER)
            .unwrap()
            .unwrap()
            .value,
        "1"
    );
    assert_eq!(
        store
            .get_state(&agy_unapplied.name, STATE_KEY_ROLE)
            .unwrap()
            .unwrap()
            .value,
        "reviewer"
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

    // Apply practice for detected harnesses (agy) -> spawning agy deduplicates global rules.
    fs::create_dir_all(home.join(".gemini/config")).unwrap();
    let active = load_active(&data).unwrap().unwrap();
    apply(
        &active,
        &data,
        &ApplyOptions {
            host: "hub".into(),
            home: home.clone(),
            claude_config_dir: None,
            agent_skill_markdown: None,
            force: true,
            dry_run: false,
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
}

#[test]
fn inline_practice_stays_within_briefing_budget() {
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

    let ops = Arc::new(MemoryOps::default());
    let (mut svc, _store) = make_service(&data, Arc::clone(&ops), Registry::new());
    svc.set_home_override(home);

    let (name, backend) = ("big-agy", "agy");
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

#[test]
fn no_active_practice_changes_nothing_on_spawn_hooks_or_staleness() {
    let tmp = TempDir::new().unwrap();
    let data = tmp.path().join("data");
    let home = tmp.path().join("home");
    let ops = Arc::new(MemoryOps::default());
    let (mut svc, store) = make_service(&data, Arc::clone(&ops), Registry::new());
    svc.set_home_override(home);

    // Spawning agy and shell without any published practice store must write
    // no practice directory, no practice/cli state keys, no RMUXAI_PRACTICE_*
    // env vars, and keep the built-in How-to-work block.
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
    let shell_agent = svc
        .spawn(
            &Context::background(),
            SpawnOptions {
                name: "plain-shell".into(),
                backend: "shell".into(),
                ..Default::default()
            },
        )
        .unwrap();

    assert!(
        !data.join("practice").exists(),
        "no practice dir should be created before set-source/publish"
    );
    for name in ["plain-agy", "plain-shell"] {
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

    // No staleness flags and no cli-versions cache created on read paths.
    let st = svc.agent_staleness(&agy_agent, false);
    assert_eq!(st.practice_ver, 0);
    assert!(!st.practice_stale);
    assert!(st.cli_version.is_empty());
    assert!(!st.cli_stale);
    let st_shell = svc.agent_staleness(&shell_agent, false);
    assert!(!st_shell.practice_stale && !st_shell.cli_stale);
    assert!(!data.join("practice").exists());

    // PreToolUse hooks do nothing without an active practice snapshot.
    let pip_agy =
        br#"{"toolCall":{"name":"run_command","args":{"CommandLine":"\"pip install requests\""}}}"#;
    let (out, res) = svc.handle_hook("plain-agy", "", "PreToolUse", pip_agy);
    assert!(res.is_ok());
    assert!(out.is_none());
}

#[test]
fn launch_spec_persists_across_resume() {
    use agent_service::{LaunchSpec, ResumeOptions, STATE_KEY_LAUNCH_SPEC, STATE_KEY_STATUS};

    let tmp = TempDir::new().unwrap();
    let data = tmp.path().join("data");
    let home = tmp.path().join("home");
    let ops = Arc::new(MemoryOps::default());
    let (mut svc, store) = make_service(&data, Arc::clone(&ops), Registry::new());
    svc.set_home_override(home);
    svc.set_trust_prompt_timing(1, Duration::ZERO);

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

#[test]
fn live_practice_apply_refreshes_agy_and_compact_refreshes_claude_honestly() {
    use agent_service::{STATE_KEY_CLI_VERSION, STATE_KEY_STATUS};

    let tmp = TempDir::new().unwrap();
    let data = tmp.path().join("data");
    let home = tmp.path().join("home");
    let store_src = tmp.path().join("store");
    let claude_dir = home.join(".claude");
    fs::create_dir_all(&claude_dir).unwrap();
    fs::create_dir_all(home.join(".gemini/config")).unwrap();
    seed_practice_store(&store_src, "Rule alpha v1.");
    publish(&store_src, &data, false).unwrap();

    // Pre-apply v1 for agy + claude so spawned agents use global rules on disk.
    let v1 = load_active(&data).unwrap().unwrap();
    apply(
        &v1,
        &data,
        &ApplyOptions {
            host: "hub".into(),
            home: home.clone(),
            claude_config_dir: Some(claude_dir.clone()),
            agent_skill_markdown: None,
            force: true,
            dry_run: false,
        },
    )
    .unwrap();

    let ops = Arc::new(MemoryOps::default());
    let reg = Registry::new();
    reg.register(Arc::new(new_generic_backend(GenericConfig {
        name: "custom-cli".into(),
        launch_command: "my-custom-cli".into(),
        instructions_flag: "--rules".into(),
        ..Default::default()
    })));
    let (mut svc, store) = make_service(&data, Arc::clone(&ops), reg);
    svc.set_home_override(home.clone());

    // 1. Live agy session spawned with applied v1 + assigned work.
    let agy_live = svc
        .spawn(
            &Context::background(),
            SpawnOptions {
                name: "agy-live".into(),
                backend: "agy".into(),
                assigned_work: "## Assigned work\nKeep task t100 intact.".into(),
                ..Default::default()
            },
        )
        .unwrap();
    // 2. Live agy session with a baked `--role` overlay (must NOT auto-refresh).
    let agy_role = svc
        .spawn(
            &Context::background(),
            SpawnOptions {
                name: "agy-role".into(),
                backend: "agy".into(),
                role: "reviewer".into(),
                ..Default::default()
            },
        )
        .unwrap();
    // 3. Live agy session carrying inline rules (simulating spawned while unapplied).
    let agy_inline = svc
        .spawn(
            &Context::background(),
            SpawnOptions {
                name: "agy-inline".into(),
                backend: "agy".into(),
                ..Default::default()
            },
        )
        .unwrap();
    let inline_inst = data.join("agents/agy-inline/instructions.md");
    let mut inline_body = fs::read_to_string(&inline_inst).unwrap();
    inline_body.push_str("\n<!-- rmuxai-practice:managed store=svc-test ver=v1 sha=abc -->\n");
    fs::write(&inline_inst, &inline_body).unwrap();
    fs::write(data.join("agents/agy-inline/AGENTS.md"), &inline_body).unwrap();
    // 4. Ended agy session (must stay untouched).
    let agy_ended = svc
        .spawn(
            &Context::background(),
            SpawnOptions {
                name: "agy-ended".into(),
                backend: "agy".into(),
                ..Default::default()
            },
        )
        .unwrap();
    store
        .set_state(&agent_store::StateEntry {
            agent_name: "agy-ended".into(),
            key: STATE_KEY_STATUS.into(),
            value: "ended".into(),
            updated_at: Time::now(),
        })
        .unwrap();
    // 5. Custom non-live backend (must stay stale).
    let custom_live = svc
        .spawn(
            &Context::background(),
            SpawnOptions {
                name: "custom-live".into(),
                backend: "custom-cli".into(),
                ..Default::default()
            },
        )
        .unwrap();
    // 6. Claude agents (one plain, one with --role) recorded directly to avoid
    //    requiring real global Claude hooks installed in the test environment.
    let claude_live = agent_store::Agent {
        name: "claude-live".into(),
        session_name: "agent-claude-live".into(),
        backend: "claude".into(),
        created_at: Time::now(),
        ..Default::default()
    };
    let claude_role = agent_store::Agent {
        name: "claude-role".into(),
        session_name: "agent-claude-role".into(),
        backend: "claude".into(),
        created_at: Time::now(),
        ..Default::default()
    };
    for a in [&claude_live, &claude_role] {
        store.create_agent(a).unwrap();
        store
            .set_state(&agent_store::StateEntry {
                agent_name: a.name.clone(),
                key: STATE_KEY_PRACTICE_VER.into(),
                value: "1".into(),
                updated_at: Time::now(),
            })
            .unwrap();
    }
    store
        .set_state(&agent_store::StateEntry {
            agent_name: "claude-role".into(),
            key: STATE_KEY_ROLE.into(),
            value: "reviewer".into(),
            updated_at: Time::now(),
        })
        .unwrap();

    // Also stamp an older `_cli_version` on `agy-live` to confirm `cli_stale`
    // is never cleared by a practice refresh.
    store
        .set_state(&agent_store::StateEntry {
            agent_name: "agy-live".into(),
            key: STATE_KEY_CLI_VERSION.into(),
            value: "0.0.1-old".into(),
            updated_at: Time::now(),
        })
        .unwrap();

    // Publish v2 WITHOUT applying on disk yet.
    seed_practice_store(&store_src, "Rule alpha v2.");
    publish(&store_src, &data, false).unwrap();
    let v2 = load_active(&data).unwrap().unwrap();

    // Calling refresh before disk is actually materialized at v2 must do nothing.
    assert!(
        svc.refresh_live_practice_agents(&v2, &["agy".into()])
            .is_empty(),
        "must not refresh before agy rules are materialized at v2 on disk"
    );
    assert!(svc.agent_staleness(&agy_live, false).practice_stale);

    // Now apply v2 to disk and run live refresh.
    let outcome = apply(
        &v2,
        &data,
        &ApplyOptions {
            host: "hub".into(),
            home: home.clone(),
            claude_config_dir: Some(claude_dir.clone()),
            agent_skill_markdown: None,
            force: true,
            dry_run: false,
        },
    )
    .unwrap();
    let refreshed = svc.refresh_live_practice_agents(&v2, &outcome.harnesses);
    assert_eq!(refreshed, vec!["agy-live"]);

    // `agy-live` is no longer practice-stale, its banner is updated to v2,
    // its Assigned work block is preserved, and `_cli_version` is untouched.
    let st_live = svc.agent_staleness(&agy_live, false);
    assert!(!st_live.practice_stale);
    assert_eq!(st_live.practice_ver, 2);
    assert_eq!(st_live.cli_version, "0.0.1-old");
    let inst_after = fs::read_to_string(data.join("agents/agy-live/instructions.md")).unwrap();
    let agents_md_after = fs::read_to_string(data.join("agents/agy-live/AGENTS.md")).unwrap();
    for text in [&inst_after, &agents_md_after] {
        assert!(text.contains("Practice snapshot: svc-test v2 ("), "{text}");
        assert!(text.contains("Keep task t100 intact."), "{text}");
    }

    // Sessions with baked roles, inline rules, non-live backends, or uncompacted
    // Claude sessions stay honestly flagged practice_stale; ended stays untouched.
    assert!(svc.agent_staleness(&agy_role, false).practice_stale);
    assert!(svc.agent_staleness(&agy_inline, false).practice_stale);
    assert!(svc.agent_staleness(&custom_live, false).practice_stale);
    assert!(svc.agent_staleness(&claude_live, false).practice_stale);
    assert!(svc.agent_staleness(&claude_role, false).practice_stale);
    assert_eq!(
        store
            .get_state(&agy_ended.name, STATE_KEY_PRACTICE_VER)
            .unwrap()
            .unwrap()
            .value,
        "1"
    );

    // Claude session reloads ~/.claude/CLAUDE.md on `/compact` (`SessionStart`
    // with `source: "compact"`): plain session refreshes cleanly while role
    // session stays stale (role lives in launch `--append-system-prompt`).
    // Point CLAUDE_CONFIG_DIR at our fake home's `.claude` for the hook check.
    // Wait: `apply` wrote to `home/.claude/CLAUDE.md`; without CLAUDE_CONFIG_DIR
    // set in this process `inspect_harness_applied` uses `self.effective_home()/.claude/CLAUDE.md`!
    let compact_payload =
        br#"{"hook_event_name":"SessionStart","session_id":"c1","source":"compact"}"#;
    if std::env::var_os("CLAUDE_CONFIG_DIR").is_none() {
        let (_, r1) = svc.handle_hook("claude-live", "", "SessionStart", compact_payload);
        r1.unwrap();
        let (_, r2) = svc.handle_hook("claude-role", "", "SessionStart", compact_payload);
        r2.unwrap();
        assert!(!svc.agent_staleness(&claude_live, false).practice_stale);
        assert_eq!(svc.agent_staleness(&claude_live, false).practice_ver, 2);
        assert!(svc.agent_staleness(&claude_role, false).practice_stale);
    }
}
