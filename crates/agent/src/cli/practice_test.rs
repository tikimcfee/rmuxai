//! End-to-end CLI tests for `agent practice` subcommands.

use std::fs;
use std::path::Path;

use super::testenv::TestEnv;

fn write(base: &Path, rel: &str, body: &str) {
    let p = base.join(rel);
    if let Some(parent) = p.parent() {
        fs::create_dir_all(parent).unwrap();
    }
    fs::write(&p, body).unwrap();
}

fn seed_store(root: &Path) {
    write(
        root,
        "practice.toml",
        "schema_version = 1\nstore_id = \"cli-test\"\n",
    );
    write(
        root,
        "rules/10-core.md",
        "---\nid: 10-core\nscope: global\ntrigger: always\nharnesses: [claude, agy, shell]\npriority: 10\n---\n\n# Core\nFollow repository conventions.\n",
    );
}

#[test]
fn practice_cli_end_to_end() {
    let mut env = TestEnv::with_termd_private();
    let store_dir = env.dir.path().join("store");
    seed_store(&store_dir);

    // set-source
    let src_str = store_dir.to_string_lossy().into_owned();
    let (out, res) = env.run(&["practice", "set-source", &src_str]);
    res.unwrap();
    assert!(out.contains("store_id: cli-test"), "got: {out}");

    // check
    let (out, res) = env.run(&["practice", "check"]);
    res.unwrap();
    assert!(out.contains("is valid"), "got: {out}");

    // publish v1
    let (out, res) = env.run(&["practice", "publish"]);
    res.unwrap();
    assert!(out.contains("Published cli-test v1"), "got: {out}");

    // status --json
    let (out, res) = env.run(&["practice", "status", "--json"]);
    res.unwrap();
    let st: serde_json::Value = serde_json::from_str(&out).unwrap();
    assert_eq!(st["store_id"], "cli-test");
    assert_eq!(st["active_ver"], 1);
    assert_eq!(st["drift"], true);

    // render
    let (out, res) = env.run(&["practice", "render", "--harness", "claude"]);
    res.unwrap();
    assert!(out.contains("Follow repository conventions."), "got: {out}");

    // apply --dry-run does not mutate disk; apply unpacks Claude rules
    let fake_home = env.dir.path().join("home");
    fs::create_dir_all(fake_home.join(".claude")).unwrap();
    env.set_env("HOME", fake_home.to_string_lossy().as_ref());
    env.set_env(
        "CLAUDE_CONFIG_DIR",
        fake_home.join(".claude").to_string_lossy().as_ref(),
    );
    let (out, res) = env.run(&["practice", "apply", "--dry-run"]);
    res.unwrap();
    assert!(out.contains("Dry-run only"), "got: {out}");
    assert!(!fake_home.join(".claude/CLAUDE.md").exists());

    let (out, res) = env.run(&["practice", "apply"]);
    res.unwrap();
    assert!(out.contains("Applied cli-test v1"), "got: {out}");
    assert!(fake_home.join(".claude/CLAUDE.md").is_file());

    // status reflects disk truth after apply, and immediately detects drift if CLAUDE.md is removed.
    let (out, res) = env.run(&["practice", "status", "--json"]);
    res.unwrap();
    let st: serde_json::Value = serde_json::from_str(&out).unwrap();
    assert_eq!(st["drift"], false, "got: {out}");
    assert_eq!(st["harnesses"]["claude"], 1);

    fs::remove_file(fake_home.join(".claude/CLAUDE.md")).unwrap();
    let (out, res) = env.run(&["practice", "status", "--json"]);
    res.unwrap();
    let st: serde_json::Value = serde_json::from_str(&out).unwrap();
    assert_eq!(
        st["drift"], true,
        "deleted CLAUDE.md must show drift: {out}"
    );
    assert_eq!(st["harnesses"]["claude"], 0);

    // check rejects symlinks inside the store just like publish does.
    let outside = env.dir.path().join("outside.md");
    fs::write(&outside, "secret\n").unwrap();
    std::os::unix::fs::symlink(&outside, store_dir.join("rules/99-link.md")).unwrap();
    let (_, res) = env.run(&["practice", "check"]);
    assert!(res.is_err(), "check must reject symlink inside store");
}

#[test]
fn practice_check_all_repos_enforces_start_here_and_runs_docs_claims() {
    use agent_practice::store::{
        DocsClaimCategory, IssueSeverity, PracticeCheckReport, start_here_path_for_repo,
    };

    let mut env = TestEnv::with_termd_private();
    let store_dir = env.dir.path().join("store");
    write(
        &store_dir,
        "practice.toml",
        "schema_version = 1\nstore_id = \"cli-sweep\"\n\n[budgets]\nmax_repo_agents_md_bytes = 20000\nmax_start_here_bytes = 200\n",
    );
    write(
        &store_dir,
        "rules/10-core.md",
        "---\nid: 10-core\nscope: global\ntrigger: always\nharnesses: [claude, agy]\npriority: 10\n---\n\n# Core\nKeep concise.\n",
    );
    let src_str = store_dir.to_string_lossy().into_owned();
    let (_, res) = env.run(&["practice", "set-source", &src_str]);
    res.unwrap();

    // Seed two repos: repo_a (registered as task source) with oversized start_here.md
    // and missing `@AGENTS.md` bridge + stale path ref in AGENTS.md; repo_b (in dream scope) clean.
    let repo_a = env.dir.path().join("repo-a");
    let repo_b = env.dir.path().join("repo-b");
    write(
        &repo_a,
        "AGENTS.md",
        "# Repo A\nSee `~/stale/ref-12345.md` for details.\n",
    );
    write(&repo_a, "CLAUDE.md", "# Standalone without bridge\n");
    write(&repo_b, "AGENTS.md", "# Repo B\nAll good.\n");
    write(&repo_b, "CLAUDE.md", "@AGENTS.md\n");

    let repo_a_canon = fs::canonicalize(&repo_a).unwrap();
    let repo_b_canon = fs::canonicalize(&repo_b).unwrap();

    // Register repo_a in SQLite task_sources and repo_b in dream scope.
    let store = env.store();
    store
        .set_task_source(
            &env.ctx.cfg().host,
            "repo-a",
            &repo_a_canon.to_string_lossy(),
        )
        .unwrap();
    let (_, res) = env.run(&["dream", "scope", "add", &repo_b_canon.to_string_lossy()]);
    res.unwrap();

    // Put an oversized start_here.md for repo_a under fake CLAUDE_CONFIG_DIR/projects.
    let fake_home = env.dir.path().join("home");
    let claude_cfg = fake_home.join(".claude");
    let projects_dir = claude_cfg.join("projects");
    fs::create_dir_all(&projects_dir).unwrap();
    env.set_env("HOME", fake_home.to_string_lossy().as_ref());
    env.set_env("CLAUDE_CONFIG_DIR", claude_cfg.to_string_lossy().as_ref());
    let sh_path = start_here_path_for_repo(&projects_dir, &repo_a_canon);
    fs::create_dir_all(sh_path.parent().unwrap()).unwrap();
    fs::write(&sh_path, "x".repeat(350)).unwrap();

    let (out, res) = env.run(&["practice", "check", "--all-repos", "--docs", "--json"]);
    assert!(
        res.is_err(),
        "oversized start_here.md must fail practice check: {out}"
    );
    let report: PracticeCheckReport = serde_json::from_str(&out).unwrap();
    assert_eq!(report.repos_checked.len(), 2, "{report:?}");
    assert!(
        report
            .issues
            .iter()
            .any(|i| i.severity == IssueSeverity::Error
                && i.message.contains("max_start_here_bytes (200 B)")),
        "expected start_here.md error: {:?}",
        report.issues
    );
    assert!(
        report
            .issues
            .iter()
            .any(|i| i.severity == IssueSeverity::Warning
                && i.message
                    .contains("does not include an `@AGENTS.md` bridge")),
        "expected CLAUDE.md bridge warning: {:?}",
        report.issues
    );
    let claims = report
        .docs_claims
        .expect("--docs must populate docs_claims");
    assert!(
        claims
            .findings
            .iter()
            .any(|f| f.category == DocsClaimCategory::Path
                && f.message.contains("~/stale/ref-12345.md")),
        "expected stale path claim lead: {claims:?}"
    );
}

#[test]
fn project_memory_folder_matches_agent_dream_project_folder() {
    for p in [
        "/srv/work/my-repo",
        "/var/tmp/repo_1.2/sub dir",
        "/opt/projects/demo",
    ] {
        assert_eq!(
            agent_practice::store::project_memory_folder(Path::new(p)),
            agent_dream::start_here::project_folder(p),
            "slug drift for {p}"
        );
    }
}

#[test]
fn remote_apply_error_classification_and_dry_run_conflict_exit_consistency() {
    // Conflict refusal from remote host must NOT be misdirected as an outdated agent.
    let conflict_err = anyhow::Error::new(agent_bus::RemoteError {
        host: "leaf".into(),
        op: agent_bus::OP_PRACTICE.into(),
        msg: "practice apply refused due to 1 conflicting path(s):\n  - /srv/sandbox/.claude/CLAUDE.md"
            .into(),
        refused: false,
    });
    let msg = format!(
        "{:#}",
        super::practice::classify_remote_apply_err("leaf", conflict_err)
    );
    assert!(msg.contains("conflicting path"), "{msg}");
    assert!(
        !msg.contains("update agent") && !msg.contains("predates"),
        "conflict refusal must not misdirect to upgrade: {msg}"
    );

    // Unknown action / older peer error SHOULD explain missing remote apply support.
    let old_peer_err = anyhow::Error::new(agent_bus::RemoteError {
        host: "leaf".into(),
        op: agent_bus::OP_PRACTICE.into(),
        msg: "unknown variant `apply`, expected one of `meta`, `bundle`, `status`".into(),
        refused: false,
    });
    let old_msg = format!(
        "{:#}",
        super::practice::classify_remote_apply_err("leaf", old_peer_err)
    );
    assert!(
        old_msg.contains("does not support remote practice apply"),
        "{old_msg}"
    );

    // Single-host `--dry-run` with an unmanaged conflict must exit non-zero
    // (consistent with `--fleet --dry-run`), and `--fleet --force` must be refused.
    let mut env = TestEnv::with_termd_private();
    let store_dir = env.dir.path().join("store");
    seed_store(&store_dir);
    let src_str = store_dir.to_string_lossy().into_owned();
    env.run(&["practice", "set-source", &src_str]).1.unwrap();
    env.run(&["practice", "publish"]).1.unwrap();

    let fake_home = env.dir.path().join("home");
    fs::create_dir_all(fake_home.join(".claude")).unwrap();
    fs::write(
        fake_home.join(".claude/CLAUDE.md"),
        "# unmanaged user file\n",
    )
    .unwrap();
    env.set_env("HOME", fake_home.to_string_lossy().as_ref());
    env.set_env(
        "CLAUDE_CONFIG_DIR",
        fake_home.join(".claude").to_string_lossy().as_ref(),
    );

    let (dry_out, dry_res) = env.run(&["practice", "apply", "--dry-run", "--json"]);
    assert!(
        dry_res.is_err(),
        "single-host --dry-run must exit non-zero on unmanaged conflict: {dry_out}"
    );
    let dry_rep: agent_bus::PracticeApplyResponse = serde_json::from_str(&dry_out).unwrap();
    assert!(!dry_rep.conflicts.is_empty());

    let (_, fleet_force_res) = env.run(&["practice", "apply", "--fleet", "--force"]);
    assert!(
        fleet_force_res.is_err(),
        "--fleet --force must be refused up front"
    );
}

#[test]
fn practice_apply_refreshes_live_agy_session_but_dry_run_does_not() {
    let mut env = TestEnv::with_termd_private();
    let store_dir = env.dir.path().join("store");
    seed_store(&store_dir);

    let fake_home = env.dir.path().join("home");
    fs::create_dir_all(fake_home.join(".gemini/config")).unwrap();
    env.set_env("HOME", fake_home.to_string_lossy().as_ref());
    env.set_env(
        "CLAUDE_CONFIG_DIR",
        fake_home.join(".claude").to_string_lossy().as_ref(),
    );

    let src_str = store_dir.to_string_lossy().into_owned();
    env.run(&["practice", "set-source", &src_str]).1.unwrap();
    env.run(&["practice", "publish"]).1.unwrap();
    env.run(&["practice", "apply"]).1.unwrap();

    // Create a live terminal session + `agy` agent spawned at v1 (no role, no inline rules).
    env.ctx
        .termd()
        .unwrap()
        .create_session("rpc-cli-agy-lead", &Default::default())
        .unwrap();
    {
        let store = env.store();
        store
            .create_agent(&agent_store::Agent {
                name: "agy-lead".into(),
                session_name: "rpc-cli-agy-lead".into(),
                backend: "agy".into(),
                namespace: env.cfg.termd_namespace.clone(),
                created_at: agent_store::Time::now(),
                ..Default::default()
            })
            .unwrap();
        store
            .set_state(&agent_store::StateEntry {
                agent_name: "agy-lead".into(),
                key: agent_service::STATE_KEY_PRACTICE_VER.into(),
                value: "1".into(),
                updated_at: agent_store::Time::now(),
            })
            .unwrap();
        store
            .set_state(&agent_store::StateEntry {
                agent_name: "agy-lead".into(),
                key: agent_service::STATE_KEY_STATUS.into(),
                value: "idle".into(),
                updated_at: agent_store::Time::now(),
            })
            .unwrap();
    }

    // Publish v2 -> `agy-lead` shows up as stale.
    write(
        &store_dir,
        "rules/10-core.md",
        "---\nid: 10-core\nscope: global\ntrigger: always\nharnesses: [claude, agy, shell]\npriority: 10\n---\n\n# Core\nFollow repository conventions v2.\n",
    );
    env.run(&["practice", "publish"]).1.unwrap();
    let (st_out, res) = env.run(&["practice", "status", "--json"]);
    res.unwrap();
    let st: serde_json::Value = serde_json::from_str(&st_out).unwrap();
    assert_eq!(st["stale_agents"].as_array().unwrap().len(), 1, "{st_out}");

    // `--dry-run` must NOT refresh live sessions.
    env.run(&["practice", "apply", "--dry-run"]).1.unwrap();
    assert_eq!(
        env.store()
            .get_state("agy-lead", agent_service::STATE_KEY_PRACTICE_VER)
            .unwrap()
            .unwrap()
            .value,
        "1"
    );

    // Real `agent practice apply` refreshes `agy-lead` to v2, clearing stale_agents!
    env.run(&["practice", "apply"]).1.unwrap();
    assert_eq!(
        env.store()
            .get_state("agy-lead", agent_service::STATE_KEY_PRACTICE_VER)
            .unwrap()
            .unwrap()
            .value,
        "2"
    );
    let (st_out2, res2) = env.run(&["practice", "status", "--json"]);
    res2.unwrap();
    let st2: serde_json::Value = serde_json::from_str(&st_out2).unwrap();
    assert!(
        st2["stale_agents"].as_array().unwrap().is_empty(),
        "expected live agy session cleared from stale_agents after apply: {st_out2}"
    );
}
