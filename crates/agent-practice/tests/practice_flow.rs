use std::fs;
use std::path::Path;
use std::process::Command;

use agent_practice::materialize::{
    ApplyOptions, PlanAction, execute_apply, git_exclude_for_target, is_harness_applied_at,
    plan_apply,
};
use agent_practice::render::{RenderOptions, render_always_on, render_bundle};
use agent_practice::snapshot::{export_active_bundle, install_bundle, load_active, publish};
use agent_practice::store::{IssueSeverity, PracticeStore, check_repo};
use tempfile::TempDir;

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
        r#"schema_version = 1
store_id = "test-fleet"

[budgets]
max_always_on_bytes = 20000
max_repo_agents_md_bytes = 20000
max_start_here_bytes = 4500

[harnesses.agy]
plugin_name = "rmuxai-practice"
"#,
    );
    write(
        root,
        "rules/10-core.md",
        r#"---
id: 10-core
title: Core
scope: global
trigger: always
harnesses: [claude, agy, aider, shell]
priority: 10
summary: Core standing rules.
---

# Core
Follow repository conventions.
"#,
    );
    write(
        root,
        "rules/50-host-hub.md",
        r#"---
id: 50-host-hub
title: Hub Host
scope: host:hub
trigger: always
harnesses: [claude, agy]
priority: 50
summary: Hub host rules.
---

# Hub
Use host-local build directories.
"#,
    );
    write(
        root,
        "hooks/policies.toml",
        r#"schema_version = 1

[policies.stop-by-pid]
enabled = true
action = "deny"
harnesses = ["claude", "agy"]
kind = "shell_guard"
reason = "Use kill <pid>."
"#,
    );
    write(
        root,
        "skills/sample-skill/SKILL.md",
        r#"---
name: sample-skill
description: Example review procedure.
---

# Sample Skill
Check changed files carefully.
"#,
    );
    write(
        root,
        "roles/reader.md",
        r#"---
name: reader
description: Read-only researcher.
---

Read and report only.
"#,
    );
    write(
        root,
        "profiles/fast.toml",
        r#"schema_version = 1
name = "fast"
description = "Fast profile."
harnesses = ["claude"]
"#,
    );
    write(
        root,
        "INDEX.md",
        r#"# Index
- rules/10-core.md
- rules/50-host-hub.md
- skills/sample-skill/SKILL.md
- roles/reader.md
- profiles/fast.toml
- stop-by-pid
"#,
    );
}

#[test]
fn validate_publish_bundle_and_downgrade_rejection() {
    let tmp = TempDir::new().unwrap();
    let src = tmp.path().join("store");
    let data = tmp.path().join("data");
    seed_store(&src);

    let store = PracticeStore::load(&src).unwrap();
    let issues = store.validate();
    assert!(issues.is_empty(), "unexpected issues: {issues:?}");

    // Render filters by host.
    let hub = render_always_on(&store, "hub", "claude", None);
    assert_eq!(hub.rule_ids, vec!["10-core", "50-host-hub"]);
    let laptop = render_always_on(&store, "laptop", "claude", None);
    assert_eq!(laptop.rule_ids, vec!["10-core"]);

    // First publish -> v1.
    let p1 = publish(&src, &data, false).unwrap();
    assert!(p1.changed);
    assert_eq!(p1.meta.practice_ver, 1);

    // Repeat publish without changes -> unchanged v1.
    let p1_again = publish(&src, &data, false).unwrap();
    assert!(!p1_again.changed);
    assert_eq!(p1_again.meta.practice_ver, 1);

    // Modify rule -> publishes v2.
    write(
        &src,
        "rules/10-core.md",
        r#"---
id: 10-core
title: Core
scope: global
trigger: always
harnesses: [claude, agy, aider, shell]
priority: 10
summary: Core standing rules v2.
---

# Core
Follow repository conventions (v2).
"#,
    );
    let p2 = publish(&src, &data, false).unwrap();
    assert!(p2.changed);
    assert_eq!(p2.meta.practice_ver, 2);

    // Install exported bundle onto a leaf host, then confirm downgrade & tamper are rejected.
    let bundle_v2 = export_active_bundle(&data).unwrap().unwrap();
    let leaf_data = tmp.path().join("leaf");
    install_bundle(&leaf_data, &bundle_v2).unwrap();
    let active_leaf = load_active(&leaf_data).unwrap().unwrap();
    assert_eq!(active_leaf.meta.practice_ver, 2);

    let mut downgrade = bundle_v2.clone();
    downgrade.meta.practice_ver = 1;
    assert!(install_bundle(&leaf_data, &downgrade).is_err());

    let mut tampered = bundle_v2.clone();
    tampered.meta.practice_ver = 3;
    tampered
        .files
        .insert("rules/10-core.md".into(), b"evil".to_vec());
    assert!(install_bundle(&leaf_data, &tampered).is_err());

    // M5: Same version with different content hash must be rejected, never silently activate old content.
    let mut same_ver_conflict = bundle_v2.clone();
    same_ver_conflict.files.insert(
        "rules/10-core.md".into(),
        b"---\nid: 10-core\nscope: global\ntrigger: always\n---\nChanged\n".to_vec(),
    );
    same_ver_conflict.meta.content_sha256 =
        agent_practice::snapshot::compute_bundle_sha256(&same_ver_conflict.files);
    assert!(
        install_bundle(&leaf_data, &same_ver_conflict).is_err(),
        "same-version different-content bundle must fail"
    );

    // M5 + Stage 3 M1: A bundle from a different store_id is refused by default,
    // and activates cleanly only with explicit `allow_store_switch = true`.
    let other_src = tmp.path().join("other-store");
    let other_data = tmp.path().join("other-data");
    seed_store(&other_src);
    write(
        &other_src,
        "practice.toml",
        "schema_version = 1\nstore_id = \"other-fleet\"\n",
    );
    publish(&other_src, &other_data, false).unwrap();
    let other_v1 = export_active_bundle(&other_data).unwrap().unwrap();
    let other_v2 = {
        let mut b = other_v1;
        b.meta.practice_ver = 2;
        b
    };
    let switch_err = install_bundle(&leaf_data, &other_v2).unwrap_err();
    assert!(
        format!("{switch_err:#}").contains("--switch-store"),
        "expected store-switch refusal, got: {switch_err:#}"
    );
    agent_practice::snapshot::install_bundle_with_options(&leaf_data, &other_v2, true).unwrap();
    let switched = load_active(&leaf_data).unwrap().unwrap();
    assert_eq!(switched.meta.store_id, "other-fleet");
    assert_eq!(switched.meta.content_sha256, other_v2.meta.content_sha256);
}

#[test]
fn validate_rejects_traversal_reserved_skill_unknown_policy_and_stale_index() {
    let tmp = TempDir::new().unwrap();
    let src = tmp.path().join("store");
    seed_store(&src);

    // M6: Traversal in role name is rejected by validate().
    write(
        &src,
        "roles/bad.md",
        "---\nname: ../../escaped\ndescription: bad\n---\nNope.\n",
    );
    write(
        &src,
        "skills/agent/SKILL.md",
        "---\nname: agent\ndescription: reserved\n---\nNope.\n",
    );
    write(
        &src,
        "hooks/policies.toml",
        "schema_version = 1\n\n[policies.stop-by-pids]\nenabled = true\naction = \"deny\"\nharnesses = [\"claude\"]\n",
    );
    write(
        &src,
        "INDEX.md",
        "# Index\n- rules/10-core.md\n- rules/50-host-hub.md\n- rules/99-ghost.md\n- skills/sample-skill/SKILL.md\n- skills/agent/SKILL.md\n- roles/reader.md\n- roles/bad.md\n- profiles/fast.toml\n- stop-by-pids\n",
    );
    let store = PracticeStore::load(&src).unwrap();
    let issues = store.validate();
    assert!(
        issues
            .iter()
            .any(|i| i.message.contains("invalid role name")),
        "expected role traversal error: {issues:?}"
    );
    assert!(
        issues.iter().any(|i| i.message.contains("reserved")),
        "expected reserved agent skill error: {issues:?}"
    );
    assert!(
        issues
            .iter()
            .any(|i| i.message.contains("unknown hook policy")),
        "expected unknown policy id error: {issues:?}"
    );
    assert!(
        issues.iter().any(|i| i.message.contains("99-ghost.md")),
        "expected reverse INDEX.md error: {issues:?}"
    );

    // M6: Traversal in practice.toml defaults.* is rejected at load time.
    let bad_src = tmp.path().join("bad-defaults");
    seed_store(&bad_src);
    write(
        &bad_src,
        "practice.toml",
        "schema_version = 1\nstore_id = \"bad\"\n\n[defaults]\nrules_dir = \"../outside\"\n",
    );
    assert!(PracticeStore::load(&bad_src).is_err());

    // Overrides actually suppress the overridden rule for the matching host.
    let ov_src = tmp.path().join("override-store");
    seed_store(&ov_src);
    write(
        &ov_src,
        "rules/50-host-hub.md",
        "---\nid: 50-host-hub\nscope: host:hub\ntrigger: always\nharnesses: [claude]\npriority: 50\noverrides: [10-core]\n---\nHub replaces core.\n",
    );
    let ov_store = PracticeStore::load(&ov_src).unwrap();
    let rendered_hub = render_always_on(&ov_store, "hub", "claude", None);
    assert_eq!(rendered_hub.rule_ids, vec!["50-host-hub"]);
    let rendered_other = render_always_on(&ov_store, "other", "claude", None);
    assert_eq!(rendered_other.rule_ids, vec!["10-core"]);
}

#[test]
fn validate_catches_missing_index_and_budget_overflow() {
    let tmp = TempDir::new().unwrap();
    let src = tmp.path().join("store");
    seed_store(&src);
    write(&src, "INDEX.md", "# Index\n- rules/10-core.md\n");
    let store = PracticeStore::load(&src).unwrap();
    let issues = store.validate();
    assert!(
        issues
            .iter()
            .any(|i| i.severity == IssueSeverity::Error && i.message.contains("50-host-hub.md"))
    );

    // Budget overflow check.
    write(
        &src,
        "rules/10-core.md",
        &format!(
            "---\nid: 10-core\nscope: global\ntrigger: always\n---\n{}\n",
            "x".repeat(25_000)
        ),
    );
    let store = PracticeStore::load(&src).unwrap();
    let issues = store.validate();
    assert!(
        issues.iter().any(
            |i| i.severity == IssueSeverity::Error && i.message.contains("max_always_on_bytes")
        )
    );
}

#[test]
fn materialize_blocks_unmanaged_then_adopts_and_prunes_removed_skills() {
    let tmp = TempDir::new().unwrap();
    let src = tmp.path().join("store");
    let data = tmp.path().join("data");
    let home = tmp.path().join("home");
    seed_store(&src);
    publish(&src, &data, false).unwrap();

    // Pre-existing unmanaged CLAUDE.md and an existing real skill directory (M4)
    // must block unless --adopt-existing.
    write(&home, ".claude/CLAUDE.md", "# Existing personal file\n");
    write(
        &home,
        ".claude/skills/sample-skill/SKILL.md",
        "# Existing real skill dir\n",
    );
    fs::create_dir_all(home.join(".gemini/config")).unwrap();

    let active = load_active(&data).unwrap().unwrap();
    let mut opts = ApplyOptions {
        host: "hub".into(),
        home: home.clone(),
        claude_config_dir: None,
        agent_binary: "/usr/local/bin/agent".into(),
        agent_skill_markdown: Some(
            "---\nname: agent\ndescription: Agent skill\n---\n# Agent\n".into(),
        ),
        harnesses: vec!["claude".into(), "agy".into(), "aider".into()],
        repo_dir: None,
        include_global: false,
        adopt_existing: false,
        force: false,
    };

    let plan = plan_apply(&active, &data, &opts).unwrap();
    assert!(plan.has_blocked());
    assert!(execute_apply(&active, &data, &opts).is_err());

    // Adopt existing -> succeeds, backs up both the file and real directory,
    // and writes Claude + agy plugin + aider conventions.
    opts.adopt_existing = true;
    let applied = execute_apply(&active, &data, &opts).unwrap();
    assert!(!applied.has_blocked());
    assert_eq!(
        applied.backups.len(),
        2,
        "expected backups for CLAUDE.md and sample-skill dir: {:?}",
        applied.backups
    );
    for rec in &applied.backups {
        assert!(
            Path::new(&rec.backup).exists(),
            "backup missing: {}",
            rec.backup
        );
    }
    assert!(is_harness_applied_at(&data, "claude", &active, &home, None));
    assert!(is_harness_applied_at(&data, "agy", &active, &home, None));
    // M8: Different home/config dir or deleted disk file must report NOT applied.
    assert!(!is_harness_applied_at(
        &data,
        "claude",
        &active,
        &home,
        Some(&tmp.path().join("other-claude-dir"))
    ));
    assert!(home.join(".claude/CLAUDE.md").is_file());
    assert!(
        fs::symlink_metadata(home.join(".claude/skills/sample-skill"))
            .unwrap()
            .file_type()
            .is_symlink()
    );
    assert!(home.join(".claude/skills/sample-skill/SKILL.md").is_file());
    assert!(home.join(".claude/agents/reader.md").is_file());
    assert!(
        home.join(".gemini/config/plugins/rmuxai-practice/plugin.json")
            .is_file()
    );
    assert!(
        home.join(".gemini/config/plugins/rmuxai-practice/rules/AGENTS.md")
            .is_file()
    );
    assert!(
        home.join(".gemini/config/plugins/rmuxai-practice/hooks.json")
            .is_file()
    );
    assert!(
        home.join(".gemini/config/plugins/rmuxai-practice/skills/sample-skill/SKILL.md")
            .is_file()
    );

    // Re-running plan is idempotent (0 mutations).
    opts.adopt_existing = false;
    let plan2 = plan_apply(&active, &data, &opts).unwrap();
    assert_eq!(plan2.mutation_count(), 0);

    // Remove skill from store -> publish v2 -> apply with unfiltered harnesses prunes stale links.
    fs::remove_dir_all(src.join("skills/sample-skill")).unwrap();
    write(
        &src,
        "INDEX.md",
        "# Index\n- rules/10-core.md\n- rules/50-host-hub.md\n- roles/reader.md\n- profiles/fast.toml\n- stop-by-pid\n",
    );
    publish(&src, &data, false).unwrap();
    let active2 = load_active(&data).unwrap().unwrap();
    assert_eq!(active2.meta.practice_ver, 2);
    opts.harnesses.clear(); // full apply triggers pruning
    let plan3 = execute_apply(&active2, &data, &opts).unwrap();
    assert!(
        plan3.actions.iter().any(
            |a| matches!(a, PlanAction::PruneSymlink { path, .. } if path.contains("sample-skill"))
        ),
        "expected stale skill symlink prune, got: {:?}",
        plan3.actions
    );
    assert!(fs::symlink_metadata(home.join(".claude/skills/sample-skill")).is_err());
}

#[test]
fn repo_check_and_skill_bridge_with_git_exclude() {
    let tmp = TempDir::new().unwrap();
    let src = tmp.path().join("store");
    let data = tmp.path().join("data");
    let home = tmp.path().join("home");
    let repo = tmp.path().join("repo");
    seed_store(&src);
    publish(&src, &data, false).unwrap();

    fs::create_dir_all(&repo).unwrap();
    let status = Command::new("git")
        .args(["-C", &repo.to_string_lossy(), "init", "-q"])
        .status()
        .unwrap();
    assert!(status.success());

    write(&repo, "CLAUDE.md", "# Legacy Claude-only repo\n");
    write(
        &repo,
        ".agents/skills/my-skill/SKILL.md",
        "---\nname: my-skill\ndescription: Repo skill\n---\n# My Skill\n",
    );

    let manifest = PracticeStore::load(&src).unwrap().manifest;
    let repo_issues = check_repo(&repo, &manifest).issues;
    assert!(
        repo_issues
            .iter()
            .any(|i| i.message.contains("CLAUDE.md without AGENTS.md"))
    );
    assert!(repo_issues.iter().any(|i| i.message.contains("my-skill")));

    let active = load_active(&data).unwrap().unwrap();
    fs::create_dir_all(home.join(".gemini/config")).unwrap();
    let opts = ApplyOptions {
        host: "hub".into(),
        home: home.clone(),
        claude_config_dir: None,
        agent_binary: "/usr/local/bin/agent".into(),
        agent_skill_markdown: None,
        harnesses: vec!["aider".into()],
        repo_dir: Some(repo.clone()),
        include_global: false,
        adopt_existing: true,
        force: false,
    };
    execute_apply(&active, &data, &opts).unwrap();
    assert!(repo.join(".claude/skills/my-skill/SKILL.md").is_file());
    let exclude = fs::read_to_string(repo.join(".git/info/exclude")).unwrap();
    assert!(
        exclude.contains("/.claude/skills/my-skill"),
        "exclude was: {exclude}"
    );

    // M3: A subsequent global apply (without --repo) must NOT prune repo skill bridges.
    let global_opts = ApplyOptions {
        host: "hub".into(),
        home,
        claude_config_dir: None,
        agent_binary: "/usr/local/bin/agent".into(),
        agent_skill_markdown: None,
        harnesses: Vec::new(),
        repo_dir: None,
        include_global: false,
        adopt_existing: true,
        force: false,
    };
    let global_plan = execute_apply(&active, &data, &global_opts).unwrap();
    assert!(
        !global_plan.actions.iter().any(
            |a| matches!(a, PlanAction::PruneSymlink { path, .. } if path.contains("my-skill"))
        ),
        "global apply must not prune repo bridge: {:?}",
        global_plan.actions
    );
    assert!(repo.join(".claude/skills/my-skill/SKILL.md").is_file());

    // Render bundle includes role + repo rules + skills list for aider/markdown.
    let bundle = render_bundle(
        &active.store,
        Some(&active.meta),
        &RenderOptions {
            host: "hub".into(),
            harness: "aider".into(),
            role: "reader".into(),
            repo_dir: Some(repo),
        },
    );
    assert!(bundle.contains("## Role: reader"));
    assert!(bundle.contains("Legacy Claude-only repo"));
    assert!(bundle.contains("## Available Skills"));
}

#[test]
fn places_multi_scope_worktree_apply_and_legacy_plugin_replacement() {
    let tmp = TempDir::new().unwrap();
    let src = tmp.path().join("store");
    let data = tmp.path().join("data");
    let home = tmp.path().join("home");

    write(
        &src,
        "practice.toml",
        r#"schema_version = 1
store_id = "scoped-store"

[harnesses.agy]
plugin_name = "rmuxai-practice"
replaces_plugins = ["legacy-local"]

[places.core-stack]
repos = ["alpha-core", "beta-ui"]
"#,
    );
    write(
        &src,
        "rules/10-core.md",
        "---\nid: 10-core\nscope: global\ntrigger: always\nharnesses: [claude, agy]\npriority: 10\n---\n\n# Global\nAlways-on global rule.\n",
    );
    write(
        &src,
        "places/core-stack.md",
        "---\nid: place-core-stack\nscope: place:core-stack\ntrigger: always\nharnesses: [claude, agy]\npriority: 40\n---\n\n# Core Stack\nEvent-driven stack invariant.\n",
    );
    write(
        &src,
        "places/repo-alpha.md",
        "---\nid: repo-alpha\nscope: [repo:alpha-core, host:edge]\ntrigger: always\nharnesses: [claude, agy]\npriority: 50\n---\n\n# Alpha Only\nAlpha-specific invariant.\n",
    );
    write(
        &src,
        "skills/global-skill/SKILL.md",
        "---\nname: global-skill\ndescription: Always materialized globally.\n---\n# Global Skill\n",
    );
    write(
        &src,
        "skills/stack-skill/SKILL.md",
        "---\nname: stack-skill\ndescription: Scoped to core-stack repos.\nscope: place:core-stack\n---\n# Stack Skill\n",
    );
    write(
        &src,
        "INDEX.md",
        "# Index\n- rules/10-core.md\n- places/core-stack.md\n- places/repo-alpha.md\n- skills/global-skill/SKILL.md\n- skills/stack-skill/SKILL.md\n",
    );

    let store = PracticeStore::load(&src).unwrap();
    let issues = store.validate();
    assert!(issues.is_empty(), "unexpected issues: {issues:?}");

    // Unknown place fails validation.
    let bad = tmp.path().join("bad-store");
    write(
        &bad,
        "practice.toml",
        "schema_version = 1\nstore_id = \"bad\"\n",
    );
    write(
        &bad,
        "places/ghost.md",
        "---\nid: ghost\nscope: place:nonexistent\ntrigger: always\nharnesses: [claude]\n---\nBody\n",
    );
    write(&bad, "INDEX.md", "# Index\n- places/ghost.md\n");
    let bad_store = PracticeStore::load(&bad).unwrap();
    assert!(
        bad_store
            .validate()
            .iter()
            .any(|i| i.message.contains("unknown place")),
        "expected unknown place error"
    );

    publish(&src, &data, false).unwrap();
    let active = load_active(&data).unwrap().unwrap();

    // Create main repo `alpha-core` + linked worktree with unrelated name `scratch-wt-42`.
    let main_repo = tmp.path().join("alpha-core");
    fs::create_dir_all(&main_repo).unwrap();
    for args in [
        vec!["init", "-q"],
        vec!["config", "user.email", "test"],
        vec!["config", "user.name", "Test"],
        vec![
            "remote",
            "add",
            "origin",
            "https://example.invalid/org/alpha-core.git",
        ],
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
    write(&main_repo, "README.md", "alpha\n");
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
    let wt = tmp.path().join("scratch-wt-42");
    assert!(
        Command::new("git")
            .args([
                "worktree",
                "add",
                "-q",
                "-b",
                "wt-branch",
                &wt.to_string_lossy()
            ])
            .current_dir(&main_repo)
            .status()
            .unwrap()
            .success()
    );

    // Seed a legacy agy plugin that `replaces_plugins` must refuse without `--adopt-existing`.
    write(
        &home,
        ".gemini/config/plugins/legacy-local/plugin.json",
        "{\"name\":\"legacy-local\"}\n",
    );
    write(
        &home,
        ".gemini/config/plugins/legacy-local/rules/AGENTS.md",
        "# Legacy duplicate\n",
    );
    fs::create_dir_all(home.join(".claude")).unwrap();

    let mut opts = ApplyOptions {
        host: "hub".into(),
        home: home.clone(),
        claude_config_dir: None,
        agent_binary: "/usr/local/bin/agent".into(),
        agent_skill_markdown: None,
        harnesses: vec!["claude".into(), "agy".into()],
        repo_dir: Some(wt.clone()),
        include_global: true,
        adopt_existing: false,
        force: false,
    };
    let blocked = plan_apply(&active, &data, &opts).unwrap();
    assert!(
        blocked
            .actions
            .iter()
            .any(|a| matches!(a, PlanAction::Blocked { path, reason } if path.contains("legacy-local") && reason.contains("duplicate"))),
        "expected legacy plugin block, got: {:?}",
        blocked.actions
    );

    // Adopting backs up and removes legacy-local, materializes global skills only globally,
    // and materializes repo/place overlay + scoped skill into the linked worktree git-excluded.
    opts.adopt_existing = true;
    let applied = execute_apply(&active, &data, &opts).unwrap();
    assert!(!home.join(".gemini/config/plugins/legacy-local").exists());
    assert!(
        applied.backups.iter().any(
            |b| b.original.contains("legacy-local") && std::path::Path::new(&b.backup).is_dir()
        ),
        "expected recursive backup of legacy plugin: {:?}",
        applied.backups
    );

    // Global skills only (not stack-skill).
    assert!(home.join(".claude/skills/global-skill/SKILL.md").is_file());
    assert!(!home.join(".claude/skills/stack-skill").exists());
    assert!(
        home.join(".gemini/config/plugins/rmuxai-practice/skills/global-skill/SKILL.md")
            .is_file()
    );
    assert!(
        !home
            .join(".gemini/config/plugins/rmuxai-practice/skills/stack-skill")
            .exists()
    );

    // Worktree repo overlays materialized for both claude and agy!
    let claude_overlay =
        fs::read_to_string(wt.join(".claude/rules/99-rmuxai-practice.md")).unwrap();
    assert!(claude_overlay.contains("Event-driven stack invariant."));
    assert!(claude_overlay.contains("Alpha-specific invariant."));
    assert!(!claude_overlay.contains("Always-on global rule."));
    assert!(wt.join(".claude/skills/stack-skill/SKILL.md").is_file());

    let agy_overlay =
        fs::read_to_string(wt.join(".agents/plugins/rmuxai-practice-repo/rules/AGENTS.md"))
            .unwrap();
    assert!(agy_overlay.contains("Event-driven stack invariant."));
    assert!(agy_overlay.contains("Alpha-specific invariant."));
    assert!(
        wt.join(".agents/plugins/rmuxai-practice-repo/plugin.json")
            .is_file()
    );
    assert!(
        wt.join(".agents/plugins/rmuxai-practice-repo/skills/stack-skill/SKILL.md")
            .is_file()
    );
    assert!(agent_practice::materialize::is_repo_overlay_applied_at(
        "claude", &active, &wt
    ));
    assert!(agent_practice::materialize::is_repo_overlay_applied_at(
        "agy", &active, &wt
    ));

    // Worktree `git status --porcelain` MUST be completely clean (all overlays excluded).
    let st_out = Command::new("git")
        .args(["status", "--porcelain"])
        .current_dir(&wt)
        .output()
        .unwrap();
    assert!(st_out.status.success());
    assert!(
        st_out.stdout.is_empty(),
        "git status inside worktree was dirty: {}",
        String::from_utf8_lossy(&st_out.stdout)
    );

    // C2: check_repo recognizes agy's repo plugin skills alongside .claude/skills (zero false warnings).
    let repo_issues = check_repo(&wt, &PracticeStore::load(&src).unwrap().manifest).issues;
    assert!(
        !repo_issues
            .iter()
            .any(|i| i.message.contains("stack-skill")),
        "check_repo must not warn about scoped skill materialized by apply --repo: {repo_issues:?}"
    );

    // S6: An unmanaged global skill shadowing a repo-scoped skill is blocked without --adopt-existing
    // and backed up + removed with --adopt-existing.
    write(
        &home,
        ".claude/skills/stack-skill/SKILL.md",
        "# stale global copy\n",
    );
    let mut s6_opts = opts.clone();
    s6_opts.repo_dir = None;
    s6_opts.adopt_existing = false;
    let s6_blocked = plan_apply(&active, &data, &s6_opts).unwrap();
    assert!(
        s6_blocked
            .actions
            .iter()
            .any(|a| matches!(a, PlanAction::Blocked { path, reason } if path.contains("stack-skill") && reason.contains("shadows"))),
        "expected unmanaged global shadow skill block: {:?}",
        s6_blocked.actions
    );
    s6_opts.adopt_existing = true;
    let s6_applied = execute_apply(&active, &data, &s6_opts).unwrap();
    assert!(!home.join(".claude/skills/stack-skill").exists());
    assert!(
        s6_applied
            .backups
            .iter()
            .any(|b| b.original.contains("stack-skill"))
    );

    // Multi-scope dedup: on host `edge`, `repo-alpha` is already in always_on,
    // so `render_repo_overlay` must NOT duplicate it.
    let edge_always = render_always_on(&active.store, "edge", "claude", Some(&active.meta));
    assert!(edge_always.markdown.contains("Alpha-specific invariant."));
    let edge_overlay = agent_practice::render::render_repo_overlay(
        &active.store,
        "edge",
        "claude",
        &wt,
        Some(&active.meta),
    );
    assert!(
        edge_overlay
            .markdown
            .contains("Event-driven stack invariant.")
    );
    assert!(!edge_overlay.markdown.contains("Alpha-specific invariant."));
}

#[test]
fn guard_warn_and_ask_emit_structured_outputs_and_deny_wins() {
    use agent_practice::guard::evaluate_pre_tool_use_with_policies;
    use agent_practice::store::{HookPoliciesFile, HookPolicy};

    let mut policies = HookPoliciesFile::default();
    policies.policies.insert(
        "no-bare-pip-venv".into(),
        HookPolicy {
            enabled: true,
            action: "warn".into(),
            harnesses: vec!["claude".into(), "agy".into()],
            kind: "shell-command-guard".into(),
            rule_ref: "30-fleet".into(),
            summary: "Prefer uv".into(),
            reason: "Use uv instead of bare pip.".into(),
        },
    );
    policies.policies.insert(
        "stop-by-pid".into(),
        HookPolicy {
            enabled: true,
            action: "deny".into(),
            harnesses: vec!["claude".into(), "agy".into()],
            kind: "shell-command-guard".into(),
            rule_ref: "30-fleet".into(),
            summary: "Kill by pid".into(),
            reason: "Use kill <pid>.".into(),
        },
    );

    // Warn on Claude emits systemMessage + additionalContext WITHOUT permissionDecision
    // (C1: never auto-approves the command or chained commands).
    let claude_pip = br#"{"tool_name":"Bash","tool_input":{"command":"pip install requests"}}"#;
    let out = evaluate_pre_tool_use_with_policies(&policies, "claude", claude_pip).unwrap();
    let v: serde_json::Value = serde_json::from_slice(&out).unwrap();
    assert!(
        v["hookSpecificOutput"].get("permissionDecision").is_none(),
        "warn must not set permissionDecision=allow: {v}"
    );
    assert!(
        v["systemMessage"]
            .as_str()
            .unwrap()
            .contains("Use uv instead of bare pip.")
    );
    assert!(
        v["hookSpecificOutput"]["additionalContext"]
            .as_str()
            .unwrap()
            .contains("Use uv instead of bare pip.")
    );

    // Warn on agy never emits an approving decision JSON (returns output=None, action=Warn).
    let agy_pip =
        br#"{"toolCall":{"name":"run_command","args":{"CommandLine":"\"pip install requests\""}}}"#;
    let dec = agent_practice::guard::evaluate_pre_tool_use_decision_with_policies(
        &policies, "agy", agy_pip,
    )
    .unwrap();
    assert_eq!(dec.action, agent_practice::guard::GuardAction::Warn);
    assert!(dec.output.is_none(), "agy warn must not emit allow JSON");
    assert!(evaluate_pre_tool_use_with_policies(&policies, "agy", agy_pip).is_none());

    // Deny still beats warn when both match in the same command.
    let both =
        br#"{"tool_name":"Bash","tool_input":{"command":"pip install foo && pkill -f bar"}}"#;
    let out = evaluate_pre_tool_use_with_policies(&policies, "claude", both).unwrap();
    let v: serde_json::Value = serde_json::from_slice(&out).unwrap();
    assert_eq!(v["hookSpecificOutput"]["permissionDecision"], "deny");

    // Ask action emits decision=ask for both harnesses.
    policies
        .policies
        .get_mut("no-bare-pip-venv")
        .unwrap()
        .action = "ask".into();
    let out = evaluate_pre_tool_use_with_policies(&policies, "agy", agy_pip).unwrap();
    let v: serde_json::Value = serde_json::from_slice(&out).unwrap();
    assert_eq!(v["decision"], "ask");
}

#[test]
fn apply_repo_only_leaves_global_paths_and_manifest_untouched() {
    let tmp = TempDir::new().unwrap();
    let src = tmp.path().join("store");
    let data = tmp.path().join("data");
    let home = tmp.path().join("home");

    write(
        &src,
        "practice.toml",
        r#"schema_version = 1
store_id = "repo-only-store"

[harnesses.agy]
plugin_name = "rmuxai-practice"
replaces_plugins = ["legacy-local"]

[places.ui-stack]
repos = ["widget-app"]
"#,
    );
    write(
        &src,
        "rules/10-core.md",
        "---\nid: 10-core\nscope: global\ntrigger: always\nharnesses: [claude, agy, aider]\npriority: 10\n---\n\n# Global Rule v1\n",
    );
    write(
        &src,
        "places/ui-stack.md",
        "---\nid: place-ui-stack\nscope: place:ui-stack\ntrigger: always\nharnesses: [claude, agy]\npriority: 40\n---\n\n# UI Stack Overlay v1\n",
    );
    write(
        &src,
        "skills/global-skill/SKILL.md",
        "---\nname: global-skill\ndescription: Global skill\nscope: global\n---\n# Global\n",
    );
    write(
        &src,
        "skills/ui-skill/SKILL.md",
        "---\nname: ui-skill\ndescription: UI skill\nscope: place:ui-stack\n---\n# UI\n",
    );
    write(
        &src,
        "roles/reviewer.md",
        "---\nname: reviewer\ndescription: Reviewer\n---\n# Reviewer\n",
    );
    write(
        &src,
        "INDEX.md",
        "# Index\n- rules/10-core.md\n- places/ui-stack.md\n- skills/global-skill/SKILL.md\n- skills/ui-skill/SKILL.md\n- roles/reviewer.md\n",
    );

    publish(&src, &data, false).unwrap();

    // Seed unmanaged global files (Claude CLAUDE.md + legacy agy plugin) that a
    // global apply without --adopt-existing would block on or overwrite.
    let sentinel_claude = "# Person's unmanaged CLAUDE.md — must stay untouched\n";
    let sentinel_legacy = "# Legacy plugin — must stay untouched\n";
    write(&home, ".claude/CLAUDE.md", sentinel_claude);
    write(
        &home,
        ".gemini/config/plugins/legacy-local/rules/AGENTS.md",
        sentinel_legacy,
    );

    // Create a git repo + linked worktree matching `widget-app`.
    let repo = tmp.path().join("widget-app");
    fs::create_dir_all(&repo).unwrap();
    assert!(
        Command::new("git")
            .args(["init", "-q"])
            .current_dir(&repo)
            .status()
            .unwrap()
            .success()
    );
    assert!(
        Command::new("git")
            .args(["config", "user.email", "test.local"])
            .current_dir(&repo)
            .status()
            .unwrap()
            .success()
    );
    assert!(
        Command::new("git")
            .args(["config", "user.name", "Test"])
            .current_dir(&repo)
            .status()
            .unwrap()
            .success()
    );
    write(&repo, "README.md", "# widget-app\n");
    assert!(
        Command::new("git")
            .args(["add", "README.md"])
            .current_dir(&repo)
            .status()
            .unwrap()
            .success()
    );
    assert!(
        Command::new("git")
            .args(["commit", "-q", "-m", "init"])
            .current_dir(&repo)
            .status()
            .unwrap()
            .success()
    );
    let wt = tmp.path().join("wt-feature");
    assert!(
        Command::new("git")
            .args(["worktree", "add", "-q", "-b", "feat", wt.to_str().unwrap(),])
            .current_dir(&repo)
            .status()
            .unwrap()
            .success()
    );

    // Repo-only apply (`repo_dir: Some(wt)`, `include_global: false`) must NOT
    // block on unmanaged global files and must leave every global path untouched.
    let active_v1 = load_active(&data).unwrap().unwrap();
    let repo_opts = ApplyOptions {
        host: "hub".into(),
        home: home.clone(),
        claude_config_dir: None,
        agent_binary: "/usr/local/bin/agent".into(),
        agent_skill_markdown: Some("---\nname: agent\ndescription: Agent\n---\n".into()),
        harnesses: vec!["claude".into(), "agy".into(), "aider".into()],
        repo_dir: Some(wt.clone()),
        include_global: false,
        adopt_existing: false,
        force: false,
    };
    let plan = execute_apply(&active_v1, &data, &repo_opts).unwrap();
    assert!(
        !plan.has_blocked(),
        "repo-only must not block on global files"
    );

    // Worktree repo overlays & scoped skills ARE materialized.
    assert!(
        fs::read_to_string(wt.join(".claude/rules/99-rmuxai-practice.md"))
            .unwrap()
            .contains("UI Stack Overlay v1")
    );
    assert!(wt.join(".claude/skills/ui-skill/SKILL.md").is_file());
    assert!(
        fs::read_to_string(wt.join(".agents/plugins/rmuxai-practice-repo/rules/AGENTS.md"))
            .unwrap()
            .contains("UI Stack Overlay v1")
    );

    // EVERY global path is 100% untouched.
    assert_eq!(
        fs::read_to_string(home.join(".claude/CLAUDE.md")).unwrap(),
        sentinel_claude
    );
    assert!(!home.join(".claude/skills").exists());
    assert!(!home.join(".claude/agents").exists());
    assert!(!home.join(".gemini/config/plugins/rmuxai-practice").exists());
    assert!(!home.join(".gemini/config/skills").exists());
    assert_eq!(
        fs::read_to_string(home.join(".gemini/config/plugins/legacy-local/rules/AGENTS.md"))
            .unwrap(),
        sentinel_legacy
    );
    assert!(!data.join("practice/rendered/aider-conventions.md").exists());

    // Manifest did NOT mark the host as globally applied!
    let manifest = agent_practice::materialize::load_applied_manifest(&data).unwrap();
    assert_eq!(manifest.practice_ver, 0);
    assert!(manifest.harnesses.is_empty());
    assert!(manifest.managed_files.is_empty());
    assert!(manifest.managed_symlinks.is_empty());
    assert!(!manifest.repo_overlays.is_empty());

    // Now apply globally at v1, publish v2, and re-run repo-only at v2:
    // global files and applied manifest's global version MUST stay at v1!
    let global_v1_opts = ApplyOptions {
        repo_dir: None,
        adopt_existing: true,
        ..repo_opts.clone()
    };
    execute_apply(&active_v1, &data, &global_v1_opts).unwrap();
    let claude_v1 = fs::read_to_string(home.join(".claude/CLAUDE.md")).unwrap();
    assert!(claude_v1.contains("Global Rule v1"));
    let manifest_v1 = agent_practice::materialize::load_applied_manifest(&data).unwrap();
    assert_eq!(manifest_v1.practice_ver, 1);

    write(
        &src,
        "rules/10-core.md",
        "---\nid: 10-core\nscope: global\ntrigger: always\nharnesses: [claude, agy, aider]\npriority: 10\n---\n\n# Global Rule v2\n",
    );
    write(
        &src,
        "places/ui-stack.md",
        "---\nid: place-ui-stack\nscope: place:ui-stack\ntrigger: always\nharnesses: [claude, agy]\npriority: 40\n---\n\n# UI Stack Overlay v2\n",
    );
    publish(&src, &data, false).unwrap();
    let active_v2 = load_active(&data).unwrap().unwrap();
    assert_eq!(active_v2.meta.practice_ver, 2);

    execute_apply(&active_v2, &data, &repo_opts).unwrap();
    assert!(
        fs::read_to_string(wt.join(".claude/rules/99-rmuxai-practice.md"))
            .unwrap()
            .contains("UI Stack Overlay v2")
    );
    assert_eq!(
        fs::read_to_string(home.join(".claude/CLAUDE.md")).unwrap(),
        claude_v1,
        "repo-only apply at v2 must not rewrite global CLAUDE.md from v1"
    );
    let manifest_after = agent_practice::materialize::load_applied_manifest(&data).unwrap();
    assert_eq!(
        manifest_after.practice_ver, 1,
        "repo-only apply must not bump applied manifest's global practice_ver"
    );
    assert_eq!(manifest_after.harnesses, manifest_v1.harnesses);
}

#[test]
fn publish_routes_git_through_agent_source_and_surfaces_git_errors() {
    let tmp = TempDir::new().unwrap();

    // 1. Plain non-git store publishes with empty git_rev.
    let plain_src = tmp.path().join("plain-store");
    let plain_data = tmp.path().join("plain-data");
    seed_store(&plain_src);
    let out = publish(&plain_src, &plain_data, false).unwrap();
    assert_eq!(out.meta.git_rev, "");

    // 2. Git store with unborn HEAD publishes with empty git_rev.
    let git_src = tmp.path().join("git-store");
    let git_data = tmp.path().join("git-data");
    seed_store(&git_src);
    for args in [
        vec!["init", "-q"],
        vec!["config", "user.email", "test"],
        vec!["config", "user.name", "Test"],
    ] {
        assert!(
            Command::new("git")
                .args(&args)
                .current_dir(&git_src)
                .status()
                .unwrap()
                .success()
        );
    }
    let out_unborn = publish(&git_src, &git_data, true).unwrap();
    assert_eq!(out_unborn.meta.git_rev, "");

    // 3. Clean committed git store records short SHA without -dirty.
    assert!(
        Command::new("git")
            .args(["add", "-A"])
            .current_dir(&git_src)
            .status()
            .unwrap()
            .success()
    );
    assert!(
        Command::new("git")
            .args(["commit", "-q", "-m", "seed"])
            .current_dir(&git_src)
            .status()
            .unwrap()
            .success()
    );
    let out_clean = publish(&git_src, &git_data, true).unwrap();
    assert!(
        !out_clean.meta.git_rev.is_empty() && !out_clean.meta.git_rev.ends_with("-dirty"),
        "expected clean short sha, got {:?}",
        out_clean.meta.git_rev
    );

    // 4. Dirty working tree appends -dirty.
    write(&git_src, "untracked.txt", "dirty\n");
    let out_dirty = publish(&git_src, &git_data, true).unwrap();
    assert_eq!(
        out_dirty.meta.git_rev,
        format!("{}-dirty", out_clean.meta.git_rev)
    );
    fs::remove_file(git_src.join("untracked.txt")).unwrap();

    // 5. Corrupt .git/HEAD must fail loudly (never silently publish git_rev = "").
    let saved_head = fs::read(git_src.join(".git/HEAD")).unwrap();
    fs::write(
        git_src.join(".git/HEAD"),
        "0000000000000000000000000000000000000001\n",
    )
    .unwrap();
    assert!(
        publish(&git_src, &git_data, true).is_err(),
        "corrupt HEAD must error instead of publishing empty git_rev"
    );
    fs::write(git_src.join(".git/HEAD"), &saved_head).unwrap();

    // 6. Corrupt .git/index must fail loudly (status error never reads as clean).
    let saved_index = fs::read(git_src.join(".git/index")).unwrap();
    fs::write(git_src.join(".git/index"), b"not-a-git-index").unwrap();
    assert!(
        publish(&git_src, &git_data, true).is_err(),
        "corrupt index must error instead of treating worktree as clean"
    );
    fs::write(git_src.join(".git/index"), &saved_index).unwrap();

    // 7. Corrupt .git/config must fail loudly.
    fs::write(git_src.join(".git/config"), "[core\n\tbroken =\n").unwrap();
    assert!(
        publish(&git_src, &git_data, true).is_err(),
        "corrupt .git/config must error instead of publishing empty git_rev"
    );
}

#[test]
fn git_exclude_for_target_routes_through_agent_source_and_surfaces_git_errors() {
    let tmp = TempDir::new().unwrap();

    // 1. Plain non-git dir (and plain dir under a stray empty `.git/` ancestor) -> Ok(None).
    let plain = tmp.path().join("plain-repo");
    fs::create_dir_all(&plain).unwrap();
    assert_eq!(
        git_exclude_for_target(&plain, &plain.join(".claude/skills/foo")).unwrap(),
        None
    );
    let stray_parent = tmp.path().join("stray-parent");
    let stray_child = stray_parent.join("plain-child");
    fs::create_dir_all(stray_parent.join(".git")).unwrap();
    fs::create_dir_all(&stray_child).unwrap();
    assert_eq!(
        git_exclude_for_target(&stray_child, &stray_child.join(".claude/skills/foo")).unwrap(),
        None
    );
    let stray_store = stray_parent.join("plain-store");
    let stray_data = tmp.path().join("stray-data");
    seed_store(&stray_store);
    assert_eq!(
        publish(&stray_store, &stray_data, false)
            .unwrap()
            .meta
            .git_rev,
        ""
    );

    // 2. Real repo + linked worktree resolve to the shared <common-git-dir>/info/exclude.
    let main_repo = tmp.path().join("main-repo");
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
    write(&main_repo, "README.md", "hi\n");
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
    let wt = tmp.path().join("linked-wt");
    assert!(
        Command::new("git")
            .args(["worktree", "add", "-q", "-b", "wt", &wt.to_string_lossy()])
            .current_dir(&main_repo)
            .status()
            .unwrap()
            .success()
    );
    let (excl_file, pattern) = git_exclude_for_target(&wt, &wt.join(".claude/skills/my-skill"))
        .unwrap()
        .expect("linked worktree should resolve info/exclude");
    assert_eq!(pattern, "/.claude/skills/my-skill");
    assert_eq!(
        excl_file,
        fs::canonicalize(main_repo.join(".git"))
            .unwrap()
            .join("info/exclude")
    );

    // 3. Broken .git file surfaces an error from both git_exclude_for_target and plan_apply.
    let broken = tmp.path().join("broken-repo");
    write(
        &broken,
        ".agents/skills/local-skill/SKILL.md",
        "---\nname: local-skill\ndescription: Local skill\n---\n",
    );
    fs::write(broken.join(".git"), "gitdir: /nonexistent/gitdir\n").unwrap();
    assert!(
        git_exclude_for_target(&broken, &broken.join(".claude/skills/local-skill")).is_err(),
        "broken .git pointer must error rather than return None"
    );

    let src = tmp.path().join("store");
    let data = tmp.path().join("data");
    let home = tmp.path().join("home");
    seed_store(&src);
    publish(&src, &data, false).unwrap();
    let active = load_active(&data).unwrap().unwrap();
    let opts = ApplyOptions {
        host: "hub".into(),
        home,
        claude_config_dir: None,
        agent_binary: "/usr/local/bin/agent".into(),
        agent_skill_markdown: None,
        harnesses: vec!["claude".into(), "agy".into()],
        repo_dir: Some(broken),
        include_global: false,
        adopt_existing: false,
        force: false,
    };
    assert!(
        plan_apply(&active, &data, &opts).is_err(),
        "plan_apply bridging skills inside a broken git repo must surface git error"
    );
}
