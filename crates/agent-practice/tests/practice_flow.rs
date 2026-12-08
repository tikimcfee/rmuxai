use std::fs;
use std::path::Path;
use std::process::Command;

use agent_practice::materialize::{
    ApplyOptions, PlanAction, execute_apply, is_harness_applied_at, plan_apply,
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
plugin_dir = "~/.gemini/config/plugins/rmuxai-practice"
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
Always name the single authority.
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
overrides: [10-core]
summary: Hub host rules.
---

# Hub
Keep temporaries in /tmp.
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
        "skills/fresh-eyes/SKILL.md",
        r#"---
name: fresh-eyes
description: Independent review with a fresh agent.
---

# Fresh Eyes
Review cold.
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
- skills/fresh-eyes/SKILL.md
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
Always name the single authority (v2).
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

    let mut tampered = bundle_v2;
    tampered.meta.practice_ver = 3;
    tampered
        .files
        .insert("rules/10-core.md".into(), b"evil".to_vec());
    assert!(install_bundle(&leaf_data, &tampered).is_err());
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

    // Pre-existing unmanaged CLAUDE.md must block unless --adopt-existing.
    write(&home, ".claude/CLAUDE.md", "# Existing personal file\n");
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
        adopt_existing: false,
        force: false,
    };

    let plan = plan_apply(&active, &data, &opts).unwrap();
    assert!(plan.has_blocked());
    assert!(execute_apply(&active, &data, &opts).is_err());

    // Adopt existing -> succeeds, writes Claude + agy plugin + aider conventions.
    opts.adopt_existing = true;
    let applied = execute_apply(&active, &data, &opts).unwrap();
    assert!(!applied.has_blocked());
    assert!(is_harness_applied_at(
        &data,
        "claude",
        active.meta.practice_ver,
        &active.meta.content_sha256
    ));
    assert!(is_harness_applied_at(
        &data,
        "agy",
        active.meta.practice_ver,
        &active.meta.content_sha256
    ));
    assert!(home.join(".claude/CLAUDE.md").is_file());
    assert!(home.join(".claude/skills/fresh-eyes/SKILL.md").is_file());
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
        home.join(".gemini/config/plugins/rmuxai-practice/skills/fresh-eyes/SKILL.md")
            .is_file()
    );

    // Re-running plan is idempotent (0 mutations).
    opts.adopt_existing = false;
    let plan2 = plan_apply(&active, &data, &opts).unwrap();
    assert_eq!(plan2.mutation_count(), 0);

    // Remove skill from store -> publish v2 -> apply with unfiltered harnesses prunes stale links.
    fs::remove_dir_all(src.join("skills/fresh-eyes")).unwrap();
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
        plan3
            .actions
            .iter()
            .any(|a| matches!(a, PlanAction::PruneSymlink { path } if path.contains("fresh-eyes"))),
        "expected stale skill symlink prune, got: {:?}",
        plan3.actions
    );
    assert!(fs::symlink_metadata(home.join(".claude/skills/fresh-eyes")).is_err());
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

    let repo_issues = check_repo(&repo, 20_000);
    assert!(
        repo_issues
            .iter()
            .any(|i| i.message.contains("CLAUDE.md without AGENTS.md"))
    );
    assert!(repo_issues.iter().any(|i| i.message.contains("my-skill")));

    let active = load_active(&data).unwrap().unwrap();
    let opts = ApplyOptions {
        host: "hub".into(),
        home,
        claude_config_dir: None,
        agent_binary: "/usr/local/bin/agent".into(),
        agent_skill_markdown: None,
        harnesses: vec!["aider".into()],
        repo_dir: Some(repo.clone()),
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
