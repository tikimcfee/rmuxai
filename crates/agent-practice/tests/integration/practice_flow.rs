use std::fs;
use std::path::Path;
use std::process::Command;

use agent_practice::materialize::{
    AppliedManifest, ApplyChange, ApplyOptions, applied_matches_meta, apply,
    inspect_detected_harnesses, is_harness_applied_at,
};
use agent_practice::render::{RenderOptions, render_always_on, render_bundle, render_for_subagent};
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
harnesses: [claude, agy, shell]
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
harnesses: [claude, agy, shell]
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
fn validate_rejects_traversal_and_reserved_skill() {
    let tmp = TempDir::new().unwrap();
    let src = tmp.path().join("store");
    seed_store(&src);

    // Traversal in role name is rejected by validate().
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
fn a_rule_reaches_the_subagent_types_it_names() {
    let tmp = TempDir::new().unwrap();
    let src = tmp.path().join("store");
    seed_store(&src);
    let rule = |name: &str, head: &str, body: &str| {
        write(
            &src,
            &format!("rules/{name}.md"),
            &format!("---\nid: {name}\n{head}\n---\n\n{body}\n"),
        );
    };
    rule(
        "00-both",
        "priority: 0\nsubagents: [Explore, Plan]",
        "# Both",
    );
    rule(
        "20-hub",
        "scope: host:hub\nsubagents: [Explore]",
        "# Hub only",
    );
    rule(
        "30-agy",
        "harnesses: [agy]\nsubagents: [Explore]",
        "# Not Claude",
    );
    let store = PracticeStore::load(&src).unwrap();
    assert!(store.validate().is_empty());

    let got = |host: &str, t: &str| render_for_subagent(&store, host, "claude", t);
    assert_eq!(
        got("hub", "Explore").as_deref(),
        Some("# Both\n\n# Hub only")
    );
    assert_eq!(got("laptop", "Explore").as_deref(), Some("# Both"));
    assert_eq!(got("hub", "Plan").as_deref(), Some("# Both"));
    assert_eq!(got("hub", "reader"), None);

    // Over what Claude Code hands over whole, on the one host it is.
    rule(
        "20-hub",
        "scope: host:hub\nsubagents: [Explore]",
        &format!("{}{}", "é".repeat(100), "x".repeat(9_895)),
    );
    let issues = PracticeStore::load(&src).unwrap().validate();
    assert_eq!(issues.len(), 1, "{issues:?}");
    assert_eq!(issues[0].severity, IssueSeverity::Error);
    assert!(
        issues[0]
            .message
            .starts_with("the rules for Explore subagents on host:hub are 10003 characters"),
        "{issues:?}"
    );
}

#[test]
fn validate_catches_budget_overflow() {
    let tmp = TempDir::new().unwrap();
    let src = tmp.path().join("store");
    seed_store(&src);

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
fn apply_blocks_unmanaged_then_forces_prunes_stale_and_leaves_user_skills() {
    let tmp = TempDir::new().unwrap();
    let src = tmp.path().join("store");
    let data = tmp.path().join("data");
    let home = tmp.path().join("home");
    seed_store(&src);
    publish(&src, &data, false).unwrap();

    // Pre-existing unmanaged CLAUDE.md, colliding real skill dir, foreign agent
    // symlink, user-owned skill, and a leftover stale file inside the owned agy plugin dir.
    write(&home, ".claude/CLAUDE.md", "# Existing personal file\n");
    write(
        &home,
        ".claude/skills/sample-skill/SKILL.md",
        "# Existing real skill dir\n",
    );
    let foreign_role = tmp.path().join("foreign-reader.md");
    fs::write(&foreign_role, "# Custom reader role\n").unwrap();
    fs::create_dir_all(home.join(".claude/agents")).unwrap();
    std::os::unix::fs::symlink(&foreign_role, home.join(".claude/agents/reader.md")).unwrap();
    write(
        &home,
        ".claude/skills/user-own-skill/SKILL.md",
        "# User skill that must never be touched\n",
    );
    write(
        &home,
        ".gemini/config/plugins/rmuxai-practice/hooks.json",
        "{\"stale\": true}\n",
    );

    let active = load_active(&data).unwrap().unwrap();
    let mut opts = ApplyOptions {
        host: "hub".into(),
        home: home.clone(),
        claude_config_dir: None,
        agent_skill_markdown: Some(
            "---\nname: agent\ndescription: Agent skill\n---\n# Agent\n".into(),
        ),
        force: false,
        dry_run: true,
    };

    let dry = apply(&active, &data, &opts).unwrap();
    assert_eq!(dry.conflicts.len(), 3, "conflicts: {:?}", dry.conflicts);
    opts.dry_run = false;
    assert!(apply(&active, &data, &opts).is_err());

    // `--force` backs up all 3 colliding paths (including the foreign symlink),
    // unpacks Claude + agy, and cleans stale hooks.json from the owned agy plugin dir.
    opts.force = true;
    let applied = apply(&active, &data, &opts).unwrap();
    assert!(applied.conflicts.is_empty());
    let backups: Vec<&str> = applied
        .changes
        .iter()
        .filter_map(|c| match c {
            ApplyChange::Write { backup, .. } | ApplyChange::Link { backup, .. } => {
                backup.as_deref()
            }
            _ => None,
        })
        .collect();
    assert_eq!(backups.len(), 3, "expected 3 backups, got: {backups:?}");
    for b in &backups {
        assert!(fs::symlink_metadata(b).is_ok(), "backup missing: {b}");
    }
    assert!(is_harness_applied_at("claude", &active, &home, None));
    assert!(is_harness_applied_at("agy", &active, &home, None));
    assert!(!is_harness_applied_at(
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
    assert!(
        home.join(".claude/skills/user-own-skill/SKILL.md")
            .is_file()
    );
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
        home.join(".gemini/config/plugins/rmuxai-practice/skills/sample-skill/SKILL.md")
            .is_file()
    );
    assert!(
        !home
            .join(".gemini/config/plugins/rmuxai-practice/hooks.json")
            .exists(),
        "stale file inside owned agy plugin dir should be removed"
    );

    // Re-running dry-run is idempotent (0 mutations).
    opts.force = false;
    opts.dry_run = true;
    let dry2 = apply(&active, &data, &opts).unwrap();
    assert_eq!(dry2.mutation_count(), 0);

    // Remove skill from store -> publish v2 -> apply prunes stale symlinks in
    // both Claude and agy while leaving user-own-skill intact.
    fs::remove_dir_all(src.join("skills/sample-skill")).unwrap();
    publish(&src, &data, false).unwrap();
    let active2 = load_active(&data).unwrap().unwrap();
    assert_eq!(active2.meta.practice_ver, 2);
    opts.dry_run = false;
    let applied2 = apply(&active2, &data, &opts).unwrap();
    assert!(
        applied2.changes.iter().any(
            |c| matches!(c, ApplyChange::Remove { path, .. } if path.contains("sample-skill"))
        ),
        "expected stale skill removal, got: {:?}",
        applied2.changes
    );
    assert!(fs::symlink_metadata(home.join(".claude/skills/sample-skill")).is_err());
    assert!(
        fs::symlink_metadata(
            home.join(".gemini/config/plugins/rmuxai-practice/skills/sample-skill")
        )
        .is_err()
    );
    assert!(
        home.join(".claude/skills/user-own-skill/SKILL.md")
            .is_file()
    );
}

#[test]
fn repo_check_and_render_bundle() {
    let tmp = TempDir::new().unwrap();
    let src = tmp.path().join("store");
    let data = tmp.path().join("data");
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
    // Render bundle includes role + repo rules + skills list for markdown/shell.
    let bundle = render_bundle(
        &active.store,
        Some(&active.meta),
        &RenderOptions {
            host: "hub".into(),
            harness: "markdown".into(),
            role: "reader".into(),
            repo_dir: Some(repo),
        },
    );
    assert!(bundle.contains("## Role: reader"));
    assert!(bundle.contains("Legacy Claude-only repo"));
    assert!(bundle.contains("## Available Skills"));
}

#[test]
fn publish_rejects_symlinks_and_repo_scopes() {
    use agent_practice::store::RuleScope;

    assert!(RuleScope::parse("global").is_ok());
    assert!(RuleScope::parse("host:hub").is_ok());
    assert!(RuleScope::parse("repo:alpha").is_err());
    assert!(RuleScope::parse("place:core-stack").is_err());
    assert!(agent_practice::validate_store_rel_path("--practice", "rules/10-core.md").is_ok());
    assert!(agent_practice::validate_store_rel_path("--practice", "rules/a.md\nInjected").is_err());
    assert!(agent_practice::validate_store_rel_path("--practice", "rules/a.md\rInjected").is_err());

    let tmp = TempDir::new().unwrap();
    let src = tmp.path().join("store");
    let data = tmp.path().join("data");
    let outside = tmp.path().join("non-utf8.bin");
    fs::write(&outside, [0xffu8, 0xfe, 0x00]).unwrap();
    seed_store(&src);
    // Symlink placed inside `rules/` pointing to invalid UTF-8 must fail with
    // `refusing symlink` BEFORE `PracticeStore::load` tries to read it.
    std::os::unix::fs::symlink(&outside, src.join("rules/99-leaked.md")).unwrap();

    let err = publish(&src, &data, false).unwrap_err();
    assert!(
        format!("{err:#}").contains("refusing symlink"),
        "expected symlink refusal before load, got: {err:#}"
    );
}

#[test]
fn publish_routes_git_through_agent_source_and_surfaces_git_errors() {
    let tmp = TempDir::new().unwrap();

    // 1. Plain non-git store (and plain store under stray empty `.git/` ancestor) publishes with empty git_rev.
    let plain_src = tmp.path().join("plain-store");
    let plain_data = tmp.path().join("plain-data");
    seed_store(&plain_src);
    let out = publish(&plain_src, &plain_data, false).unwrap();
    assert_eq!(out.meta.git_rev, "");

    let stray_parent = tmp.path().join("stray-parent");
    fs::create_dir_all(stray_parent.join(".git")).unwrap();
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
fn applied_matches_meta_and_disk_inspection_detect_drift() {
    let tmp = TempDir::new().unwrap();
    let src = tmp.path().join("store");
    let data = tmp.path().join("data");
    let home = tmp.path().join("home");
    fs::create_dir_all(home.join(".claude")).unwrap();
    seed_store(&src);
    publish(&src, &data, false).unwrap();
    let active = load_active(&data).unwrap().unwrap();

    // applied_matches_meta checks store_id, content_sha256, version, and harness versions.
    let mut stamp = AppliedManifest {
        store_id: active.meta.store_id.clone(),
        practice_ver: active.meta.practice_ver,
        content_sha256: active.meta.content_sha256.clone(),
        applied_at: "2026-12-13T00:00:00Z".into(),
        harnesses: std::collections::BTreeMap::from([("claude".into(), 1)]),
    };
    assert!(applied_matches_meta(&stamp, &active.meta));

    stamp.content_sha256 = "000000000000".into();
    assert!(!applied_matches_meta(&stamp, &active.meta));
    stamp.content_sha256 = active.meta.content_sha256.clone();

    stamp.store_id = "other-store".into();
    assert!(!applied_matches_meta(&stamp, &active.meta));
    stamp.store_id = active.meta.store_id.clone();

    stamp.harnesses.insert("agy".into(), 0);
    assert!(!applied_matches_meta(&stamp, &active.meta));

    // Apply to claude, verify disk inspection matches, then delete CLAUDE.md and confirm drift.
    let opts = ApplyOptions {
        host: "hub".into(),
        home: home.clone(),
        claude_config_dir: Some(home.join(".claude")),
        ..Default::default()
    };
    apply(&active, &data, &opts).unwrap();
    let disk_ok = inspect_detected_harnesses(&active, &home, Some(&home.join(".claude")));
    assert_eq!(disk_ok.get("claude"), Some(&1));

    fs::remove_file(home.join(".claude/CLAUDE.md")).unwrap();
    let disk_drifted = inspect_detected_harnesses(&active, &home, Some(&home.join(".claude")));
    assert_eq!(disk_drifted.get("claude"), Some(&0));
}

#[test]
fn retired_aider_rejected_in_store() {
    let tmp = TempDir::new().unwrap();
    let src = tmp.path().join("store");
    seed_store(&src);

    // `PracticeStore::validate()` rejects `aider` in rule `harnesses`.
    write(
        &src,
        "rules/09-legacy.md",
        "---\nid: legacy\ntrigger: always\nharnesses: [claude, aider]\n---\n\nOld.\n",
    );
    let store = agent_practice::store::PracticeStore::load(&src).unwrap();
    let issues = store.validate();
    assert!(
        issues
            .iter()
            .any(|i| i.message.contains("unknown harness \"aider\"")),
        "expected unknown harness error for aider, got {issues:?}"
    );
}
