//! End-to-end CLI tests for `agent practice` subcommands.

use std::fs;
use std::io::Cursor;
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
        "---\nid: 10-core\nscope: global\ntrigger: always\nharnesses: [claude, agy, aider, shell]\npriority: 10\n---\n\n# Core\nFollow repository conventions.\n",
    );
    write(
        root,
        "hooks/policies.toml",
        "schema_version = 1\n\n[policies.stop-by-pid]\nenabled = true\naction = \"deny\"\nharnesses = [\"claude\", \"agy\"]\nreason = \"Use kill <pid>.\"\n",
    );
    write(
        root,
        "INDEX.md",
        "# Index\n- rules/10-core.md\n- stop-by-pid\n",
    );
}

#[test]
fn practice_cli_end_to_end() {
    let mut env = TestEnv::reads_env();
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

    // apply dry-run does not mutate applied_ver
    let (out, res) = env.run(&["practice", "apply", "--harness", "aider"]);
    res.unwrap();
    assert!(out.contains("Dry-run only"), "got: {out}");

    // apply --apply materializes aider conventions
    let (out, res) = env.run(&["practice", "apply", "--harness", "aider", "--apply"]);
    res.unwrap();
    assert!(out.contains("Applied cli-test v1"), "got: {out}");

    // hook blocks pkill for agy (both real double-encoded JSON CommandLine and plain)
    // and allows kill <pid>.
    env.ctx.set_stdin(Cursor::new(
        br#"{"toolCall":{"name":"run_command","args":{"CommandLine":"\"pkill -f demo\""}}}"#
            .to_vec(),
    ));
    let (out, res) = env.run(&[
        "practice",
        "hook",
        "--harness",
        "agy",
        "--event",
        "PreToolUse",
    ]);
    res.unwrap();
    let v: serde_json::Value = serde_json::from_str(&out).unwrap();
    assert_eq!(v["decision"], "deny");

    env.ctx.set_stdin(Cursor::new(
        br#"{"tool_call":{"name":"run_command","args":{"CommandLine":"pkill -f demo"}}}"#.to_vec(),
    ));
    let (out, res) = env.run(&[
        "practice",
        "hook",
        "--harness",
        "agy",
        "--event",
        "PreToolUse",
    ]);
    res.unwrap();
    let v: serde_json::Value = serde_json::from_str(&out).unwrap();
    assert_eq!(v["decision"], "deny");

    env.ctx.set_stdin(Cursor::new(
        br#"{"toolCall":{"name":"run_command","args":{"CommandLine":"\"kill 4321\""}}}"#.to_vec(),
    ));
    let (out, res) = env.run(&[
        "practice",
        "hook",
        "--harness",
        "agy",
        "--event",
        "PreToolUse",
    ]);
    res.unwrap();
    assert!(out.is_empty(), "expected allow (empty output), got: {out}");
}

#[test]
fn practice_apply_repo_is_repo_only_and_respects_applied_version() {
    let mut env = TestEnv::with_termd_private();
    let home = env.dir.path().join("home");
    fs::create_dir_all(home.join(".claude")).unwrap();
    fs::create_dir_all(home.join(".gemini/config")).unwrap();
    env.set_env("HOME", &home);
    env.set_env("CLAUDE_CONFIG_DIR", home.join(".claude"));

    let store_dir = env.dir.path().join("store");
    write(
        &store_dir,
        "practice.toml",
        "schema_version = 1\nstore_id = \"repo-cli-test\"\n\n[places.display]\nrepos = [\"glyph-demo\"]\n",
    );
    write(
        &store_dir,
        "rules/10-core.md",
        "---\nid: 10-core\nscope: global\ntrigger: always\nharnesses: [claude, agy]\npriority: 10\n---\n\n# Global v1\n",
    );
    write(
        &store_dir,
        "places/display.md",
        "---\nid: place-display\nscope: place:display\ntrigger: always\nharnesses: [claude, agy]\npriority: 40\n---\n\n# Display Overlay v1\n",
    );
    write(
        &store_dir,
        "INDEX.md",
        "# Index\n- rules/10-core.md\n- places/display.md\n",
    );

    let src_str = store_dir.to_string_lossy().into_owned();
    env.run(&["practice", "set-source", &src_str]).1.unwrap();
    env.run(&["practice", "publish"]).1.unwrap();

    // Create a git repo + linked worktree matching `glyph-demo`.
    let repo = env.dir.path().join("glyph-demo");
    fs::create_dir_all(&repo).unwrap();
    for args in [
        &["init", "-q"][..],
        &["config", "user.email", "test.local"],
        &["config", "user.name", "Test"],
    ] {
        assert!(
            std::process::Command::new("git")
                .args(args)
                .current_dir(&repo)
                .status()
                .unwrap()
                .success()
        );
    }
    write(&repo, "README.md", "# glyph-demo\n");
    for args in [&["add", "README.md"][..], &["commit", "-q", "-m", "init"]] {
        assert!(
            std::process::Command::new("git")
                .args(args)
                .current_dir(&repo)
                .status()
                .unwrap()
                .success()
        );
    }
    let wt = env.dir.path().join("wt-1");
    assert!(
        std::process::Command::new("git")
            .args(["worktree", "add", "-q", "-b", "wt1", wt.to_str().unwrap()])
            .current_dir(&repo)
            .status()
            .unwrap()
            .success()
    );
    let wt_str = wt.to_string_lossy().into_owned();

    // 1. `--latest` without `--repo` and `--latest --global` are refused.
    let (_, res) = env.run(&["practice", "apply", "--latest"]);
    assert!(res.is_err(), "--latest without --repo must fail");
    let (_, res) = env.run(&[
        "practice", "apply", "--repo", &wt_str, "--latest", "--global",
    ]);
    assert!(res.is_err(), "--latest with --global must fail");

    // 2. Host has active v1 but has NEVER applied globally yet:
    //    `apply --repo <wt> --apply` refuses rather than rolling onto unapplied v1,
    //    and leaves both global paths, applied.json, and the worktree untouched.
    let sentinel = "# Person's existing CLAUDE.md\n";
    write(&home, ".claude/CLAUDE.md", sentinel);
    let (_, res) = env.run(&["practice", "apply", "--repo", &wt_str, "--apply"]);
    let err = format!("{:#}", res.unwrap_err());
    assert!(
        err.contains("not applied globally"),
        "expected unapplied-host refusal, got: {err}"
    );
    assert_eq!(
        fs::read_to_string(home.join(".claude/CLAUDE.md")).unwrap(),
        sentinel
    );
    assert!(!wt.join(".claude/rules/99-rmuxai-practice.md").exists());
    // Dry-run with `--latest` also leaves applied.json absent and the worktree untouched.
    let (dry_out, res) = env.run(&["practice", "apply", "--repo", &wt_str, "--latest"]);
    res.unwrap();
    assert!(dry_out.contains("repo-only"), "got:\n{dry_out}");
    assert!(!wt.join(".claude/rules/99-rmuxai-practice.md").exists());
    assert!(
        !Path::new(&env.ctx.data_dir())
            .join("practice/applied.json")
            .exists()
    );

    // 3. Apply globally at v1, then publish v2 (simulating a synced-but-unapplied v2).
    env.run(&["practice", "apply", "--apply", "--adopt-existing"])
        .1
        .unwrap();
    let global_v1 = fs::read_to_string(home.join(".claude/CLAUDE.md")).unwrap();
    assert!(global_v1.contains("Global v1"));

    write(
        &store_dir,
        "rules/10-core.md",
        "---\nid: 10-core\nscope: global\ntrigger: always\nharnesses: [claude, agy]\npriority: 10\n---\n\n# Global v2\n",
    );
    write(
        &store_dir,
        "places/display.md",
        "---\nid: place-display\nscope: place:display\ntrigger: always\nharnesses: [claude, agy]\npriority: 40\n---\n\n# Display Overlay v2\n",
    );
    env.run(&["practice", "publish"]).1.unwrap();

    // 4. Default `apply --repo <wt> --apply` uses the host's APPLIED v1 (not unapplied v2)
    //    and leaves every global file and `practice status` applied_ver at v1!
    let (out, res) = env.run(&["practice", "apply", "--repo", &wt_str, "--apply"]);
    res.unwrap();
    assert!(
        out.contains("Applied repo-cli-test v1") && out.contains("repo-only; active v2"),
        "got:\n{out}"
    );
    assert!(
        fs::read_to_string(wt.join(".claude/rules/99-rmuxai-practice.md"))
            .unwrap()
            .contains("Display Overlay v1")
    );
    assert_eq!(
        fs::read_to_string(home.join(".claude/CLAUDE.md")).unwrap(),
        global_v1,
        "apply --repo must leave global CLAUDE.md untouched"
    );
    let (st_out, res) = env.run(&["practice", "status", "--json"]);
    res.unwrap();
    let st: serde_json::Value = serde_json::from_str(&st_out).unwrap();
    assert_eq!(st["active_ver"], 2);
    assert_eq!(st["applied_ver"], 1);
    assert_eq!(st["drift"], true);

    // 5. Explicit `--repo <wt> --latest --apply` renders the repo overlay from v2
    //    while STILL leaving global CLAUDE.md and applied_ver at v1.
    let (out, res) = env.run(&[
        "practice", "apply", "--repo", &wt_str, "--latest", "--apply",
    ]);
    res.unwrap();
    assert!(out.contains("Applied repo-cli-test v2"), "got:\n{out}");
    assert!(
        fs::read_to_string(wt.join(".claude/rules/99-rmuxai-practice.md"))
            .unwrap()
            .contains("Display Overlay v2")
    );
    assert_eq!(
        fs::read_to_string(home.join(".claude/CLAUDE.md")).unwrap(),
        global_v1
    );
    let (st_out, res) = env.run(&["practice", "status", "--json"]);
    res.unwrap();
    let st: serde_json::Value = serde_json::from_str(&st_out).unwrap();
    assert_eq!(st["applied_ver"], 1);

    // 6. Explicit `--repo <wt> --global --apply` updates both global and repo to v2.
    env.run(&[
        "practice", "apply", "--repo", &wt_str, "--global", "--apply",
    ])
    .1
    .unwrap();
    assert!(
        fs::read_to_string(home.join(".claude/CLAUDE.md"))
            .unwrap()
            .contains("Global v2")
    );
    let (st_out, res) = env.run(&["practice", "status", "--json"]);
    res.unwrap();
    let st: serde_json::Value = serde_json::from_str(&st_out).unwrap();
    assert_eq!(st["applied_ver"], 2);
    assert_eq!(st["drift"], false);
}

/// V2: `fold_peer_rubbing` deduplicates v3 cites by `item_id` (not `(id, host)`)
/// and keeps the hub's non-zero vote count when the practice store host differs
/// from the task hub.
#[test]
fn fold_peer_rubbing_dedups_by_item_id_and_preserves_votes() {
    let mut hosts = vec![
        agent_manage::HostView {
            host: "practice-host".into(),
            reachable: true,
            practice: Some(agent_manage::PracticeView {
                rubbing: vec![agent_manage::PracticeRubbing {
                    path: "rules/10-work.md".into(),
                    open: 1,
                    items: vec![agent_manage::FrictionCite {
                        id: 301,
                        item_id: "hub-t301".into(),
                        host: "laptop-2".into(),
                        summary: "wait hangs".into(),
                        status: "open".into(),
                        votes: 0,
                    }],
                }],
                ..Default::default()
            }),
            ..Default::default()
        },
        agent_manage::HostView {
            host: "hub".into(),
            reachable: true,
            friction: vec![agent_manage::FrictionRow {
                id: 301,
                item_id: "hub-t301".into(),
                kind: "bug".into(),
                status: "open".into(),
                summary: "wait hangs".into(),
                votes: 4,
                practice_path: "rules/10-work.md".into(),
                ..Default::default()
            }],
            ..Default::default()
        },
    ];
    super::practice::fold_peer_rubbing(&mut hosts);
    let rubbing = &hosts[0].practice.as_ref().unwrap().rubbing;
    assert_eq!(rubbing.len(), 1);
    assert_eq!(rubbing[0].open, 1, "same item_id must not be counted twice");
    assert_eq!(rubbing[0].items.len(), 1);
    assert_eq!(rubbing[0].items[0].item_id, "hub-t301");
    assert_eq!(rubbing[0].items[0].host, "laptop-2");
    assert_eq!(rubbing[0].items[0].votes, 4);
}

/// Status says what apply will do with a gone root: forget it, or keep it
/// because the directory that held it is missing too.
#[test]
fn practice_status_says_a_gone_root_with_a_gone_parent_is_kept() {
    let overlay = |root: &str, parent_missing: bool| agent_bus::PracticeRepoOverlay {
        root: root.into(),
        practice_ver: 1,
        ver_source: "applied".into(),
        stale: false,
        missing: true,
        parent_missing,
    };
    let report = agent_bus::PracticeStatus {
        host: "laptop-2".into(),
        repo_overlays: vec![
            overlay("/scratch/removed-repo", false),
            overlay("/volumes/offline/repo", true),
        ],
        ..Default::default()
    };
    let text = super::practice::format_practice_status(&report);
    assert!(
        text.contains("    /scratch/removed-repo v1 [gone: the next apply forgets it]\n"),
        "{text}"
    );
    assert!(
        text.contains(
            "    /volumes/offline/repo v1 [gone: kept, the directory that held it is missing too (an unmounted volume?)]\n"
        ),
        "{text}"
    );
}
