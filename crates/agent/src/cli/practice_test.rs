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
        "---\nid: 10-core\nscope: global\ntrigger: always\nharnesses: [claude, agy, aider, shell]\npriority: 10\n---\n\n# Core\nFollow repository conventions.\n",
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
