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
