//! Tests for `agent config [--json]`, `<data dir>/config.json` loading,
//! unknown-key warnings, and CLI flag-over-config precedence.

use std::sync::Arc;

use agent_base::config::CONFIG_FILE;

use super::testenv::TestEnv;

fn write_config(env: &TestEnv, json: &str) {
    std::fs::write(env.dir.path().join(CONFIG_FILE), json).unwrap();
}

#[test]
fn config_command_defaults_json_and_human() {
    let mut env = TestEnv::new();
    let (out, res) = env.run(&["config", "--json"]);
    res.unwrap();
    let v: serde_json::Value = serde_json::from_str(&out).unwrap();
    assert_eq!(v["exists"], false);
    assert!(v.get("warnings").is_none());
    let settings = v["settings"].as_array().unwrap();
    let find = |k: &str| settings.iter().find(|s| s["key"] == k).unwrap();
    assert_eq!(find("quiet")["value"], false);
    assert_eq!(find("quiet")["source"], "default");
    assert_eq!(find("run.protect_termd")["value"], true);
    assert_eq!(find("manage.stale_days")["value"], 14);
    assert_eq!(find("manage.history")["value"], 200);
    assert_eq!(find("manage.backup_keep")["value"], 0);

    let (human, res) = env.run(&["config"]);
    res.unwrap();
    assert!(human.contains("not found; using defaults"), "{human}");
    assert!(human.contains("manage.stale_days"), "{human}");
}

#[test]
fn config_command_precedence_and_unknown_key_warning_even_when_quiet() {
    let mut env = TestEnv::new();
    write_config(
        &env,
        r#"{
            "quiet": true,
            "backend": "claude",
            "unknown_top_key": 42,
            "run": {"memory_max": "24G", "protect_termd": false, "bogus_run": 1},
            "manage": {"stale_days": 7, "history": 50, "hosts": ["hub"], "usage_budget": "1s", "backup_keep": 3},
            "spawn": {"effort": "high", "models": {"claude": "opus"}},
            "focus": {"for_bot": "phone"}
        }"#,
    );

    // Unknown keys warn on stderr EVEN when `quiet: true` in config.json.
    let (out, res) = env.run(&["config", "--json"]);
    res.unwrap();
    let err = env.take_err();
    assert!(
        err.contains("unknown config key \"unknown_top_key\""),
        "expected warning even with quiet:true, got: {err}"
    );
    assert!(
        err.contains("unknown config key \"run.bogus_run\""),
        "expected nested unknown key warning, got: {err}"
    );

    let v: serde_json::Value = serde_json::from_str(&out).unwrap();
    assert_eq!(v["exists"], true);
    let warnings = v["warnings"].as_array().unwrap();
    assert!(
        warnings
            .iter()
            .any(|w| w.as_str().unwrap().contains("unknown_top_key"))
    );
    let settings = v["settings"].as_array().unwrap();
    let find = |k: &str| settings.iter().find(|s| s["key"] == k).unwrap();
    assert_eq!(find("quiet")["value"], true);
    assert_eq!(find("quiet")["source"], "config");
    assert_eq!(find("backend")["value"], "claude");
    assert_eq!(find("backend")["source"], "config");
    assert_eq!(find("run.memory_max")["value"], "24G");
    assert_eq!(find("run.protect_termd")["value"], false);
    assert_eq!(find("manage.stale_days")["value"], 7);
    assert_eq!(find("manage.backup_keep")["value"], 3);
    assert_eq!(find("spawn.effort")["value"], "high");
    assert_eq!(find("spawn.models.claude")["value"], "opus");
    assert_eq!(find("focus.for_bot")["value"], "phone");

    // CLI flag overrides config: `--quiet=false` and `--backend agy`.
    let (out2, res2) = env.run(&["config", "--json", "--quiet=false", "--backend", "agy"]);
    res2.unwrap();
    let v2: serde_json::Value = serde_json::from_str(&out2).unwrap();
    let settings2 = v2["settings"].as_array().unwrap();
    let find2 = |k: &str| settings2.iter().find(|s| s["key"] == k).unwrap();
    assert_eq!(find2("quiet")["value"], false);
    assert_eq!(find2("quiet")["source"], "flag");
    assert_eq!(find2("backend")["value"], "agy");
    assert_eq!(find2("backend")["source"], "flag");
}

#[test]
fn backend_config_file_does_not_emit_unknown_key_warnings() {
    let mut env = TestEnv::new();
    let be_path = env.dir.path().join("custom-backend.json");
    std::fs::write(
        &be_path,
        r#"{"name":"custom","command":"echo","args":["hi"],"prompt_pattern":"> "}"#,
    )
    .unwrap();
    let be_str = be_path.to_string_lossy().into_owned();
    let (_out, res) = env.run(&["config", "--backend-config", &be_str, "--json"]);
    res.unwrap();
    let err = env.take_err();
    assert!(
        !err.contains("unknown config key"),
        "--backend-config must not warn on backend fields: {err}"
    );
}

#[test]
fn quiet_config_and_quiet_false_override_hints() {
    let mut env = TestEnv::new();
    env.no_bus();
    env.ctx
        .set_termd(Arc::new(super::friction_links::friction_links_test::NoTerm));
    write_config(&env, r#"{"quiet": true}"#);

    // `agent bus status` emits a hint when the bus is not set up unless quiet.
    let (_out, res) = env.run(&["bus", "status"]);
    res.unwrap();
    let err_quiet = env.take_err();
    assert!(env.ctx.quiet(), "config quiet:true must set ctx.quiet()");
    assert!(
        err_quiet.trim().is_empty(),
        "config quiet:true must suppress hints, got: {err_quiet}"
    );

    // `--quiet=false` overrides `quiet: true` and restores the hint.
    let (_out, res) = env.run(&["bus", "status", "--quiet=false"]);
    res.unwrap();
    let err_loud = env.take_err();
    assert!(!env.ctx.quiet(), "--quiet=false must clear ctx.quiet()");
    assert!(
        err_loud.contains("agent bus init"),
        "--quiet=false must restore hints, got: {err_loud}"
    );
}

#[test]
fn focus_for_bot_from_config_override_clear_and_non_set_ops() {
    let mut env = TestEnv::new();
    env.no_bus();
    write_config(&env, r#"{"focus":{"for_bot":"phone"}}"#);

    // Setting a terminal focus applies `focus.for_bot` from config.
    let (out, res) = env.run(&[
        "focus",
        "--client",
        "wall",
        "--terminal",
        "term-1",
        "--json",
    ]);
    res.unwrap();
    let rec: serde_json::Value = serde_json::from_str(&out).unwrap();
    assert_eq!(rec["for_bot"], "phone");

    // Explicit `--for-bot ""` clears the configured default for this call.
    let (out, res) = env.run(&[
        "focus",
        "--client",
        "wall",
        "--terminal",
        "term-1",
        "--for-bot",
        "",
        "--json",
    ]);
    res.unwrap();
    let rec: serde_json::Value = serde_json::from_str(&out).unwrap();
    assert!(rec["for_bot"].is_null(), "expected null for_bot, got {rec}");

    // Explicit `--for-bot other` overrides config.
    let (out, res) = env.run(&[
        "focus",
        "--client",
        "wall",
        "--terminal",
        "term-1",
        "--for-bot",
        "otherbot",
        "--json",
    ]);
    res.unwrap();
    let rec: serde_json::Value = serde_json::from_str(&out).unwrap();
    assert_eq!(rec["for_bot"], "otherbot");

    // Read and `--clear` still succeed even though `focus.for_bot` is set in config.
    let (_out, res) = env.run(&["focus", "--client", "wall", "--json"]);
    res.unwrap();
    let (_out, res) = env.run(&["focus", "--client", "wall", "--clear", "--json"]);
    res.unwrap();
}

#[test]
fn manage_view_and_backup_config_precedence_and_overrides() {
    let mut env = TestEnv::new();
    env.no_bus();
    // Seed 3 command-log rows so `--history` / `manage.history` visibly truncates.
    for cmd in ["list", "status", "version"] {
        let mut rec = agent_store::CommandRecord {
            args: vec![cmd.to_string()],
            started_at: agent_store::Time::now(),
            ..Default::default()
        };
        env.store().log_command(&mut rec).unwrap();
    }

    write_config(
        &env,
        r#"{
            "manage": {
                "history": 1,
                "hosts": ["local"],
                "stale_days": 5,
                "usage_budget": "500ms",
                "backup_keep": 1
            }
        }"#,
    );

    // `manage.history: 1` limits history to 1 row; `manage.hosts: ["local"]` avoids bus dial.
    let (out, res) = env.run(&["manage", "view", "--only", "history", "--json"]);
    res.unwrap();
    let v: serde_json::Value = serde_json::from_str(&out).unwrap();
    assert_eq!(v["hosts"].as_array().unwrap().len(), 1);
    assert_eq!(v["hosts"][0]["history"].as_array().unwrap().len(), 1);

    // `--history 3` overrides `manage.history: 1`, and `--local` does NOT conflict with `manage.hosts`.
    let (out, res) = env.run(&[
        "manage",
        "view",
        "--local",
        "--history",
        "3",
        "--only",
        "history",
        "--json",
    ]);
    res.unwrap();
    let v: serde_json::Value = serde_json::from_str(&out).unwrap();
    assert_eq!(v["hosts"][0]["history"].as_array().unwrap().len(), 3);

    // `--hosts ""` clears `manage.hosts` without erroring (falls back to local + trusted peers).
    let (_out, res) = env.run(&[
        "manage",
        "view",
        "--hosts",
        "",
        "--usage-budget",
        "",
        "--only",
        "agents",
        "--json",
    ]);
    res.unwrap();

    // `manage.backup_keep: 1` deletes older backups automatically; `--keep 0` overrides to keep all.
    let (_out, res) = env.run(&["manage", "backup"]);
    res.unwrap();
    let (_out, res) = env.run(&["manage", "backup"]);
    res.unwrap();
    let backups_dir = env.dir.path().join("backups");
    let count_backups = || {
        std::fs::read_dir(&backups_dir)
            .unwrap()
            .filter_map(Result::ok)
            .filter(|e| e.file_name().to_string_lossy().ends_with(".db"))
            .count()
    };
    assert_eq!(
        count_backups(),
        1,
        "manage.backup_keep=1 should retain 1 backup"
    );

    let (_out, res) = env.run(&["manage", "backup", "--keep", "0"]);
    res.unwrap();
    assert_eq!(
        count_backups(),
        2,
        "--keep 0 must override manage.backup_keep=1 and keep all backups"
    );
}

#[test]
fn run_config_limits_no_limit_ok_and_flag_overrides() {
    let mut env = TestEnv::new();
    env.no_bus();
    env.ctx.run_systemd = Some(String::new()); // force no-scope path without touching host systemd

    let script = env.dir.path().join("ok.sh");
    std::fs::write(&script, "#!/bin/sh\nexit 0\n").unwrap();
    let script_str = script.to_string_lossy().into_owned();

    // With `run.memory_max` set and `run.no_limit_ok: false`, no-scope run refuses.
    write_config(
        &env,
        r#"{"run":{"memory_max":"24G","protect_termd":false,"no_limit_ok":false}}"#,
    );
    let (_out, res) = env.run(&["run", &script_str]);
    let err = res.expect_err("configured memory_max without scope or no_limit_ok must fail");
    assert!(
        format!("{err:#}").contains("not run") || format!("{err:#}").contains("24G"),
        "unexpected error: {err:#}"
    );

    // `--memory-max ""` clears configured memory_max so the job runs plainly.
    let (_out, res) = env.run(&["run", "--memory-max", "", &script_str]);
    res.expect("--memory-max '' must clear configured limit and succeed");

    // `run.no_limit_ok: true` allows the job to run even with `run.memory_max` set.
    write_config(
        &env,
        r#"{"run":{"memory_max":"24G","protect_termd":false,"no_limit_ok":true}}"#,
    );
    let (_out, res) = env.run(&["run", &script_str]);
    res.expect("config run.no_limit_ok:true must allow running without scope");

    // `--no-limit-ok=false` negates `run.no_limit_ok: true` and refuses again.
    let (_out, res) = env.run(&["run", "--no-limit-ok=false", &script_str]);
    res.expect_err("--no-limit-ok=false must override config run.no_limit_ok:true");
}

#[test]
fn spawn_local_and_remote_config_defaults_and_provenance() {
    let mut env = TestEnv::with_termd();
    write_config(
        &env,
        r#"{
            "backend": "claude",
            "spawn": {
                "effort": "high",
                "models": {"claude": "opus"}
            }
        }"#,
    );

    // 1. Local spawn uses config `spawn.models.claude` and `spawn.effort` and prints sources.
    let (out, res) = env.run(&["spawn", "w1"]);
    res.unwrap_or_else(|e| panic!("local spawn w1: {e:#}"));
    assert!(
        out.contains("It runs on model opus (config) at effort high (config)."),
        "expected model+effort with (config) provenance, got:\n{out}"
    );

    // 2. Explicit `--model sonnet` overrides model while effort still comes from config.
    let (out, res) = env.run(&["spawn", "w2", "--model", "sonnet"]);
    res.unwrap_or_else(|e| panic!("local spawn w2: {e:#}"));
    assert!(
        out.contains("It runs on model sonnet (--model) at effort high (config)."),
        "expected mixed provenance, got:\n{out}"
    );

    // 3. Explicit `--model ""` and `--effort ""` clear configured defaults.
    let (out, res) = env.run(&["spawn", "w3", "--model", "", "--effort", ""]);
    res.unwrap_or_else(|e| panic!("local spawn w3: {e:#}"));
    assert!(
        !out.contains("It runs on model") && !out.contains("It runs at effort"),
        "empty flags must clear config defaults, got:\n{out}"
    );

    // 4. Remote spawn: caller's config (`opus` / `high`) does NOT apply; target host's
    //    live config (`sonnet` / `low`) applies and prints `(<host> config)`.
    if env.serve_as_h1().is_none() {
        return; // skip remote check if agent-busd isn't built in this environment
    }
    let mut remote_live = env.service().config().clone();
    remote_live.spawn.effort = "low".into();
    remote_live
        .spawn
        .models
        .insert("claude".into(), "sonnet".into());
    env.service().update_live_config(remote_live);

    let cwd = env.dir.path().to_string_lossy().into_owned();
    let (out, res) = env.run(&["spawn", "r1@h1", "--cwd", &cwd]);
    res.unwrap_or_else(|e| panic!("remote spawn r1@h1: {e:#}"));
    assert!(
        out.contains("It runs on model sonnet (h1 config) at effort low (h1 config)."),
        "remote spawn must use target host config and print (h1 config), got:\n{out}"
    );

    // Explicit `--model haiku` on remote spawn wins (`--model`), while omitted effort uses `h1 config`.
    let (out, res) = env.run(&["spawn", "r2@h1", "--cwd", &cwd, "--model", "haiku"]);
    res.unwrap_or_else(|e| panic!("remote spawn r2@h1: {e:#}"));
    assert!(
        out.contains("It runs on model haiku (--model) at effort low (h1 config)."),
        "remote spawn with --model must show (--model) and (h1 config), got:\n{out}"
    );

    // Ensure `Arc` import stays clean across feature sets.
    let _ = Arc::strong_count(env.service());
}
