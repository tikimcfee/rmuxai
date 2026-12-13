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
    assert_eq!(
        v["warnings"],
        serde_json::json!([]),
        "warnings array must always be serialized in --json"
    );
    let settings = v["settings"].as_array().unwrap();
    let find = |k: &str| settings.iter().find(|s| s["key"] == k).unwrap();
    assert_eq!(find("quiet")["value"], false);
    assert_eq!(find("quiet")["source"], "default");
    assert_eq!(find("default_scrollback")["default"], 500);
    assert_eq!(find("manage.stale_days")["value"], 14);
    assert_eq!(find("manage.history")["value"], 200);
    assert_eq!(find("manage.backup_keep")["value"], 0);
    assert!(
        settings
            .iter()
            .all(|s| s["key"] != "run.protect_termd" && s["key"] != "run.no_limit_ok"),
        "protect_termd and no_limit_ok must stay flag-only"
    );

    let (human, res) = env.run(&["config"]);
    res.unwrap();
    assert!(human.contains("not found; using defaults"), "{human}");
    assert!(
        human.contains("DEFAULT"),
        "human table must include DEFAULT column:\n{human}"
    );
    assert!(
        human.contains("claude_projects_dir") && human.contains("(auto)"),
        "{human}"
    );

    // `Some("")` for discovery dir renders as `(disabled)` distinct from `None` `(auto)`.
    write_config(&env, r#"{"claude_projects_dir":""}"#);
    let (human2, res) = env.run(&["config"]);
    res.unwrap();
    assert!(
        human2.contains("(disabled)") && human2.contains("(auto)"),
        "expected (disabled) value and (auto) default for claude_projects_dir:\n{human2}"
    );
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
            "run": {"memory_high": "20G", "memory_max": "24G", "memory_swap_max": "0", "protect_termd": false, "bogus_run": 1},
            "manage": {"stale_days": 7, "history": 50, "hosts": ["hub"], "usage_budget": "1s", "backup_keep": 3},
            "spawn": {"effort": "high", "models": {"claude": "opus"}},
            "focus": {"for_bot": "phone"}
        }"#,
    );

    // Unknown keys warn on stderr EVEN when `quiet: true` in config.json (including flag-only run.protect_termd).
    let (out, res) = env.run(&["config", "--json"]);
    res.unwrap();
    let err = env.take_err();
    assert!(
        err.contains("unknown config key \"unknown_top_key\""),
        "expected warning even with quiet:true, got: {err}"
    );
    assert!(
        err.contains("unknown config key \"run.protect_termd\""),
        "expected warning for flag-only run.protect_termd, got: {err}"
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
    assert_eq!(find("run.memory_high")["value"], "20G");
    assert_eq!(find("run.memory_max")["value"], "24G");
    assert_eq!(find("run.memory_swap_max")["value"], "0");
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

    // Empty `--backend ""` or `--termd-ns ""` does NOT falsely report `source: "flag"`.
    let (out3, res3) = env.run(&["config", "--json", "--backend", "", "--termd-ns", ""]);
    res3.unwrap();
    let v3: serde_json::Value = serde_json::from_str(&out3).unwrap();
    let settings3 = v3["settings"].as_array().unwrap();
    let find3 = |k: &str| settings3.iter().find(|s| s["key"] == k).unwrap();
    assert_eq!(find3("backend")["value"], "claude");
    assert_eq!(find3("backend")["source"], "config");
    assert_eq!(find3("termd_namespace")["source"], "default");
}

#[test]
fn backend_config_file_has_no_unknown_warnings_and_names_file_on_error() {
    let mut env = TestEnv::new();
    let be_path = env.dir.path().join("custom-backend.json");
    std::fs::write(
        &be_path,
        r#"{"name":"custom","command":"echo","args":["hi"],"prompt_pattern":"> "}"#,
    )
    .unwrap();
    let be_str = be_path.to_string_lossy().into_owned();
    let (out, res) = env.run(&["config", "--backend-config", &be_str, "--json"]);
    res.unwrap();
    let err = env.take_err();
    assert!(
        !err.contains("unknown config key"),
        "--backend-config must not warn on stderr: {err}"
    );
    let v: serde_json::Value = serde_json::from_str(&out).unwrap();
    assert_eq!(
        v["warnings"],
        serde_json::json!([]),
        "--backend-config must not leak unknown-key warnings into JSON: {v}"
    );

    // Invalid value in `--backend-config` names BOTH the file path and dotted key.
    let bad_path = env.dir.path().join("bad-app.json");
    std::fs::write(&bad_path, r#"{"manage":{"stale_days":-5}}"#).unwrap();
    let bad_str = bad_path.to_string_lossy().into_owned();
    let (_out, res) = env.run(&["config", "--backend-config", &bad_str]);
    let err = format!("{:#}", res.expect_err("negative stale_days must fail"));
    assert!(
        err.contains("bad-app.json") && err.contains("manage.stale_days"),
        "expected file path and key in error, got: {err}"
    );
}

#[test]
fn quiet_config_and_quiet_false_override_hints() {
    let mut env = TestEnv::new();
    env.no_bus();
    env.ctx.set_termd(Arc::new(super::testenv::NoTerm));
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
    env.ctx.set_termd(Arc::new(super::testenv::NoTerm));

    // Seed 3 command-log rows so `--history` / `manage.history` visibly truncates.
    for cmd in ["list", "status", "version"] {
        let mut rec = agent_store::CommandRecord {
            args: vec![cmd.to_string()],
            started_at: agent_store::Time::now(),
            ..Default::default()
        };
        env.store().log_command(&mut rec).unwrap();
    }

    // Seed an old Claude transcript so `manage.stale_days` visibly flags it stale.
    let proj_dir = env.dir.path().join("claude-projects").join("-tmp-work");
    std::fs::create_dir_all(&proj_dir).unwrap();
    let tx_path = proj_dir.join("11111111-1111-1111-1111-111111111111.jsonl");
    std::fs::write(
        &tx_path,
        "{\"type\":\"user\",\"cwd\":\"/tmp/work\",\"message\":{\"role\":\"user\",\"content\":\"hi\"}}\n",
    )
    .unwrap();
    // Set mtime to 10 days ago.
    let ten_days_ago = std::time::SystemTime::now() - std::time::Duration::from_secs(10 * 86400);
    std::fs::OpenOptions::new()
        .write(true)
        .open(&tx_path)
        .unwrap()
        .set_modified(ten_days_ago)
        .unwrap();
    let claude_dir_str = env
        .dir
        .path()
        .join("claude-projects")
        .to_string_lossy()
        .into_owned();

    write_config(
        &env,
        &format!(
            r#"{{
                "claude_projects_dir": {claude_dir_str:?},
                "agy_brain_dir": "",
                "kimi_sessions_dir": "",
                "manage": {{
                    "history": 1,
                    "hosts": ["local"],
                    "stale_days": 5,
                    "usage_budget": "500us",
                    "backup_keep": 1
                }}
            }}"#
        ),
    );

    // `manage.history: 1` limits history; `manage.stale_days: 5` flags the 10-day-old session stale;
    // `manage.usage_budget: "500us"` parses cleanly with the unified Go duration parser.
    let (out, res) = env.run(&["manage", "view", "--only", "history,sessions", "--json"]);
    res.unwrap();
    let v: serde_json::Value = serde_json::from_str(&out).unwrap();
    assert_eq!(v["hosts"].as_array().unwrap().len(), 1);
    assert_eq!(v["hosts"][0]["history"].as_array().unwrap().len(), 1);
    let sessions = v["hosts"][0]["sessions"].as_array().unwrap();
    assert_eq!(sessions.len(), 1, "expected seeded session: {v}");
    assert_eq!(
        sessions[0]["stale"], true,
        "manage.stale_days=5 must flag 10d session stale"
    );

    // `--stale-days 0` overrides `manage.stale_days: 5`; `--history 3` overrides `manage.history: 1`;
    // `--local` does NOT conflict with `manage.hosts`.
    let (out, res) = env.run(&[
        "manage",
        "view",
        "--local",
        "--history",
        "3",
        "--stale-days",
        "0",
        "--usage-budget",
        "0",
        "--only",
        "history,sessions",
        "--json",
    ]);
    res.unwrap();
    let v: serde_json::Value = serde_json::from_str(&out).unwrap();
    assert_eq!(v["hosts"][0]["history"].as_array().unwrap().len(), 3);
    assert_eq!(
        v["hosts"][0]["sessions"][0]["stale"], false,
        "--stale-days 0 must override manage.stale_days=5"
    );

    // `--hosts ""` clears `manage.hosts`, and `+2s` / `""` both parse cleanly for `--usage-budget`.
    for budget in ["+2s", ""] {
        let (_out, res) = env.run(&[
            "manage",
            "view",
            "--hosts",
            "",
            "--usage-budget",
            budget,
            "--only",
            "agents",
            "--json",
        ]);
        res.unwrap_or_else(|e| panic!("--usage-budget {budget:?} failed: {e:#}"));
    }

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
fn run_config_limits_and_flag_overrides() {
    let mut env = TestEnv::new();
    env.no_bus();
    env.ctx.run_systemd = Some(String::new()); // force no-scope path without touching host systemd

    let script = env.dir.path().join("ok.sh");
    std::fs::write(&script, "#!/bin/sh\nexit 0\n").unwrap();
    let script_str = script.to_string_lossy().into_owned();

    // All three `run.memory_*` keys set in config -> no-scope run refuses and names all three keys.
    write_config(
        &env,
        r#"{"run":{"memory_high":"20G","memory_max":"24G","memory_swap_max":"0"}}"#,
    );
    let (_out, res) = env.run(&["run", &script_str]);
    let err = format!(
        "{:#}",
        res.expect_err("configured limits without scope must fail")
    );
    for key in ["run.memory_high", "run.memory_max", "run.memory_swap_max"] {
        assert!(err.contains(key), "limit error must name {key}, got: {err}");
    }

    // Clearing all three with `--memory-* ""` restores default no-scope run.
    let (_out, res) = env.run(&[
        "run",
        "--memory-high",
        "",
        "--memory-max",
        "",
        "--memory-swap-max",
        "",
        &script_str,
    ]);
    res.expect("clearing all three configured memory limits must succeed");

    // CLI `--no-limit-ok` overrides failure (flag-only); CLI `--memory-max infinity` is accepted.
    let (_out, res) = env.run(&[
        "run",
        "--memory-max",
        "infinity",
        "--no-limit-ok",
        &script_str,
    ]);
    res.expect("--memory-max infinity --no-limit-ok must succeed via CLI flag");

    // `run.no_limit_ok: true` in config.json is ignored (flag-only), so run still fails.
    write_config(&env, r#"{"run":{"memory_max":"24G","no_limit_ok":true}}"#);
    let (_out, res) = env.run(&["run", &script_str]);
    res.expect_err("run.no_limit_ok in config.json must be ignored (flag-only)");
}

#[test]
fn spawn_local_remote_resume_and_conflict_config_behavior() {
    let mut env = TestEnv::new();
    env.ctx.set_termd(Arc::new(super::testenv::NoTerm));

    // Explicit `--effort high` against configured `agy` model-with-effort names `spawn.models.agy`.
    write_config(
        &env,
        r#"{
            "backend": "agy",
            "spawn": {
                "models": {"agy": "gemini-3.8-flash-medium"}
            }
        }"#,
    );
    let (_out, res) = env.run(&["spawn", "conflict1", "--effort", "high"]);
    let err = format!(
        "{:#}",
        res.expect_err("explicit --effort + model-with-effort must fail")
    );
    assert!(
        err.contains("spawn.models.agy"),
        "conflict error must name config key spawn.models.agy, got: {err}"
    );

    // Now test live local, resume, and remote spawns with a real test termd.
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

    // 4. `--resume <transcript>` must NOT apply config.json `spawn.models` / `spawn.effort`.
    let resume_dir = env.dir.path().join("resume-proj");
    std::fs::create_dir_all(&resume_dir).unwrap();
    let resume_cwd = resume_dir.to_string_lossy().into_owned();
    let tx_file = env
        .dir
        .path()
        .join("22222222-2222-2222-2222-222222222222.jsonl");
    std::fs::write(
        &tx_file,
        format!(
            "{{\"type\":\"user\",\"cwd\":{resume_cwd:?},\"message\":{{\"role\":\"user\",\"content\":\"hi\"}}}}\n"
        ),
    )
    .unwrap();
    let tx_str = tx_file.to_string_lossy().into_owned();
    let (out, res) = env.run(&["spawn", "w-resumed", "--resume", &tx_str]);
    res.unwrap_or_else(|e| panic!("resume spawn: {e:#}"));
    assert!(
        !out.contains("It runs on model") && !out.contains("It runs at effort"),
        "--resume must not pick up config.json spawn.models/effort, got:\n{out}"
    );

    // 5. Remote spawn: caller's config (`opus` / `high`) does NOT apply; target host's
    //    live config (`sonnet` / `low`) applies and prints `(<host> config)`.
    if env.serve_as_h1().is_none() {
        return;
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

    let _ = Arc::strong_count(env.service());
}

#[test]
fn config_check_verifies_presence_and_zero_warnings() {
    let mut env = TestEnv::new();

    // Missing config.json fails both human and --json modes.
    let (out, res) = env.run(&["config", "check"]);
    assert!(
        out.is_empty(),
        "missing config should not print clean: {out}"
    );
    let err = format!("{:#}", res.expect_err("missing config.json must fail"));
    assert!(err.contains("not found"), "expected not-found error: {err}");

    let (json_out, res) = env.run(&["config", "check", "--json"]);
    assert!(
        res.is_err(),
        "missing config.json --json must exit non-zero"
    );
    let v: serde_json::Value = serde_json::from_str(&json_out).unwrap();
    assert_eq!(v["ok"], false);
    assert_eq!(v["exists"], false);
    assert_eq!(v["warnings"], serde_json::json!([]));

    // Valid config.json with zero warnings passes cleanly.
    write_config(&env, r#"{"quiet": false, "backend": "claude"}"#);
    let (out, res) = env.run(&["config", "check"]);
    res.unwrap();
    assert!(
        out.contains("config-check: clean"),
        "expected clean summary, got: {out}"
    );
    let (json_out, res) = env.run(&["config", "check", "--json"]);
    res.unwrap();
    let v: serde_json::Value = serde_json::from_str(&json_out).unwrap();
    assert_eq!(v["ok"], true);
    assert_eq!(v["exists"], true);
    assert_eq!(v["warnings"], serde_json::json!([]));

    // Unknown key causes config check to fail even though config.json exists.
    write_config(&env, r#"{"backend": "claude", "bogus_key": 1}"#);
    let (_out, res) = env.run(&["config", "check"]);
    let err = format!("{:#}", res.expect_err("unknown key must fail config check"));
    assert!(
        err.contains("bogus_key"),
        "expected warning detail in error: {err}"
    );
    let (json_out, res) = env.run(&["config", "check", "--json"]);
    assert!(res.is_err(), "warnings must fail config check --json");
    let v: serde_json::Value = serde_json::from_str(&json_out).unwrap();
    assert_eq!(v["ok"], false);
    assert_eq!(v["exists"], true);
    assert_eq!(v["warnings"].as_array().unwrap().len(), 1);
}
