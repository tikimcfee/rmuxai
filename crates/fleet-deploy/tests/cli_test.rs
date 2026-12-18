//! CLI integration tests for `fleet-deploy`.

use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;

use fleet_deploy::config::{Strategy, load_config};
use fleet_deploy::format::{format_deploy, format_plan, format_status, format_validation};
use fleet_deploy::runner::{
    ActionKind, BuildReport, DeployEntryReport, DeployOutcome, DeployPlan, DeployReport,
    DriftState, PackageStatus, PlannedBuild, PlannedDeploy, PreflightResult, StatusReport,
};
use tempfile::TempDir;

fn bin_path() -> &'static str {
    env!("CARGO_BIN_EXE_fleet-deploy")
}

fn example_toml_path() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../..")
        .join("docs/fleet-deploy.example.toml")
}

fn cli_cmd(home: &Path) -> Command {
    let mut cmd = Command::new(bin_path());
    cmd.env("HOME", home);
    cmd
}

#[test]
fn example_config_parses_and_validates_cleanly() {
    let path = example_toml_path();
    let cfg = load_config(&path).expect("docs/fleet-deploy.example.toml must validate");
    assert!(cfg.packages.contains_key("agy"));
    assert!(cfg.packages.contains_key("rmuxai"));
    assert!(cfg.packages.contains_key("device-app"));
    assert!(cfg.endpoints.contains_key("hub"));
    assert!(cfg.endpoints.contains_key("laptop"));
    assert!(cfg.endpoints.contains_key("phone"));
    assert!(cfg.endpoints.contains_key("tablet"));
    assert!(!cfg.endpoints["hub"].enabled);
    assert!(!cfg.endpoints["laptop"].enabled);
    assert!(!cfg.endpoints["phone"].enabled);
    assert!(!cfg.endpoints["tablet"].enabled);
}

#[test]
fn help_and_version_exit_zero_and_list_expected_flags() {
    let home = TempDir::new().unwrap();

    let out = cli_cmd(home.path()).arg("--help").output().unwrap();
    assert_eq!(out.status.code(), Some(0));
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert!(stdout.contains("--config"));
    assert!(stdout.contains("--json"));
    assert!(stdout.contains("status"));
    assert!(stdout.contains("plan"));
    assert!(stdout.contains("push"));
    assert!(stdout.contains("validate"));
    assert!(stdout.contains("init"));

    let push_help = cli_cmd(home.path())
        .args(["push", "--help"])
        .output()
        .unwrap();
    assert_eq!(push_help.status.code(), Some(0));
    let push_stdout = String::from_utf8_lossy(&push_help.stdout);
    assert!(push_stdout.contains("--apply"));
    assert!(push_stdout.contains("--endpoint"));
    assert!(push_stdout.contains("--package"));
    assert!(push_stdout.contains("--rev"));
    assert!(push_stdout.contains("--skip-build"));
    assert!(push_stdout.contains("--no-restart"));
    assert!(push_stdout.contains("--continue-on-error"));

    let version = cli_cmd(home.path()).arg("--version").output().unwrap();
    assert_eq!(version.status.code(), Some(0));
    assert!(String::from_utf8_lossy(&version.stdout).contains("fleet-deploy"));
}

#[test]
fn unknown_flag_and_missing_subcommand_exit_two() {
    let home = TempDir::new().unwrap();

    let out = cli_cmd(home.path())
        .arg("--does-not-exist")
        .output()
        .unwrap();
    assert_eq!(out.status.code(), Some(2));

    let out_none = cli_cmd(home.path()).output().unwrap();
    assert_eq!(out_none.status.code(), Some(2));
}

#[test]
fn init_creates_parent_dirs_refuses_overwrite_and_supports_force_and_json() {
    let home = TempDir::new().unwrap();
    let target = home.path().join("nested/dir/endpoints.toml");

    // Initial write succeeds and matches docs/fleet-deploy.example.toml.
    let out = cli_cmd(home.path())
        .args(["init", "--output", target.to_str().unwrap()])
        .output()
        .unwrap();
    assert_eq!(
        out.status.code(),
        Some(0),
        "stderr: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert!(stdout.contains("Wrote example config"));
    assert!(target.exists());

    let written = fs::read_to_string(&target).unwrap();
    let canonical = fs::read_to_string(example_toml_path()).unwrap();
    assert_eq!(written, canonical);

    // Second write without --force refuses and leaves custom edits untouched.
    fs::write(&target, "# custom marker\n").unwrap();
    let refuse = cli_cmd(home.path())
        .args(["init", "--output", target.to_str().unwrap()])
        .output()
        .unwrap();
    assert_eq!(refuse.status.code(), Some(1));
    assert!(String::from_utf8_lossy(&refuse.stderr).contains("--force"));
    assert_eq!(fs::read_to_string(&target).unwrap(), "# custom marker\n");

    // --force with --json overwrites cleanly.
    let forced = cli_cmd(home.path())
        .args([
            "init",
            "--output",
            target.to_str().unwrap(),
            "--force",
            "--json",
        ])
        .output()
        .unwrap();
    assert_eq!(forced.status.code(), Some(0));
    let json: serde_json::Value = serde_json::from_slice(&forced.stdout).unwrap();
    assert_eq!(json["written"], true);
    assert_eq!(json["overwritten"], true);
    assert_eq!(fs::read_to_string(&target).unwrap(), canonical);

    // Generated file validates cleanly via `fleet-deploy validate`.
    let val = cli_cmd(home.path())
        .args(["--config", target.to_str().unwrap(), "validate"])
        .output()
        .unwrap();
    assert_eq!(
        val.status.code(),
        Some(0),
        "stderr: {}",
        String::from_utf8_lossy(&val.stderr)
    );
    let val_out = String::from_utf8_lossy(&val.stdout);
    assert!(val_out.contains("(valid)"));
    assert!(val_out.contains("hub"));
    assert!(val_out.contains("laptop"));
    assert!(val_out.contains("phone"));
    assert!(val_out.contains("tablet"));
}

#[test]
fn validate_human_and_json_resolve_bus_ssh_fallback_and_topo_order() {
    let home = TempDir::new().unwrap();
    let ssh_map_path = home.path().join("bus-ssh.json");
    fs::write(
        &ssh_map_path,
        r#"{"phone": "phone-alias", "laptop": "laptop-lan"}"#,
    )
    .unwrap();

    let cfg_path = home.path().join("endpoints.toml");
    fs::write(
        &cfg_path,
        format!(
            r#"
[defaults]
bus_ssh_json = "{}"

[packages.rmuxai]
depends_on = ["agy"]

[packages.rmuxai.builds.linux-arm64]
cmd = "make arm64"
outputs = [{{ src = "bin/agent", dst = "agent" }}]

[packages.agy]

[endpoints.phone]
transport = "ssh"
target = "linux-arm64"
bin_dir = "~/.local/bin"

[endpoints.phone.packages.rmuxai]
strategy = "push"

[endpoints.laptop]
transport = "g3d-aqua"
g3d_ns = "agents"

[endpoints.laptop.packages.agy]
strategy = "command"
cmd = "agy update"
"#,
            ssh_map_path.display()
        ),
    )
    .unwrap();

    // Human output
    let out = cli_cmd(home.path())
        .args(["--config", cfg_path.to_str().unwrap(), "validate"])
        .output()
        .unwrap();
    assert_eq!(
        out.status.code(),
        Some(0),
        "stderr: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let text = String::from_utf8_lossy(&out.stdout);
    assert!(text.contains("phone-alias (bus/ssh.json)"));
    assert!(text.contains("laptop-lan (bus/ssh.json)"));
    assert!(text.find("1. agy").unwrap() < text.find("2. rmuxai").unwrap());

    // JSON output (with --json passed after subcommand to test global flag)
    let out_json = cli_cmd(home.path())
        .args(["validate", "--config", cfg_path.to_str().unwrap(), "--json"])
        .output()
        .unwrap();
    assert_eq!(out_json.status.code(), Some(0));
    let val: serde_json::Value = serde_json::from_slice(&out_json.stdout).unwrap();
    assert_eq!(val["valid"], true);
    assert_eq!(val["packages_order"], serde_json::json!(["agy", "rmuxai"]));

    let endpoints = val["endpoints"].as_array().unwrap();
    let phone = endpoints.iter().find(|e| e["name"] == "phone").unwrap();
    assert_eq!(phone["ssh_dest"], "phone-alias");
    assert_eq!(phone["transport"], "ssh");

    let laptop = endpoints.iter().find(|e| e["name"] == "laptop").unwrap();
    assert_eq!(laptop["ssh_dest"], "laptop-lan");
    assert_eq!(laptop["transport"], "g3d-aqua");
    assert_eq!(laptop["g3d_ns"], "agents");
}

#[test]
fn invalid_or_missing_config_and_bad_rev_exit_two() {
    let home = TempDir::new().unwrap();

    // Missing config file -> exit 2
    let missing = home.path().join("nope.toml");
    let out = cli_cmd(home.path())
        .args(["--config", missing.to_str().unwrap(), "validate"])
        .output()
        .unwrap();
    assert_eq!(out.status.code(), Some(2));
    assert!(String::from_utf8_lossy(&out.stderr).contains("reading fleet-deploy config"));

    // Invalid TOML -> exit 2
    let bad_toml = home.path().join("bad.toml");
    fs::write(&bad_toml, "not = [valid toml").unwrap();
    let out_toml = cli_cmd(home.path())
        .args(["--config", bad_toml.to_str().unwrap(), "validate"])
        .output()
        .unwrap();
    assert_eq!(out_toml.status.code(), Some(2));

    // Dependency cycle -> exit 2
    let cycle_toml = home.path().join("cycle.toml");
    fs::write(
        &cycle_toml,
        r#"
[packages.a]
depends_on = ["b"]
[packages.b]
depends_on = ["a"]
"#,
    )
    .unwrap();
    let out_cycle = cli_cmd(home.path())
        .args(["--config", cycle_toml.to_str().unwrap(), "validate"])
        .output()
        .unwrap();
    assert_eq!(out_cycle.status.code(), Some(2));
    assert!(String::from_utf8_lossy(&out_cycle.stderr).contains("cycle"));

    // Corrupt bus/ssh.json -> exit 2
    let bad_ssh = home.path().join("bad-ssh.json");
    fs::write(&bad_ssh, "{not valid json").unwrap();
    let cfg_bad_ssh = home.path().join("cfg-bad-ssh.toml");
    fs::write(
        &cfg_bad_ssh,
        format!("[defaults]\nbus_ssh_json = \"{}\"\n", bad_ssh.display()),
    )
    .unwrap();
    let out_ssh = cli_cmd(home.path())
        .args(["--config", cfg_bad_ssh.to_str().unwrap(), "validate"])
        .output()
        .unwrap();
    assert_eq!(out_ssh.status.code(), Some(2));

    // Invalid --rev on plan and push -> exit 2
    let out_rev_plan = cli_cmd(home.path())
        .args([
            "--config",
            example_toml_path().to_str().unwrap(),
            "plan",
            "--rev",
            "abc;rm -rf /",
        ])
        .output()
        .unwrap();
    assert_eq!(out_rev_plan.status.code(), Some(2));

    let out_rev_push = cli_cmd(home.path())
        .args([
            "--config",
            example_toml_path().to_str().unwrap(),
            "push",
            "--rev",
            "../evil",
        ])
        .output()
        .unwrap();
    assert_eq!(out_rev_push.status.code(), Some(2));

    // Unset HOME with no --config -> exit 2
    let out_no_home = Command::new(bin_path())
        .env_remove("HOME")
        .arg("validate")
        .output()
        .unwrap();
    assert_eq!(out_no_home.status.code(), Some(2));
}

#[test]
fn formatters_integration_smoke() {
    let status = StatusReport {
        entries: vec![PackageStatus {
            endpoint: "hub".to_string(),
            package: "rmuxai".to_string(),
            strategy: Strategy::Push,
            reachable: true,
            drift: DriftState::Unbuilt,
            desired_rev: Some("deadbee".to_string()),
            installed_version: None,
            preflights: vec![],
            detail: Some("bin/agent missing".to_string()),
        }],
    };
    let s_out = format_status(&status);
    assert!(s_out.contains("unbuilt"));
    assert!(s_out.contains("bin/agent missing"));

    let plan = DeployPlan {
        builds: vec![PlannedBuild {
            package: "rmuxai".to_string(),
            target: "linux-x86_64".to_string(),
            cmd: "make build".to_string(),
            cwd: Some("~/dev/rmuxai".to_string()),
            skipped: false,
        }],
        items: vec![PlannedDeploy {
            endpoint: "hub".to_string(),
            package: "rmuxai".to_string(),
            strategy: Strategy::Push,
            action: ActionKind::Apply,
            desired_rev: Some("deadbee".to_string()),
            preflights: vec![],
            steps: vec!["push agent -> ~/.local/bin/agent".to_string()],
            reason: None,
        }],
    };
    let p_out = format_plan(&plan);
    assert!(p_out.contains("Builds:"));
    assert!(p_out.contains("Plan:"));

    let deploy = DeployReport {
        apply: true,
        builds: vec![BuildReport {
            package: "rmuxai".to_string(),
            target: "linux-x86_64".to_string(),
            cmd: "make build".to_string(),
            skipped: false,
            succeeded: true,
            error: None,
            duration_ms: 500,
        }],
        entries: vec![DeployEntryReport {
            endpoint: "hub".to_string(),
            package: "rmuxai".to_string(),
            strategy: Strategy::Push,
            outcome: DeployOutcome::Deployed,
            desired_rev: Some("deadbee".to_string()),
            version_after: Some("agent 0.2.0 deadbee".to_string()),
            preflights: vec![PreflightResult {
                name: "agy-version".to_string(),
                passed: true,
                detail: "1.6.0 >= 1.6.0".to_string(),
            }],
            actions_taken: vec!["pushed agent".to_string()],
            error: None,
            duration_ms: 250,
        }],
    };
    let d_out = format_deploy(&deploy);
    assert!(d_out.contains("1 deployed"));

    let cfg = load_config(&example_toml_path()).unwrap();
    let v_out = format_validation(&example_toml_path(), &cfg, &BTreeMap::new());
    assert!(v_out.contains("Packages (deploy order):"));
    assert!(v_out.contains("Endpoints:"));
}

#[test]
fn e2e_local_status_plan_push_dry_run_apply_and_idempotent() {
    use std::os::unix::fs::PermissionsExt as _;

    let tmp = tempfile::tempdir().unwrap();
    let repo = tmp.path().join("repo");
    let bin_dir = tmp.path().join("bin");
    let restart_marker = tmp.path().join("restarted.txt");
    std::fs::create_dir_all(&repo).unwrap();

    // Minimal git repo with one clean commit.
    for args in [
        vec!["init", "-q"],
        vec!["config", "user.email", "noreply@example.com"],
        vec!["config", "user.name", "Test User"],
    ] {
        let st = Command::new("git")
            .args(&args)
            .current_dir(&repo)
            .status()
            .unwrap();
        assert!(st.success(), "git {args:?}");
    }
    std::fs::write(repo.join(".gitignore"), "out/\n").unwrap();
    std::fs::write(repo.join("version.txt"), "v1\n").unwrap();
    for args in [
        vec!["add", ".gitignore", "version.txt"],
        vec!["commit", "-q", "-m", "initial"],
    ] {
        let st = Command::new("git")
            .args(&args)
            .current_dir(&repo)
            .status()
            .unwrap();
        assert!(st.success(), "git {args:?}");
    }

    let cfg_path = tmp.path().join("endpoints.toml");
    let build_cmd =
        "mkdir -p out && (echo '#!/bin/sh'; echo echo demo-$(cat version.txt)) > out/demo";
    let toml_text = format!(
        r#"
[defaults]
bus_ssh_json = "{missing_ssh}"

[packages.demo]
repo = "{repo}"
require_clean = true
version_cmd = "{bin}/demo"

[packages.demo.builds.linux-x86_64]
cmd = "{build_cmd}"
outputs = [
  {{ src = "out/demo", dst = "demo", mode = "0755" }},
]

[endpoints.hub]
transport = "local"
target = "linux-x86_64"
bin_dir = "{bin}"

[endpoints.hub.packages.demo]
strategy = "push"

[[endpoints.hub.packages.demo.preflight]]
name = "min-tool"
cmd = "echo 1.6.0"
min_version = "1.6.0"

[endpoints.hub.packages.demo.post_install]
verify_cmd = """printf '%s\n' '{{"exists":true,"warnings":[]}}'"""
expect_json_empty_warnings = true
restart_cmd = "echo restarted >> {marker}"
health_cmd = "{bin}/demo"
"#,
        missing_ssh = tmp.path().join("no-ssh.json").display(),
        repo = repo.display(),
        bin = bin_dir.display(),
        build_cmd = build_cmd,
        marker = restart_marker.display(),
    );
    std::fs::write(&cfg_path, toml_text).unwrap();

    let run_cli = |args: &[&str]| cli_cmd(tmp.path()).args(args).output().unwrap();
    let stderr_str = |o: &std::process::Output| String::from_utf8_lossy(&o.stderr).into_owned();

    // 1. status --json -> unbuilt
    let st = run_cli(&["--config", cfg_path.to_str().unwrap(), "--json", "status"]);
    assert_eq!(st.status.code(), Some(0), "stderr={}", stderr_str(&st));
    let v: serde_json::Value = serde_json::from_slice(&st.stdout).unwrap();
    assert_eq!(v["entries"][0]["drift"], "unbuilt");

    // 2. plan --json -> 1 build, 1 apply
    let pl = run_cli(&["--config", cfg_path.to_str().unwrap(), "--json", "plan"]);
    assert_eq!(pl.status.code(), Some(0), "stderr={}", stderr_str(&pl));
    let pv: serde_json::Value = serde_json::from_slice(&pl.stdout).unwrap();
    assert_eq!(pv["builds"].as_array().unwrap().len(), 1);
    assert_eq!(pv["items"][0]["action"], "apply");

    // 3. push (default dry-run) -> zero side effects
    let dry = run_cli(&["--config", cfg_path.to_str().unwrap(), "--json", "push"]);
    assert_eq!(dry.status.code(), Some(0), "stderr={}", stderr_str(&dry));
    let dv: serde_json::Value = serde_json::from_slice(&dry.stdout).unwrap();
    assert_eq!(dv["apply"], false);
    assert_eq!(dv["entries"][0]["outcome"], "dry-run");
    assert!(!bin_dir.join("demo").exists());
    assert!(!restart_marker.exists());

    // 4. push --apply -> builds, passes preflight, installs 0755, restarts
    let ap = run_cli(&[
        "--config",
        cfg_path.to_str().unwrap(),
        "--json",
        "push",
        "--apply",
    ]);
    assert_eq!(
        ap.status.code(),
        Some(0),
        "stdout={} stderr={}",
        String::from_utf8_lossy(&ap.stdout),
        stderr_str(&ap)
    );
    let av: serde_json::Value = serde_json::from_slice(&ap.stdout).unwrap();
    assert_eq!(av["apply"], true);
    assert_eq!(av["entries"][0]["outcome"], "deployed");
    assert_eq!(av["entries"][0]["version_after"], "demo-v1");
    let mode = std::fs::metadata(bin_dir.join("demo"))
        .unwrap()
        .permissions()
        .mode()
        & 0o777;
    assert_eq!(mode, 0o755);
    assert_eq!(
        std::fs::read_to_string(&restart_marker)
            .unwrap()
            .lines()
            .count(),
        1
    );

    // 5. second push --apply -> idempotent up-to-date, skips restart
    let ap2 = run_cli(&[
        "--config",
        cfg_path.to_str().unwrap(),
        "--json",
        "push",
        "--apply",
    ]);
    assert_eq!(ap2.status.code(), Some(0), "stderr={}", stderr_str(&ap2));
    let av2: serde_json::Value = serde_json::from_slice(&ap2.stdout).unwrap();
    assert_eq!(av2["entries"][0]["outcome"], "up-to-date");
    assert_eq!(
        std::fs::read_to_string(&restart_marker)
            .unwrap()
            .lines()
            .count(),
        1,
        "up-to-date deploy must not re-run restart_cmd"
    );

    // 6. commit v2 -> push --apply updates binary and writes .prev backup
    std::fs::write(repo.join("version.txt"), "v2\n").unwrap();
    for args in [vec!["add", "version.txt"], vec!["commit", "-q", "-m", "v2"]] {
        assert!(
            Command::new("git")
                .args(&args)
                .current_dir(&repo)
                .status()
                .unwrap()
                .success()
        );
    }
    let ap3 = run_cli(&[
        "--config",
        cfg_path.to_str().unwrap(),
        "--json",
        "push",
        "--apply",
    ]);
    assert_eq!(ap3.status.code(), Some(0), "stderr={}", stderr_str(&ap3));
    let av3: serde_json::Value = serde_json::from_slice(&ap3.stdout).unwrap();
    assert_eq!(av3["entries"][0]["outcome"], "deployed");
    assert_eq!(av3["entries"][0]["version_after"], "demo-v2");
    assert!(
        std::fs::read_to_string(bin_dir.join("demo.prev"))
            .unwrap()
            .contains("demo-v1")
    );

    // 7. Unknown --endpoint and --package exit 2 (usage error, D7).
    let bad_ep = run_cli(&[
        "--config",
        cfg_path.to_str().unwrap(),
        "status",
        "--endpoint",
        "nope",
    ]);
    assert_eq!(
        bad_ep.status.code(),
        Some(2),
        "stderr={}",
        stderr_str(&bad_ep)
    );
    let bad_pkg = run_cli(&[
        "--config",
        cfg_path.to_str().unwrap(),
        "push",
        "--package",
        "nope",
    ]);
    assert_eq!(
        bad_pkg.status.code(),
        Some(2),
        "stderr={}",
        stderr_str(&bad_pkg)
    );
}

#[test]
fn e2e_failed_restart_retries_on_rerun_when_running_version_is_stale() {
    let tmp = tempfile::tempdir().unwrap();
    let repo = tmp.path().join("repo");
    let bin_dir = tmp.path().join("bin");
    let running_rev_file = tmp.path().join("running_rev.txt");
    let fail_once_flag = tmp.path().join("fail_once");
    std::fs::create_dir_all(&repo).unwrap();
    std::fs::write(&running_rev_file, "deadbee\n").unwrap();
    std::fs::write(&fail_once_flag, "1").unwrap();

    for args in [
        vec!["init", "-q"],
        vec!["config", "user.email", "noreply@example.com"],
        vec!["config", "user.name", "Test User"],
    ] {
        assert!(
            Command::new("git")
                .args(&args)
                .current_dir(&repo)
                .status()
                .unwrap()
                .success()
        );
    }
    std::fs::write(repo.join(".gitignore"), "out/\n").unwrap();
    std::fs::write(repo.join("src.txt"), "v1\n").unwrap();
    for args in [
        vec!["add", ".gitignore", "src.txt"],
        vec!["commit", "-q", "-m", "v1"],
    ] {
        assert!(
            Command::new("git")
                .args(&args)
                .current_dir(&repo)
                .status()
                .unwrap()
                .success()
        );
    }
    let short = String::from_utf8(
        Command::new("git")
            .args(["rev-parse", "--short", "HEAD"])
            .current_dir(&repo)
            .output()
            .unwrap()
            .stdout,
    )
    .unwrap();
    let short = short.trim().to_string();

    // Restart script fails once (leaving running_rev.txt at oldrev0), then on
    // retry updates running_rev.txt to the newly installed rev.
    let restart_script = tmp.path().join("restart.sh");
    std::fs::write(
        &restart_script,
        format!(
            "#!/bin/sh\nif [ -f {flag} ]; then rm -f {flag}; echo boom >&2; exit 1; fi\nprintf '%s\\n' {short} > {rev}\n",
            flag = fail_once_flag.display(),
            short = short,
            rev = running_rev_file.display(),
        ),
    )
    .unwrap();

    let cfg_path = tmp.path().join("endpoints.toml");
    let toml_text = format!(
        r#"
[defaults]
bus_ssh_json = "{missing_ssh}"

[packages.svc]
repo = "{repo}"
version_cmd = "cat {rev}"

[packages.svc.builds.linux-x86_64]
cmd = "mkdir -p out && printf '#!/bin/sh\\necho ok\\n' > out/svc"
outputs = [{{ src = "out/svc", dst = "svc", mode = "0755" }}]

[endpoints.hub]
transport = "local"
target = "linux-x86_64"
bin_dir = "{bin}"

[endpoints.hub.packages.svc]
strategy = "push"

[endpoints.hub.packages.svc.post_install]
restart_cmd = "sh {restart}"
health_cmd = "cat {rev}"
"#,
        missing_ssh = tmp.path().join("no-ssh.json").display(),
        repo = repo.display(),
        rev = running_rev_file.display(),
        bin = bin_dir.display(),
        restart = restart_script.display(),
    );
    std::fs::write(&cfg_path, toml_text).unwrap();

    let run = |args: &[&str]| cli_cmd(tmp.path()).args(args).output().unwrap();

    // Run 1: installs binary, then restart_cmd fails -> exit 1.
    let r1 = run(&[
        "--config",
        cfg_path.to_str().unwrap(),
        "--json",
        "push",
        "--apply",
    ]);
    assert_eq!(r1.status.code(), Some(1));
    assert!(bin_dir.join("svc").exists());

    // status reports outdated (files match, running version still oldrev0).
    let st = run(&["--config", cfg_path.to_str().unwrap(), "--json", "status"]);
    let sv: serde_json::Value = serde_json::from_slice(&st.stdout).unwrap();
    assert_eq!(sv["entries"][0]["drift"], "outdated");

    // Run 2: binary hashes already match, but running version lacks short rev ->
    // retries restart_cmd and reports deployed exit 0!
    let r2 = run(&[
        "--config",
        cfg_path.to_str().unwrap(),
        "--json",
        "push",
        "--apply",
    ]);
    assert_eq!(
        r2.status.code(),
        Some(0),
        "stdout={}",
        String::from_utf8_lossy(&r2.stdout)
    );
    let v2: serde_json::Value = serde_json::from_slice(&r2.stdout).unwrap();
    assert_eq!(v2["entries"][0]["outcome"], "deployed");
    assert_eq!(
        std::fs::read_to_string(&running_rev_file).unwrap().trim(),
        short
    );

    // Run 3: now both files and running version match -> up-to-date, no restart!
    let r3 = run(&[
        "--config",
        cfg_path.to_str().unwrap(),
        "--json",
        "push",
        "--apply",
    ]);
    assert_eq!(r3.status.code(), Some(0));
    let v3: serde_json::Value = serde_json::from_slice(&r3.stdout).unwrap();
    assert_eq!(v3["entries"][0]["outcome"], "up-to-date");
}

#[test]
fn e2e_failed_restart_recovers_via_pending_marker_even_when_health_runs_installed_binary() {
    let tmp = tempfile::tempdir().unwrap();
    let repo = tmp.path().join("repo");
    let bin_dir = tmp.path().join("bin");
    let fail_once_flag = tmp.path().join("fail_once");
    let restart_count = tmp.path().join("restarts.txt");
    std::fs::create_dir_all(&repo).unwrap();
    std::fs::write(&fail_once_flag, "1").unwrap();

    for args in [
        vec!["init", "-q"],
        vec!["config", "user.email", "noreply@example.com"],
        vec!["config", "user.name", "Test User"],
    ] {
        assert!(
            Command::new("git")
                .args(&args)
                .current_dir(&repo)
                .status()
                .unwrap()
                .success()
        );
    }
    std::fs::write(repo.join(".gitignore"), "out/\n").unwrap();
    std::fs::write(repo.join("src.txt"), "v1\n").unwrap();
    for args in [
        vec!["add", ".gitignore", "src.txt"],
        vec!["commit", "-q", "-m", "v1"],
    ] {
        assert!(
            Command::new("git")
                .args(&args)
                .current_dir(&repo)
                .status()
                .unwrap()
                .success()
        );
    }

    let restart_script = tmp.path().join("restart.sh");
    std::fs::write(
        &restart_script,
        format!(
            "#!/bin/sh\nif [ -f {flag} ]; then rm -f {flag}; echo boom >&2; exit 1; fi\necho ok >> {cnt}\n",
            flag = fail_once_flag.display(),
            cnt = restart_count.display(),
        ),
    )
    .unwrap();

    // Models the exact example-config shape (R1): health_cmd runs the installed
    // binary directly (which prints the new output immediately after install!).
    let cfg_path = tmp.path().join("endpoints.toml");
    let toml_text = format!(
        r#"
[defaults]
bus_ssh_json = "{missing_ssh}"

[packages.demo]
repo = "{repo}"
version_cmd = "{bin}/demo"

[packages.demo.builds.linux-x86_64]
cmd = "mkdir -p out && (echo '#!/bin/sh'; echo 'echo demo 1.4.2 build 20261218') > out/demo"
outputs = [{{ src = "out/demo", dst = "demo", mode = "0755" }}]

[endpoints.hub]
transport = "local"
target = "linux-x86_64"
bin_dir = "{bin}"

[endpoints.hub.packages.demo]
strategy = "push"

[endpoints.hub.packages.demo.post_install]
restart_cmd = "sh {restart}"
health_cmd = "{bin}/demo"
"#,
        missing_ssh = tmp.path().join("no-ssh.json").display(),
        repo = repo.display(),
        bin = bin_dir.display(),
        restart = restart_script.display(),
    );
    std::fs::write(&cfg_path, toml_text).unwrap();

    let run = |args: &[&str]| cli_cmd(tmp.path()).args(args).output().unwrap();

    // Run 1: binary installs, restart fails -> exit 1, pending marker remains!
    let marker = tmp.path().join(".cache/fleet-deploy/pending-demo");
    let r1 = run(&[
        "--config",
        cfg_path.to_str().unwrap(),
        "--json",
        "push",
        "--apply",
    ]);
    assert_eq!(r1.status.code(), Some(1));
    assert!(marker.exists());
    assert!(!restart_count.exists());

    // status and plan both see pending post-install (outdated / apply)!
    let st = run(&["--config", cfg_path.to_str().unwrap(), "--json", "status"]);
    let sv: serde_json::Value = serde_json::from_slice(&st.stdout).unwrap();
    assert_eq!(sv["entries"][0]["drift"], "outdated");

    let pl = run(&["--config", cfg_path.to_str().unwrap(), "--json", "plan"]);
    let pv: serde_json::Value = serde_json::from_slice(&pl.stdout).unwrap();
    assert_eq!(pv["items"][0]["action"], "apply");

    // Run 2: hashes already match AND health_cmd runs the installed binary,
    // yet pending marker forces post_install/restart to run and clears marker!
    let r2 = run(&[
        "--config",
        cfg_path.to_str().unwrap(),
        "--json",
        "push",
        "--apply",
    ]);
    assert_eq!(
        r2.status.code(),
        Some(0),
        "stdout={}",
        String::from_utf8_lossy(&r2.stdout)
    );
    let v2: serde_json::Value = serde_json::from_slice(&r2.stdout).unwrap();
    assert_eq!(v2["entries"][0]["outcome"], "deployed");
    assert!(!marker.exists());
    assert_eq!(
        std::fs::read_to_string(&restart_count)
            .unwrap()
            .lines()
            .count(),
        1
    );

    // Run 3: marker gone, hashes match, digit-only `build 20261218` ignored ->
    // up-to-date, ZERO spurious restarts!
    let r3 = run(&[
        "--config",
        cfg_path.to_str().unwrap(),
        "--json",
        "push",
        "--apply",
    ]);
    assert_eq!(r3.status.code(), Some(0));
    let v3: serde_json::Value = serde_json::from_slice(&r3.stdout).unwrap();
    assert_eq!(v3["entries"][0]["outcome"], "up-to-date");
    assert_eq!(
        std::fs::read_to_string(&restart_count)
            .unwrap()
            .lines()
            .count(),
        1
    );
}
