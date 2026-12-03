//! Tests of `agent dream claims` (deterministic claim checks against live state).

use std::collections::BTreeSet;
use std::os::unix::fs::{MetadataExt as _, PermissionsExt as _};
use std::path::Path;
use std::process::Command;

use agent_allowcmd::Checker;
use agent_dream::claims::{Leads, format};
use agent_dream::gather::{Item, KIND_DOC, KIND_HANDOFF, KIND_MEMORY};
use agent_store::{Agent, StateEntry, Time};

use super::dream_claims::{ClaimsOpts, HOST_KEY_RENAMES, check_with};
use super::testenv::{TestEnv, temp_dir};

fn git(dir: &Path, args: &[&str]) -> String {
    let out = Command::new("git")
        .arg("-C")
        .arg(dir)
        .args(args)
        .env("GIT_TERMINAL_PROMPT", "0")
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "git -C {} {:?} failed: {}",
        dir.display(),
        args,
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8_lossy(&out.stdout).trim().to_string()
}

fn make_agent(name: &str, cwd: &str) -> Agent {
    Agent {
        name: name.to_string(),
        session_name: format!("sess-{name}"),
        backend: "claude".to_string(),
        cwd: cwd.to_string(),
        created_at: Time::now(),
        ..Default::default()
    }
}

fn set_status(env: &TestEnv, name: &str, status: &str) {
    env.store()
        .set_state(&StateEntry {
            agent_name: name.to_string(),
            key: "_status".to_string(),
            value: status.to_string(),
            updated_at: Time::now(),
        })
        .unwrap();
}

fn item(kind: &str, key: &str, summary: &str) -> Item {
    Item {
        kind: kind.to_string(),
        key: key.to_string(),
        fingerprint: String::new(),
        summary: summary.to_string(),
        read: key.to_string(),
        new: true,
    }
}

#[test]
fn check_detects_departed_agents_builds_retired_units_and_paths() {
    let env = TestEnv::new();
    let tmp = temp_dir("dream-claims-all-");

    let app = tmp.path().join("app");
    let other = tmp.path().join("other");
    let fake_home = tmp.path().join("home");
    let present_abs = tmp.path().join("exists.json");
    let missing_abs = tmp.path().join("gone.json");
    std::fs::create_dir_all(app.join("port/rootfs")).unwrap();
    std::fs::create_dir_all(app.join("src")).unwrap();
    std::fs::create_dir_all(&other).unwrap();
    std::fs::create_dir_all(&fake_home).unwrap();
    std::fs::write(&present_abs, "{}\n").unwrap();
    std::fs::write(fake_home.join("present.conf"), "ok=1\n").unwrap();

    let app_str = app.to_string_lossy().into_owned();
    let other_str = other.to_string_lossy().into_owned();
    let present_abs_str = present_abs.to_string_lossy().into_owned();
    let missing_abs_str = missing_abs.to_string_lossy().into_owned();

    // Initialize temp git repo `app`.
    git(&app, &["init", "-q", "-b", "main"]);
    git(&app, &["config", "user.email", "t@example.invalid"]);
    git(&app, &["config", "user.name", "t"]);

    std::fs::write(
        app.join("port/rootfs/pinned-base.manifest"),
        "bundle=tb-shell-61-abcdef123.tar.zst\naudio=speakerd-10\n",
    )
    .unwrap();
    std::fs::write(
        app.join("src/config.rs"),
        "// Legacy gomuxai dir still referenced here\nconst DIR: &str = \".gomuxai\";\n",
    )
    .unwrap();
    std::fs::write(
        app.join("src/notes.rs"),
        "// Renamed from gomuxai to rmuxai.\n// Formerly gomuxai.\n// Was called gomuxai.\n",
    )
    .unwrap();

    let handoff_path = app.join("HANDOFF.md");
    let handoff_str = handoff_path.to_string_lossy().into_owned();
    let handoff_body = format!(
        "\
# Handoff
- Active builder: `old-builder` owns the rootfs build.
- Also ask `ended-worker` to check logs.
- Live owner: `app-lead` and `revived-worker`.
- Remote peer `old-builder@laptop-2` handles the Mac.
- History note: `old-builder` was retired after the move.
- Pinned stack: `tb-shell-36-6e0b2eb9c` and `speakerd-10`.
- Units: `app-bus.service`, `old-sync.timer`, and `gomuxai-bus` unit.
- Configs: `~/present.conf`, `~/missing.conf`, `{present_abs_str}`, `{missing_abs_str}`.
- Ignored paths: `/tmp/scratch-nope`, `/proc/999999/status`, `/var/tmp/<name>-target`, `~/dev/app-*`, `/clear`.
"
    );
    std::fs::write(&handoff_path, handoff_body).unwrap();
    git(&app, &["add", "."]);
    git(&app, &["commit", "-q", "-m", "initial commit"]);

    // Memory directory under fake claude projects folder for `app`.
    let mem_dir = tmp
        .path()
        .join("claude-projects")
        .join(agent_dream::start_here::project_folder(&app_str))
        .join("memory");
    std::fs::create_dir_all(&mem_dir).unwrap();
    let mem_dir_str = mem_dir.to_string_lossy().into_owned();
    let mem_file = mem_dir.join("notes.md");
    std::fs::write(
        &mem_file,
        "Still mentions gomuxai here.\nFormerly gomuxai.\nAsk old-builder for status.\n",
    )
    .unwrap();

    // Agents in the store:
    // - app-lead (live in app)
    // - other-lead (live in other)
    // - revived-worker (had an ended run, now live in app -> NOT departed)
    // - old-builder (deleted -> departed via runs)
    // - ended-worker (still in agents table, _status = ended -> departed)
    env.store()
        .create_agent(&make_agent("app-lead", &app_str))
        .unwrap();
    set_status(&env, "app-lead", "idle");

    env.store()
        .create_agent(&make_agent("other-lead", &other_str))
        .unwrap();
    set_status(&env, "other-lead", "idle");

    env.store()
        .create_agent(&make_agent("revived-worker", &app_str))
        .unwrap();
    env.store().delete_agent("revived-worker").unwrap();
    env.store()
        .create_agent(&make_agent("revived-worker", &app_str))
        .unwrap();
    set_status(&env, "revived-worker", "idle");

    env.store()
        .create_agent(&make_agent("old-builder", &app_str))
        .unwrap();
    env.store().delete_agent("old-builder").unwrap();

    env.store()
        .create_agent(&make_agent("ended-worker", &app_str))
        .unwrap();
    set_status(&env, "ended-worker", "ended");

    // External handoff file outside app, associated via agent cwd.
    let ext_handoff = tmp.path().join("external-handoff.md");
    std::fs::write(&ext_handoff, "Follow up with old-builder.\n").unwrap();
    let ext_handoff_str = ext_handoff.to_string_lossy().into_owned();

    let items = vec![
        item(
            KIND_DOC,
            &handoff_str,
            &format!("agent-facing doc of {app_str}"),
        ),
        item(
            KIND_HANDOFF,
            &ext_handoff_str,
            "handoff doc of agent app-lead",
        ),
        item(KIND_MEMORY, &mem_dir_str, &format!("memory of {app_str}")),
    ];

    let installed_units: BTreeSet<String> = ["app-bus.service".to_string()].into_iter().collect();
    let opts = ClaimsOpts {
        home_dir: Some(fake_home),
        installed_units: Some(installed_units),
        check_units: false,
        check_workgroups: false,
        renames: None, // defaults to gomuxai -> rmuxai
        ..Default::default()
    };

    let leads = check_with(&env.ctx, &items, std::slice::from_ref(&app_str), &opts);
    assert!(
        leads.notes.is_empty(),
        "unexpected notes: {:?}",
        leads.notes
    );

    // 1. Departed agents: old-builder (in HANDOFF, ext_handoff, memory) + ended-worker (in HANDOFF).
    //    revived-worker is live; old-builder@laptop-2 and history line are skipped.
    let agent_pairs: Vec<(&str, &str)> = leads
        .agents
        .iter()
        .map(|a| (a.path.as_str(), a.agent.as_str()))
        .collect();
    assert!(
        agent_pairs.contains(&(handoff_str.as_str(), "old-builder")),
        "missing old-builder in HANDOFF: {agent_pairs:?}"
    );
    assert!(
        agent_pairs.contains(&(handoff_str.as_str(), "ended-worker")),
        "missing ended-worker in HANDOFF: {agent_pairs:?}"
    );
    assert!(
        agent_pairs.contains(&(ext_handoff_str.as_str(), "old-builder")),
        "missing old-builder in external handoff: {agent_pairs:?}"
    );
    assert!(
        agent_pairs.contains(&(mem_file.to_string_lossy().as_ref(), "old-builder")),
        "missing old-builder in memory: {agent_pairs:?}"
    );
    assert!(
        !leads.agents.iter().any(|a| a.agent == "revived-worker"),
        "revived live agent must not be flagged: {:?}",
        leads.agents
    );
    for a in &leads.agents {
        assert_eq!(
            a.live_in_project,
            vec!["app-lead".to_string(), "revived-worker".to_string()],
            "live_in_project should match app only (not other-lead): {a:?}"
        );
    }

    // 2. Build ids: tb-shell-36-6e0b2eb9c vs tb-shell-61-abcdef123; speakerd-10 is current.
    assert_eq!(leads.builds.len(), 1, "builds: {:?}", leads.builds);
    let b = &leads.builds[0];
    assert_eq!(b.path, handoff_str);
    assert_eq!(b.prefix, "tb-shell");
    assert_eq!(b.claimed, "tb-shell-36-6e0b2eb9c");
    assert_eq!(b.repo_token, "tb-shell-61-abcdef123");
    assert_eq!(b.repo_path, "port/rootfs/pinned-base.manifest");
    assert_eq!(b.repo_line, 1);

    // 3. Retired names: default gomuxai -> rmuxai found in repo (src/config.rs + HANDOFF.md,
    //    skipping src/notes.rs rename-context lines) AND in memory dir (1 line, skipping "Formerly").
    let repo_ret = leads
        .retired
        .iter()
        .find(|r| r.target == app_str && r.target_kind == "repo")
        .expect("repo retired lead");
    assert_eq!(repo_ret.from, "gomuxai");
    assert_eq!(repo_ret.to, "rmuxai");
    assert!(
        !repo_ret
            .examples
            .iter()
            .any(|e| e.starts_with("src/notes.rs")),
        "rename-context lines in src/notes.rs must be skipped: {:?}",
        repo_ret.examples
    );
    assert!(
        repo_ret
            .examples
            .iter()
            .any(|e| e.starts_with("src/config.rs:")),
        "expected src/config.rs hit: {:?}",
        repo_ret.examples
    );

    let mem_ret = leads
        .retired
        .iter()
        .find(|r| r.target == mem_dir_str && r.target_kind == "memory")
        .expect("memory retired lead");
    assert_eq!(mem_ret.count, 1, "mem_ret: {mem_ret:?}");
    assert_eq!(mem_ret.examples, vec!["notes.md:1"]);

    // 4a. Units: app-bus.service exists; old-sync.timer and gomuxai-bus are missing.
    let missing_units: Vec<&str> = leads.units.iter().map(|u| u.unit.as_str()).collect();
    assert_eq!(missing_units, vec!["gomuxai-bus", "old-sync.timer"]);

    // 4b. Paths: ~/missing.conf and missing_abs flagged; existing, /tmp, /proc, globs, /clear skipped.
    let missing_paths: Vec<&str> = leads.paths.iter().map(|p| p.claimed.as_str()).collect();
    assert_eq!(
        missing_paths,
        vec![missing_abs_str.as_str(), "~/missing.conf"]
    );

    // Formatted section and JSON round-trip.
    let rendered = format(&leads);
    assert!(rendered.starts_with("\n## leads\n\n"), "{rendered}");
    for needle in [
        "### departed agents",
        "old-builder",
        "### build and bundle ids",
        "tb-shell-36-6e0b2eb9c",
        "tb-shell-61-abcdef123",
        "### retired names",
        "gomuxai",
        "### missing units",
        "old-sync.timer",
        "gomuxai-bus",
        "### missing paths",
        "~/missing.conf",
    ] {
        assert!(
            rendered.contains(needle),
            "missing {needle:?} in:\n{rendered}"
        );
    }
    let json = serde_json::to_string_pretty(&leads).unwrap();
    let decoded: Leads = serde_json::from_str(&json).unwrap();
    assert_eq!(decoded, leads);
}

#[test]
fn check_respects_dream_renames_host_state_and_keep_patterns() {
    let env = TestEnv::new();
    let tmp = temp_dir("dream-claims-renames-");
    let app = tmp.path().join("app");
    std::fs::create_dir_all(app.join("archive")).unwrap();
    std::fs::create_dir_all(app.join("src")).unwrap();
    let app_str = app.to_string_lossy().into_owned();

    git(&app, &["init", "-q", "-b", "main"]);
    git(&app, &["config", "user.email", "t@example.invalid"]);
    git(&app, &["config", "user.name", "t"]);
    std::fs::write(
        app.join("src/live.rs"),
        "const TOOL: &str = \"legacyctl\";\n",
    )
    .unwrap();
    std::fs::write(
        app.join("archive/old.rs"),
        "const OLD: &str = \"legacyctl\";\n",
    )
    .unwrap();
    std::fs::write(
        app.join("src/also.rs"),
        "const OTHER: &str = \"gomuxai\";\n",
    )
    .unwrap();
    git(&app, &["add", "."]);
    git(&app, &["commit", "-q", "-m", "seed"]);

    env.store()
        .set_host_state(
            HOST_KEY_RENAMES,
            r#"[{"from":"legacyctl","to":"newctl","keep":["archive/"]}]"#,
        )
        .unwrap();

    let opts = ClaimsOpts {
        home_dir: Some(tmp.path().to_path_buf()),
        installed_units: None,
        check_units: false,
        check_workgroups: false,
        renames: None,
        ..Default::default()
    };
    let leads = check_with(&env.ctx, &[], std::slice::from_ref(&app_str), &opts);
    assert!(leads.notes.is_empty(), "notes: {:?}", leads.notes);
    assert_eq!(leads.retired.len(), 1, "retired: {:?}", leads.retired);
    assert_eq!(leads.retired[0].from, "legacyctl");
    assert_eq!(leads.retired[0].to, "newctl");
    assert_eq!(leads.retired[0].count, 1);
    assert_eq!(leads.retired[0].examples, vec!["src/live.rs:1"]);

    // Explicit empty JSON array disables retired checks (does not fall back to default).
    env.store().set_host_state(HOST_KEY_RENAMES, "[]").unwrap();
    let leads_empty = check_with(&env.ctx, &[], std::slice::from_ref(&app_str), &opts);
    assert!(leads_empty.retired.is_empty());
    assert!(leads_empty.notes.is_empty());

    // Invalid JSON records a note instead of failing.
    env.store()
        .set_host_state(HOST_KEY_RENAMES, "not-json")
        .unwrap();
    let leads_bad = check_with(&env.ctx, &[], std::slice::from_ref(&app_str), &opts);
    assert!(
        leads_bad.notes.iter().any(|n| n.contains(HOST_KEY_RENAMES)),
        "expected bad host state note, got {:?}",
        leads_bad.notes
    );
}

#[test]
fn cli_project_validation_and_dream_read_allowlist() {
    let mut env = TestEnv::new();
    let (_, res) = env.run(&["dream", "claims", "--project", "/no/such/dream-claims-dir"]);
    let err = format!("{:#}", res.expect_err("non-existent --project should fail"));
    assert!(err.contains("isn't a directory"), "{err}");

    assert!(
        agent_service::DREAM_READ_COMMANDS.contains(&"dream claims"),
        "DREAM_READ_COMMANDS must include \"dream claims\""
    );
    let tmp = temp_dir("dream-claims-allow-");
    let fake_bin = tmp.path().join("agent");
    std::fs::write(&fake_bin, "#!/bin/sh\nexit 0\n").unwrap();
    std::fs::set_permissions(&fake_bin, std::fs::Permissions::from_mode(0o755)).unwrap();
    let fake_str = fake_bin.to_string_lossy().into_owned();
    let mut checker = Checker::new(fake_str.clone(), agent_service::DREAM_READ_COMMANDS);
    let lookup_str = fake_str.clone();
    checker.look_path = Some(Box::new(move |name, _| {
        if name == "agent" {
            Ok(lookup_str.clone())
        } else {
            anyhow::bail!("not found: {name}")
        }
    }));
    let full_cmd = format!("{fake_str} dream claims --project /home/user/app");
    for cmd in [
        "agent dream claims",
        "agent dream claims --json",
        full_cmd.as_str(),
    ] {
        assert!(
            checker.check(cmd, "/home/user").is_ok(),
            "expected read-only command to be allowed: {cmd}"
        );
    }
}

#[test]
fn claims_disables_fsmonitor_and_skips_optional_index_locks() {
    let env = TestEnv::new();
    let tmp = temp_dir("dream-claims-hardening-");
    let app = tmp.path().join("app");
    std::fs::create_dir_all(app.join("port")).unwrap();
    std::fs::create_dir_all(app.join("src")).unwrap();
    let app_str = app.to_string_lossy().into_owned();

    git(&app, &["init", "-q", "-b", "main"]);
    git(&app, &["config", "user.email", "t@example.invalid"]);
    git(&app, &["config", "user.name", "t"]);
    std::fs::write(app.join("port/manifest.txt"), "tb-shell-61-abcdef1\n").unwrap();
    std::fs::write(app.join("src/legacy.rs"), "const X: &str = \"gomuxai\";\n").unwrap();
    let handoff = app.join("HANDOFF.md");
    std::fs::write(&handoff, "Pinned `tb-shell-36-6e0b2eb9c`.\n").unwrap();
    git(&app, &["add", "."]);
    git(&app, &["commit", "-q", "-m", "init"]);

    // Install fsmonitor trap and hold .git/index.lock.
    let marker = tmp.path().join("claims-fsmonitor-ran");
    let hook = tmp.path().join("fsmon.sh");
    std::fs::write(
        &hook,
        format!("#!/bin/sh\ntouch '{}'\nexit 0\n", marker.display()),
    )
    .unwrap();
    std::fs::set_permissions(&hook, std::fs::Permissions::from_mode(0o755)).unwrap();
    git(&app, &["config", "core.fsmonitor", &hook.to_string_lossy()]);

    let index_path = app.join(".git/index");
    let before = std::fs::metadata(&index_path).unwrap();
    let lock_path = app.join(".git/index.lock");
    std::fs::write(&lock_path, "held\n").unwrap();

    // Live agent in `app` so `main_checkout_timeout` also runs git.
    env.store()
        .create_agent(&make_agent("app-lead", &app_str))
        .unwrap();
    set_status(&env, "app-lead", "idle");

    let items = vec![item(
        KIND_DOC,
        &handoff.to_string_lossy(),
        &format!("agent-facing doc of {app_str}"),
    )];
    let opts = ClaimsOpts {
        home_dir: Some(tmp.path().to_path_buf()),
        installed_units: None,
        check_units: false,
        check_workgroups: false,
        renames: None,
        ..Default::default()
    };
    let leads = check_with(&env.ctx, &items, std::slice::from_ref(&app_str), &opts);

    assert!(
        !marker.exists(),
        "core.fsmonitor must not run during claims check"
    );
    assert_eq!(leads.builds.len(), 1, "builds: {:?}", leads.builds);
    assert_eq!(leads.retired.len(), 1, "retired: {:?}", leads.retired);
    let after = std::fs::metadata(&index_path).unwrap();
    assert_eq!(
        (before.ino(), before.modified().ok()),
        (after.ino(), after.modified().ok()),
        "claims check must not rewrite .git/index"
    );
    assert!(lock_path.exists());
}
