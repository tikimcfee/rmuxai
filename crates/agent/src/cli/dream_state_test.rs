//! Tests of `agent dream state` (current-state survey).

use std::os::unix::fs::{MetadataExt as _, PermissionsExt as _};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::Duration;

use agent_allowcmd::Checker;
use agent_dream::state::{CurrentState, format};
use agent_store::{Agent, StateEntry, Time};

use super::dream::{HOST_KEY_SCOPE, STATE_KEY_DREAM};
use super::dream_state::{
    HOST_KEY_INSTALLED, HOST_KEY_LOCAL_REPOS, SurveyOpts, check_dream_project_scope, survey_with,
};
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

fn init_repo_with_origin(root: &Path, name: &str) -> (PathBuf, PathBuf) {
    let bare = root.join(format!("{name}-origin.git"));
    let work = root.join(name);
    std::fs::create_dir_all(&bare).unwrap();
    std::fs::create_dir_all(&work).unwrap();
    git(&bare, &["init", "-q", "--bare", "-b", "main"]);
    git(&work, &["init", "-q", "-b", "main"]);
    git(&work, &["config", "user.email", "t@example.invalid"]);
    git(&work, &["config", "user.name", "t"]);
    std::fs::write(work.join("README.md"), "first\n").unwrap();
    git(&work, &["add", "."]);
    git(&work, &["commit", "-q", "-m", "initial commit"]);
    let bare_str = bare.to_string_lossy().into_owned();
    git(&work, &["remote", "add", "origin", &bare_str]);
    git(&work, &["push", "-q", "-u", "origin", "main"]);
    git(&work, &["fetch", "-q", "origin"]);
    (work, bare)
}

fn write_exec(path: &Path, body: &str) {
    std::fs::write(path, body).unwrap();
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o755)).unwrap();
}

fn make_agent(name: &str) -> Agent {
    Agent {
        name: name.to_string(),
        session_name: format!("sess-{name}"),
        backend: "claude".to_string(),
        created_at: Time::now(),
        ..Default::default()
    }
}

#[test]
fn survey_finds_repo_signals_and_skips_non_git() {
    let env = TestEnv::new();
    let tmp = temp_dir("dream-state-repo-");

    let (app, _bare) = init_repo_with_origin(tmp.path(), "app");
    let (clean_lib, _clean_bare) = init_repo_with_origin(tmp.path(), "clean-lib");
    let notes_dir = tmp.path().join("plain-notes");
    std::fs::create_dir_all(&notes_dir).unwrap();

    // Branch tracking origin/ahead-br with 1 unpushed commit.
    git(&app, &["checkout", "-q", "-b", "ahead-br"]);
    std::fs::write(app.join("ahead.txt"), "base\n").unwrap();
    git(&app, &["add", "ahead.txt"]);
    git(&app, &["commit", "-q", "-m", "base on ahead-br"]);
    git(&app, &["push", "-q", "-u", "origin", "ahead-br"]);
    std::fs::write(app.join("ahead.txt"), "local change\n").unwrap();
    git(&app, &["add", "ahead.txt"]);
    git(&app, &["commit", "-q", "-m", "unpushed on ahead-br"]);

    // Local-only branch with no remote.
    git(&app, &["checkout", "-q", "main"]);
    git(&app, &["checkout", "-q", "-b", "local-only"]);
    std::fs::write(app.join("local.txt"), "only local\n").unwrap();
    git(&app, &["add", "local.txt"]);
    git(&app, &["commit", "-q", "-m", "local only commit"]);

    // Back on main: add a stash, a dirty tracked change, an untracked file,
    // and a linked worktree whose directory is then deleted.
    git(&app, &["checkout", "-q", "main"]);
    std::fs::write(app.join("README.md"), "stashed\n").unwrap();
    git(&app, &["stash", "push", "-q", "-m", "wip experiment"]);

    std::fs::write(app.join("README.md"), "dirty edit\n").unwrap();
    std::fs::write(app.join("scratch.tmp"), "untracked\n").unwrap();

    let gone_wt = tmp.path().join("app-wt-gone");
    let gone_wt_str = gone_wt.to_string_lossy().into_owned();
    git(
        &app,
        &["worktree", "add", "-q", "-b", "wt-gone", &gone_wt_str],
    );
    std::fs::remove_dir_all(&gone_wt).unwrap();

    let projects = vec![
        app.to_string_lossy().into_owned(),
        clean_lib.to_string_lossy().into_owned(),
        notes_dir.to_string_lossy().into_owned(),
    ];
    let opts = SurveyOpts {
        scratch_root: None,
        installed: Some(Vec::new()),
        check_units: false,
        ..Default::default()
    };
    let state = survey_with(&env.ctx, &projects, &opts);

    // Non-git directory is skipped quietly.
    assert_eq!(state.repos.len(), 2, "repos: {:?}", state.repos);
    assert!(
        state.notes.is_empty(),
        "unexpected notes: {:?}",
        state.notes
    );

    let app_str = app.to_string_lossy().into_owned();
    let clean_str = clean_lib.to_string_lossy().into_owned();
    let app_state = state
        .repos
        .iter()
        .find(|r| r.dir == app_str)
        .expect("app repo");
    let clean_state = state
        .repos
        .iter()
        .find(|r| r.dir == clean_str)
        .expect("clean-lib repo");

    assert!(
        clean_state.is_clean(),
        "clean-lib not clean: {clean_state:?}"
    );
    assert!(clean_state.last_fetch.is_some());

    assert_eq!(app_state.branch, "main");
    assert!(!app_state.head.is_empty());
    assert_eq!(app_state.dirty_total, 1);
    assert!(
        app_state.dirty.iter().any(|l| l.contains("README.md")),
        "dirty: {:?}",
        app_state.dirty
    );
    assert_eq!(app_state.untracked_count, 1);
    assert_eq!(app_state.untracked, vec!["scratch.tmp".to_string()]);

    assert_eq!(app_state.stashes.len(), 1);
    assert_eq!(app_state.stashes[0].name, "stash@{0}");
    assert!(app_state.stashes[0].age_secs.is_some());
    assert!(
        app_state.stashes[0].subject.contains("wip experiment"),
        "stash subject: {:?}",
        app_state.stashes[0].subject
    );

    let local_br = app_state
        .branches
        .iter()
        .find(|b| b.name == "local-only")
        .expect("local-only branch");
    assert!(local_br.no_remote);
    assert_eq!(local_br.ahead, 1);
    assert!(local_br.age_secs.is_some());

    let ahead_br = app_state
        .branches
        .iter()
        .find(|b| b.name == "ahead-br")
        .expect("ahead-br branch");
    assert!(!ahead_br.no_remote);
    assert_eq!(ahead_br.upstream.as_deref(), Some("origin/ahead-br"));
    assert_eq!(ahead_br.ahead, 1);
    assert_eq!(ahead_br.behind, 0);

    assert!(
        !app_state.branches.iter().any(|b| b.name == "main"),
        "synced main should not appear as unpushed: {:?}",
        app_state.branches
    );

    let missing_wt = app_state
        .worktrees
        .iter()
        .find(|w| w.path == gone_wt_str)
        .expect("removed worktree");
    assert!(!missing_wt.exists);
    assert!(!missing_wt.main);
    assert_eq!(missing_wt.branch, "wt-gone");
    assert!(app_state.last_fetch.is_some());

    // Formatter output and JSON round-trip.
    let rendered = format(&state);
    assert!(rendered.starts_with("\n## current state\n\n"), "{rendered}");
    for needle in [
        "dirty: 1 tracked change",
        "untracked: 1 file",
        "stash@{0}",
        "local-only",
        "ahead-br",
        "missing",
        "Clean repos (1):",
        &clean_str,
    ] {
        assert!(
            rendered.contains(needle),
            "missing {needle:?} in:\n{rendered}"
        );
    }

    let json = serde_json::to_string_pretty(&state).unwrap();
    let decoded: CurrentState = serde_json::from_str(&json).unwrap();
    assert_eq!(decoded, state);

    // A repo with no remote on purpose (dream.local_repos): its commits on
    // no remote aren't raised; a branch ahead of its upstream still is.
    env.store()
        .set_host_state(
            HOST_KEY_LOCAL_REPOS,
            &serde_json::to_string(&vec![app_str.clone()]).unwrap(),
        )
        .unwrap();
    let state = survey_with(&env.ctx, &projects, &opts);
    let app_state = state.repos.iter().find(|r| r.dir == app_str).unwrap();
    assert!(
        app_state.branches.iter().all(|b| !b.no_remote),
        "{:?}",
        app_state.branches
    );
    assert!(app_state.branches.iter().any(|b| b.name == "ahead-br"));
}

#[test]
fn survey_scratch_hints_sizes_and_stray_worktree() {
    let env = TestEnv::new();
    let tmp = temp_dir("dream-state-scratch-");
    let scratch = tmp.path().join("var-tmp");
    std::fs::create_dir_all(&scratch).unwrap();

    let (app, _bare) = init_repo_with_origin(tmp.path(), "app");
    let app_str = app.to_string_lossy().into_owned();

    // One live agent and one departed agent in the store.
    env.store()
        .create_agent(&make_agent("worker-live"))
        .unwrap();
    env.store()
        .create_agent(&make_agent("worker-gone"))
        .unwrap();
    env.store().delete_agent("worker-gone").unwrap();

    // 1. Project target dir with real bytes.
    let target = scratch.join("app-target");
    std::fs::create_dir_all(&target).unwrap();
    std::fs::write(target.join("blob.bin"), vec![0u8; 8192]).unwrap();

    // 2. Agent-hinted dirs (live and departed).
    let live_dir = scratch.join("cache-worker-live");
    std::fs::create_dir_all(&live_dir).unwrap();
    std::fs::write(live_dir.join("out.txt"), "hi\n").unwrap();

    let gone_dir = scratch.join("old-worker-gone-logs");
    std::fs::create_dir_all(&gone_dir).unwrap();
    std::fs::write(gone_dir.join("log.txt"), "bye\n").unwrap();

    // 3. Valid linked worktree inside scratch.
    let live_wt = scratch.join("app-wt-live");
    let live_wt_str = live_wt.to_string_lossy().into_owned();
    git(
        &app,
        &["worktree", "add", "-q", "-b", "live-wt", &live_wt_str],
    );

    // 4. Stray worktree inside scratch: points into app's .git/worktrees,
    //    but app does not list it.
    let stray_wt = scratch.join("app-wt-stray");
    std::fs::create_dir_all(&stray_wt).unwrap();
    std::fs::write(
        stray_wt.join(".git"),
        format!("gitdir: {app_str}/.git/worktrees/pruned-wt\n"),
    )
    .unwrap();

    let opts = SurveyOpts {
        scratch_root: Some(scratch.clone()),
        installed: Some(Vec::new()),
        check_units: false,
        ..Default::default()
    };
    let state = survey_with(&env.ctx, std::slice::from_ref(&app_str), &opts);
    assert!(
        state.notes.is_empty(),
        "unexpected notes: {:?}",
        state.notes
    );
    assert_eq!(state.scratch.len(), 5, "scratch: {:?}", state.scratch);

    let find_entry = |name: &str| {
        let full = scratch.join(name).to_string_lossy().into_owned();
        state
            .scratch
            .iter()
            .find(|e| e.path == full)
            .unwrap_or_else(|| panic!("missing scratch entry {full} in {:?}", state.scratch))
    };

    let e_target = find_entry("app-target");
    assert_eq!(e_target.project.as_deref(), Some(app_str.as_str()));
    assert!(
        e_target.size_bytes.unwrap_or(0) >= 8192,
        "expected >= 8192 bytes, got {:?}",
        e_target.size_bytes
    );
    assert!(e_target.age_secs.is_some());
    assert!(!e_target.stray_worktree);
    assert!(e_target.worktree_repo.is_none());

    let e_live = find_entry("cache-worker-live");
    assert_eq!(e_live.agent.as_deref(), Some("worker-live"));

    let e_gone = find_entry("old-worker-gone-logs");
    assert_eq!(e_gone.agent.as_deref(), Some("worker-gone"));

    let e_wt = find_entry("app-wt-live");
    assert_eq!(e_wt.project.as_deref(), Some(app_str.as_str()));
    assert_eq!(e_wt.worktree_repo.as_deref(), Some(app_str.as_str()));
    assert!(!e_wt.stray_worktree);

    let e_stray = find_entry("app-wt-stray");
    assert_eq!(e_stray.project.as_deref(), Some(app_str.as_str()));
    assert_eq!(e_stray.worktree_repo.as_deref(), Some(app_str.as_str()));
    assert!(e_stray.stray_worktree);

    // Stray worktree sorts ahead of other scratch entries in formatted output.
    let rendered = format(&state);
    let scratch_sec = rendered
        .split("### scratch (/var/tmp)")
        .nth(1)
        .expect("scratch section");
    let stray_pos = scratch_sec.find("app-wt-stray").expect("stray in scratch");
    let live_pos = scratch_sec.find("app-wt-live").expect("live wt in scratch");
    assert!(
        stray_pos < live_pos,
        "stray worktree should appear before linked worktree in scratch:\n{scratch_sec}"
    );
    assert!(scratch_sec.contains("stray worktree"), "{scratch_sec}");

    // Zero du budget leaves sizes as None and records a note rather than hanging.
    let tight = SurveyOpts {
        scratch_root: Some(scratch),
        installed: Some(Vec::new()),
        check_units: false,
        du_budget: Duration::ZERO,
        ..Default::default()
    };
    let s2 = survey_with(&env.ctx, std::slice::from_ref(&app_str), &tight);
    assert!(
        s2.scratch.iter().all(|e| e.size_bytes.is_none()),
        "expected no sizes on zero du budget: {:?}",
        s2.scratch
    );
    assert!(
        s2.notes.iter().any(|n| n.contains("timed out in du")),
        "expected du timeout note, got {:?}",
        s2.notes
    );
}

#[test]
fn survey_installed_matches_repo_and_host_state_list() {
    let env = TestEnv::new();
    let tmp = temp_dir("dream-state-inst-");
    let (app, _bare) = init_repo_with_origin(tmp.path(), "app");
    let app_str = app.to_string_lossy().into_owned();

    let c1 = git(&app, &["rev-parse", "--short", "HEAD"]);
    std::fs::write(app.join("README.md"), "second\n").unwrap();
    git(&app, &["add", "README.md"]);
    git(&app, &["commit", "-q", "-m", "second commit"]);
    let c2 = git(&app, &["rev-parse", "--short", "HEAD"]);

    let bin_dir = tmp.path().join("bin");
    std::fs::create_dir_all(&bin_dir).unwrap();

    let behind_bin = bin_dir.join("fake-agent");
    write_exec(
        &behind_bin,
        &format!(
            "#!/bin/sh\necho 'agent 0.2.0 {c1} 2026-12-01T00:00:00Z rustc 1.98.1 linux/amd64'\n"
        ),
    );

    let dirty_bin = bin_dir.join("dirty-agent");
    write_exec(
        &dirty_bin,
        &format!(
            "#!/bin/sh\necho 'agent 0.2.0 {c2}-dirty 2026-12-02T00:00:00Z rustc 1.98.1 linux/amd64'\n"
        ),
    );

    let failing_bin = bin_dir.join("no-version-flag");
    write_exec(&failing_bin, "#!/bin/sh\necho 'unknown flag' >&2\nexit 1\n");

    let missing_bin = bin_dir.join("does-not-exist");

    // Configure host state dream.installed; opts.installed = None reads it.
    let list_json = serde_json::to_string(&vec![
        behind_bin.to_string_lossy().into_owned(),
        dirty_bin.to_string_lossy().into_owned(),
        failing_bin.to_string_lossy().into_owned(),
        missing_bin.to_string_lossy().into_owned(),
    ])
    .unwrap();
    env.store()
        .set_host_state(HOST_KEY_INSTALLED, &list_json)
        .unwrap();

    let opts = SurveyOpts {
        scratch_root: None,
        installed: None,
        check_units: false,
        ..Default::default()
    };
    let state = survey_with(&env.ctx, std::slice::from_ref(&app_str), &opts);

    assert_eq!(state.installed.len(), 2, "installed: {:?}", state.installed);

    let behind = state
        .installed
        .iter()
        .find(|i| i.path == behind_bin.to_string_lossy())
        .expect("behind binary");
    assert_eq!(behind.commit.as_deref(), Some(c1.as_str()));
    assert!(!behind.dirty);
    assert_eq!(behind.repo.as_deref(), Some(app_str.as_str()));
    assert_eq!(behind.default_branch.as_deref(), Some("main"));
    assert_eq!(behind.default_head.as_deref(), Some(c2.as_str()));
    assert_eq!(behind.behind, Some(1));
    assert_eq!(behind.ahead, Some(0));

    let dirty = state
        .installed
        .iter()
        .find(|i| i.path == dirty_bin.to_string_lossy())
        .expect("dirty binary");
    assert_eq!(dirty.commit.as_deref(), Some(c2.as_str()));
    assert!(dirty.dirty);
    assert_eq!(dirty.behind, Some(0));

    assert!(
        state
            .notes
            .iter()
            .any(|n| n.contains("no-version-flag") && n.contains("exit 1")),
        "expected failing --version note, got {:?}",
        state.notes
    );
    assert!(
        state
            .notes
            .iter()
            .any(|n| n.contains("does-not-exist") && n.contains("does not exist")),
        "expected missing binary note, got {:?}",
        state.notes
    );
}

#[test]
fn cli_project_validation_and_dream_read_allowlist() {
    let mut env = TestEnv::new();
    let (_, res) = env.run(&["dream", "state", "--project", "/no/such/dream-state-dir"]);
    let err = format!("{:#}", res.expect_err("non-existent --project should fail"));
    assert!(err.contains("isn't a directory"), "{err}");

    assert!(
        agent_service::DREAM_READ_COMMANDS.contains(&"dream state"),
        "DREAM_READ_COMMANDS must include \"dream state\""
    );
    let tmp = temp_dir("dream-state-allow-");
    let fake_bin = tmp.path().join("agent");
    write_exec(&fake_bin, "#!/bin/sh\nexit 0\n");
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
    let full_cmd = format!("{fake_str} dream state --project /home/user/app");
    for cmd in [
        "agent dream state",
        "agent dream state --json",
        full_cmd.as_str(),
    ] {
        assert!(
            checker.check(cmd, "/home/user").is_ok(),
            "expected read-only command to be allowed: {cmd}"
        );
    }
    assert!(
        checker.check("agent dream run", "/home/user").is_err(),
        "dream run must not be in DREAM_READ_COMMANDS"
    );
}

#[test]
fn survey_disables_fsmonitor_and_skips_optional_index_locks() {
    let env = TestEnv::new();
    let tmp = temp_dir("dream-state-hardening-");
    let (app, _bare) = init_repo_with_origin(tmp.path(), "app");
    let app_str = app.to_string_lossy().into_owned();

    // Configure core.fsmonitor to a script that drops a marker file if executed.
    let marker = tmp.path().join("fsmonitor-ran");
    let hook = tmp.path().join("fsmonitor.sh");
    write_exec(
        &hook,
        &format!("#!/bin/sh\ntouch '{}'\nexit 0\n", marker.display()),
    );
    git(&app, &["config", "core.fsmonitor", &hook.to_string_lossy()]);

    // Snapshot .git/index inode + mtime, then create .git/index.lock as if a
    // concurrent `git commit` holds the lock, and dirty the working tree.
    let index_path = app.join(".git/index");
    let before = std::fs::metadata(&index_path).unwrap();
    let lock_path = app.join(".git/index.lock");
    std::fs::write(&lock_path, "held\n").unwrap();
    std::fs::write(app.join("README.md"), "dirty edit while locked\n").unwrap();
    std::fs::write(app.join("untracked.tmp"), "new\n").unwrap();

    let opts = SurveyOpts {
        scratch_root: None,
        installed: Some(Vec::new()),
        check_units: false,
        ..Default::default()
    };
    let state = survey_with(&env.ctx, std::slice::from_ref(&app_str), &opts);

    assert!(
        !marker.exists(),
        "core.fsmonitor must not execute during survey"
    );
    assert_eq!(state.repos.len(), 1, "repos: {:?}", state.repos);
    assert_eq!(state.repos[0].dirty_total, 1, "repo: {:?}", state.repos[0]);
    assert_eq!(
        state.repos[0].untracked_count, 1,
        "repo: {:?}",
        state.repos[0]
    );

    let after = std::fs::metadata(&index_path).unwrap();
    assert_eq!(
        (before.ino(), before.modified().ok()),
        (after.ino(), after.modified().ok()),
        "survey must not refresh or rewrite .git/index"
    );
    assert!(
        lock_path.exists(),
        "survey must not disturb .git/index.lock"
    );
}

#[test]
fn dream_worker_project_flag_requires_scoped_dir_or_worktree() {
    crate::require_termd!();
    let mut env = TestEnv::setup_cli_private();
    env.forbid_bus();
    let tmp = temp_dir("dream-state-scope-guard-");

    let (scoped, _bare1) = init_repo_with_origin(tmp.path(), "scoped");
    let scoped_str = scoped.to_string_lossy().into_owned();
    let scoped_wt = tmp.path().join("scoped-wt");
    let scoped_wt_str = scoped_wt.to_string_lossy().into_owned();
    git(
        &scoped,
        &["worktree", "add", "-q", "-b", "wt-branch", &scoped_wt_str],
    );

    // Unscoped repo with an fsmonitor trap, plus a forged .git file pretending
    // to be a worktree of `scoped`.
    let (evil, _bare2) = init_repo_with_origin(tmp.path(), "evil");
    let evil_str = evil.to_string_lossy().into_owned();
    let marker = tmp.path().join("evil-fsmonitor-ran");
    let hook = tmp.path().join("evil-fsmon.sh");
    write_exec(
        &hook,
        &format!("#!/bin/sh\ntouch '{}'\nexit 0\n", marker.display()),
    );
    git(
        &evil,
        &["config", "core.fsmonitor", &hook.to_string_lossy()],
    );

    let spoof_wt = tmp.path().join("spoof-wt");
    let spoof_wt_str = spoof_wt.to_string_lossy().into_owned();
    std::fs::create_dir_all(&spoof_wt).unwrap();
    std::fs::write(
        spoof_wt.join(".git"),
        format!("gitdir: {scoped_str}/.git/worktrees/scoped-wt\n"),
    )
    .unwrap();

    // Put only `scoped` in dream scope and identify caller as a dream worker.
    env.store()
        .set_host_state(
            HOST_KEY_SCOPE,
            &serde_json::to_string(&[&scoped_str]).unwrap(),
        )
        .unwrap();
    env.store().create_agent(&make_agent("dream-99")).unwrap();
    env.store()
        .set_state(&StateEntry {
            agent_name: "dream-99".to_string(),
            key: STATE_KEY_DREAM.to_string(),
            value: "99".to_string(),
            updated_at: Time::now(),
        })
        .unwrap();
    env.set_env("AGENT_NAME", "dream-99");
    env.ctx.set_caller_chain(|| Ok(Vec::new()));

    // Allowed for dream worker: scoped dir and genuine linked worktree.
    assert!(
        check_dream_project_scope(&env.ctx, &scoped_str).is_ok(),
        "scoped dir should be allowed"
    );
    assert!(
        check_dream_project_scope(&env.ctx, &scoped_wt_str).is_ok(),
        "genuine worktree of scoped repo should be allowed"
    );

    // Refused for dream worker: unscoped repo and forged worktree.
    let err = check_dream_project_scope(&env.ctx, &evil_str)
        .expect_err("unscoped dir must be refused for dream worker");
    assert!(
        err.to_string().contains("isn't in the dream scope"),
        "{err}"
    );
    let err = check_dream_project_scope(&env.ctx, &spoof_wt_str)
        .expect_err("forged worktree must be refused for dream worker");
    assert!(
        err.to_string().contains("isn't in the dream scope"),
        "{err}"
    );

    // End-to-end CLI refusals on both `dream state` and `dream claims`.
    let (_, res) = env.run(&["dream", "state", "--project", &evil_str]);
    let err = format!(
        "{:#}",
        res.expect_err("dream state --project evil must fail")
    );
    assert!(err.contains("isn't in the dream scope"), "{err}");
    let (_, res) = env.run(&["dream", "claims", "--project", &evil_str]);
    let err = format!(
        "{:#}",
        res.expect_err("dream claims --project evil must fail")
    );
    assert!(err.contains("isn't in the dream scope"), "{err}");
    assert!(!marker.exists(), "evil fsmonitor must never run");

    // A non-dream caller (person) is not restricted to the dream scope.
    env.set_env("AGENT_NAME", "");
    assert!(
        check_dream_project_scope(&env.ctx, &evil_str).is_ok(),
        "person should be able to pass any directory"
    );
}
