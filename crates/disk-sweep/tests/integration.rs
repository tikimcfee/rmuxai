//! Hermetic `tempfile` tests for `disk-sweep` safety guards, dry-run default, and `--apply`.

use std::ffi::CString;
use std::fs;
use std::os::unix::ffi::OsStrExt;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use disk_sweep::{SweepConfig, format_report, sweep};
use tempfile::TempDir;

/// A temporary directory and its resolved path, which is how git, and so the sweeper, name what
/// is in it: macOS's is behind a link.
fn scratch() -> (TempDir, PathBuf) {
    let tmp = TempDir::new().unwrap();
    let root = fs::canonicalize(tmp.path()).unwrap();
    (tmp, root)
}

fn git(dir: &Path, args: &[&str]) {
    let out = Command::new("git")
        .arg("-C")
        .arg(dir)
        .args(args)
        .env("GIT_AUTHOR_NAME", "test")
        .env("GIT_AUTHOR_EMAIL", "noreply@example.com")
        .env("GIT_COMMITTER_NAME", "test")
        .env("GIT_COMMITTER_EMAIL", "noreply@example.com")
        .output()
        .expect("spawn git");
    assert!(
        out.status.success(),
        "git {args:?} failed:\nstdout: {}\nstderr: {}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
}

fn set_mtime_recursive(root: &Path, mtime: SystemTime) {
    let dur = mtime.duration_since(UNIX_EPOCH).unwrap_or_default();
    let ts = libc::timespec {
        tv_sec: i64::try_from(dur.as_secs()).unwrap_or(i64::MAX) as libc::time_t,
        tv_nsec: dur.subsec_nanos() as libc::c_long,
    };
    let times = [ts, ts];

    let mut dirs = Vec::new();
    let mut stack = vec![root.to_path_buf()];
    while let Some(path) = stack.pop() {
        let meta = fs::symlink_metadata(&path).unwrap();
        if meta.is_dir() {
            dirs.push(path.clone());
            for entry in fs::read_dir(&path).unwrap() {
                stack.push(entry.unwrap().path());
            }
        } else {
            utimens(&path, &times);
        }
    }
    // Set directory mtimes deepest-first so child updates don't overwrite parent mtimes.
    dirs.sort_by_key(|p| std::cmp::Reverse(p.components().count()));
    for d in dirs {
        utimens(&d, &times);
    }
}

fn utimens(path: &Path, times: &[libc::timespec; 2]) {
    let c = CString::new(path.as_os_str().as_bytes()).unwrap();
    // SAFETY: `c` is NUL-terminated and `times` is a valid 2-element `timespec` array.
    let rc = unsafe {
        libc::utimensat(
            libc::AT_FDCWD,
            c.as_ptr(),
            times.as_ptr(),
            libc::AT_SYMLINK_NOFOLLOW,
        )
    };
    assert_eq!(rc, 0, "utimensat failed on {}", path.display());
}

#[test]
fn guards_worktrees_build_dirs_collisions_and_scratch() {
    let (_tmp, root) = scratch();
    let dev = root.join("dev");
    let vt = root.join("vt");
    let origin = root.join("origin.git");
    let repo = dev.join("demo");
    fs::create_dir_all(&dev).unwrap();
    fs::create_dir_all(&vt).unwrap();

    git(
        &root,
        &[
            "init",
            "-q",
            "--bare",
            "-b",
            "main",
            origin.to_str().unwrap(),
        ],
    );
    git(&root, &["init", "-q", "-b", "main", repo.to_str().unwrap()]);
    git(
        &repo,
        &["remote", "add", "origin", origin.to_str().unwrap()],
    );
    fs::write(repo.join("README.md"), "hello\n").unwrap();
    git(&repo, &["add", "README.md"]);
    git(&repo, &["commit", "-q", "-m", "init"]);
    git(&repo, &["push", "-q", "-u", "origin", "main"]);
    git(&repo, &["remote", "set-head", "origin", "main"]);

    let now = SystemTime::now();
    let old_time = now - Duration::from_secs(5 * 86_400);

    // Worktree 1: eligible (merged, clean except untracked `target/`, old, unlocked, unused).
    let wt_clean = dev.join("demo-wt-clean");
    git(
        &repo,
        &[
            "worktree",
            "add",
            "-q",
            "-b",
            "clean",
            wt_clean.to_str().unwrap(),
            "origin/main",
        ],
    );
    fs::create_dir_all(wt_clean.join("target")).unwrap();
    fs::write(wt_clean.join("target/cache.o"), "cache").unwrap();
    set_mtime_recursive(&wt_clean, old_time);

    // Worktree 2: locked standing worktree (MUST be kept).
    let wt_locked = dev.join("demo-wt-locked");
    git(
        &repo,
        &[
            "worktree",
            "add",
            "-q",
            "-b",
            "locked",
            wt_locked.to_str().unwrap(),
            "origin/main",
        ],
    );
    git(
        &repo,
        &[
            "worktree",
            "lock",
            "--reason",
            "standing: wall",
            wt_locked.to_str().unwrap(),
        ],
    );
    set_mtime_recursive(&wt_locked, old_time);

    // Worktree 3: unmerged commit (MUST be kept).
    let wt_unmerged = dev.join("demo-wt-unmerged");
    git(
        &repo,
        &[
            "worktree",
            "add",
            "-q",
            "-b",
            "unmerged",
            wt_unmerged.to_str().unwrap(),
            "origin/main",
        ],
    );
    fs::write(wt_unmerged.join("feat.txt"), "wip\n").unwrap();
    git(&wt_unmerged, &["add", "feat.txt"]);
    git(&wt_unmerged, &["commit", "-q", "-m", "unmerged"]);
    set_mtime_recursive(&wt_unmerged, old_time);

    // Worktree 4: dirty untracked file (MUST be kept).
    let wt_dirty = dev.join("demo-wt-dirty");
    git(
        &repo,
        &[
            "worktree",
            "add",
            "-q",
            "-b",
            "dirty",
            wt_dirty.to_str().unwrap(),
            "origin/main",
        ],
    );
    fs::write(wt_dirty.join("scratch.txt"), "dirty\n").unwrap();
    set_mtime_recursive(&wt_dirty, old_time);

    // Worktree 5: active process cwd inside (MUST be kept).
    let wt_busy = dev.join("demo-wt-busy");
    git(
        &repo,
        &[
            "worktree",
            "add",
            "-q",
            "-b",
            "busy",
            wt_busy.to_str().unwrap(),
            "origin/main",
        ],
    );
    set_mtime_recursive(&wt_busy, old_time);

    // Worktree 6: recently modified (MUST be kept).
    let wt_recent = dev.join("demo-wt-recent");
    git(
        &repo,
        &[
            "worktree",
            "add",
            "-q",
            "-b",
            "recent",
            wt_recent.to_str().unwrap(),
            "origin/main",
        ],
    );

    // Worktree 7: cross-repo collision guard (a kept worktree lives outside `dev`, e.g. under
    // `tmp/other/shared-name`, while `vt/shared-name-target` exists — kept_wt_names protects it!).
    let external_parent = root.join("ext");
    fs::create_dir_all(&external_parent).unwrap();
    let wt_ext_kept = external_parent.join("shared-name");
    git(
        &repo,
        &[
            "worktree",
            "add",
            "-q",
            "-b",
            "extkept",
            wt_ext_kept.to_str().unwrap(),
            "origin/main",
        ],
    );
    git(&repo, &["worktree", "lock", wt_ext_kept.to_str().unwrap()]);
    set_mtime_recursive(&wt_ext_kept, old_time);

    // Build dirs in VT:
    let bd_clean = vt.join("demo-wt-clean-target"); // owned by removed worktree -> REMOVE
    let bd_orphan = vt.join("ghost-checkout-target"); // no checkout -> REMOVE
    let bd_keep_marker = vt.join("pinned-target"); // .sweep-keep -> KEEP
    let bd_live_repo = vt.join("demo-target"); // main repo exists -> SKIP
    let bd_collision = vt.join("shared-name-target"); // kept external wt name -> SKIP
    let bd_busy = vt.join("busy-orphan-target"); // active cwd -> KEEP
    let bd_recent = vt.join("fresh-orphan-target"); // recent mtime -> KEEP
    for d in [
        &bd_clean,
        &bd_orphan,
        &bd_keep_marker,
        &bd_live_repo,
        &bd_collision,
        &bd_busy,
        &bd_recent,
    ] {
        fs::create_dir_all(d).unwrap();
        fs::write(d.join("artifact.bin"), vec![0u8; 4096]).unwrap();
    }
    fs::write(bd_keep_marker.join(".sweep-keep"), "standing cache\n").unwrap();
    for d in [
        &bd_clean,
        &bd_orphan,
        &bd_keep_marker,
        &bd_live_repo,
        &bd_collision,
        &bd_busy,
    ] {
        set_mtime_recursive(d, old_time);
    }

    // Test scratch in VT:
    let sc_old = vt.join("agent-cli-e2e-old");
    let sc_recent = vt.join("agent-service-test-fresh");
    let sc_busy = vt.join("agent-service-test-busy");
    for d in [&sc_old, &sc_recent, &sc_busy] {
        fs::create_dir_all(d).unwrap();
        fs::write(d.join("log.txt"), "test").unwrap();
    }
    set_mtime_recursive(&sc_old, old_time);
    set_mtime_recursive(&sc_busy, old_time);

    let active_cwds = vec![wt_busy.join("subdir"), bd_busy.clone(), sc_busy.clone()];

    // Both dirs are given through a link: git resolves its paths, and the plan must still match.
    let link = root.join("link");
    std::os::unix::fs::symlink(&root, &link).unwrap();

    // 1. Dry-run reports exact plan without deleting anything on disk.
    let dry = sweep(
        &SweepConfig {
            dev_dir: link.join("dev"),
            vt_dir: link.join("vt"),
            idle_days: 2,
            target_gc: true,
            target_age_days: 7,
            apply: false,
            now,
        },
        &active_cwds,
    );
    let dry_txt = format_report(&dry);
    assert!(dry_txt.contains("would-rm"), "{dry_txt}");
    assert!(dry_txt.contains("(dry run; --apply removes)"), "{dry_txt}");
    assert!(wt_clean.exists(), "dry-run must not remove clean worktree");
    assert!(bd_clean.exists(), "dry-run must not remove build dir");
    assert!(
        bd_orphan.exists(),
        "dry-run must not remove orphan build dir"
    );
    assert!(sc_old.exists(), "dry-run must not remove old test scratch");

    let would_rm: Vec<&str> = dry
        .items
        .iter()
        .filter(|i| i.action == "would-rm")
        .map(|i| i.path.as_str())
        .collect();
    assert_eq!(
        would_rm.len(),
        4,
        "expected exactly 4 eligible items, got:\n{dry_txt}"
    );
    assert!(would_rm.contains(&wt_clean.to_str().unwrap()));
    assert!(would_rm.contains(&bd_clean.to_str().unwrap()));
    assert!(would_rm.contains(&bd_orphan.to_str().unwrap()));
    assert!(would_rm.contains(&sc_old.to_str().unwrap()));

    // 2. `--apply` deletes ONLY the 4 eligible items and leaves every guarded item untouched.
    let applied = sweep(
        &SweepConfig {
            dev_dir: link.join("dev"),
            vt_dir: link.join("vt"),
            idle_days: 2,
            target_gc: true,
            target_age_days: 7,
            apply: true,
            now,
        },
        &active_cwds,
    );
    let applied_txt = format_report(&applied);
    assert!(!applied_txt.contains("(dry run"), "{applied_txt}");

    assert!(!wt_clean.exists(), "eligible worktree should be removed");
    assert!(
        !bd_clean.exists(),
        "removed worktree build dir should be removed"
    );
    assert!(!bd_orphan.exists(), "orphan build dir should be removed");
    assert!(!sc_old.exists(), "old test scratch should be removed");

    for kept in [
        &repo,
        &wt_locked,
        &wt_unmerged,
        &wt_dirty,
        &wt_busy,
        &wt_recent,
        &wt_ext_kept,
        &bd_keep_marker,
        &bd_live_repo,
        &bd_collision,
        &bd_busy,
        &bd_recent,
        &sc_recent,
        &sc_busy,
    ] {
        assert!(
            kept.exists(),
            "guarded path must survive --apply: {}",
            kept.display()
        );
    }
}

#[test]
fn cli_binary_dry_run_and_json_work() {
    let (_tmp, root) = scratch();
    let dev = root.join("dev");
    let vt = root.join("vt");
    fs::create_dir_all(&dev).unwrap();
    fs::create_dir_all(&vt).unwrap();

    let out = Command::new(env!("CARGO_BIN_EXE_disk-sweep"))
        .args([
            "--dev",
            dev.to_str().unwrap(),
            "--vt",
            vt.to_str().unwrap(),
            "--json",
        ])
        .env_remove("IDLE_DAYS")
        .env_remove("TARGET_AGE_DAYS")
        .output()
        .expect("spawn disk-sweep");
    assert_eq!(out.status.code(), Some(0));
    let v: serde_json::Value = serde_json::from_slice(&out.stdout).expect("valid json");
    assert_eq!(v["apply"], false);
    assert_eq!(v["idle_days"], 2);
    assert_eq!(v["target_gc"], true);
    assert_eq!(v["target_age_days"], 7);

    // `--no-target-gc` and `--target-age-days` / `TARGET_AGE_DAYS` work cleanly.
    let out_disabled = Command::new(env!("CARGO_BIN_EXE_disk-sweep"))
        .args([
            "--dev",
            dev.to_str().unwrap(),
            "--vt",
            vt.to_str().unwrap(),
            "--no-target-gc",
            "--target-age-days=14",
            "--json",
        ])
        .output()
        .expect("spawn disk-sweep");
    assert_eq!(out_disabled.status.code(), Some(0));
    let vd: serde_json::Value = serde_json::from_slice(&out_disabled.stdout).expect("valid json");
    assert_eq!(vd["target_gc"], false);
    assert_eq!(vd["target_age_days"], 14);

    let out_txt_disabled = Command::new(env!("CARGO_BIN_EXE_disk-sweep"))
        .args([
            "--dev",
            dev.to_str().unwrap(),
            "--vt",
            vt.to_str().unwrap(),
            "--no-target-gc",
        ])
        .output()
        .expect("spawn disk-sweep");
    assert_eq!(out_txt_disabled.status.code(), Some(0));
    assert!(
        String::from_utf8_lossy(&out_txt_disabled.stdout).contains("== cargo target gc (disabled)")
    );

    let out_env_age = Command::new(env!("CARGO_BIN_EXE_disk-sweep"))
        .args([
            "--dev",
            dev.to_str().unwrap(),
            "--vt",
            vt.to_str().unwrap(),
            "--json",
        ])
        .env("TARGET_AGE_DAYS", "11")
        .output()
        .expect("spawn disk-sweep");
    assert_eq!(out_env_age.status.code(), Some(0));
    let ve: serde_json::Value = serde_json::from_slice(&out_env_age.stdout).expect("valid json");
    assert_eq!(ve["target_age_days"], 11);

    let out_bad_age = Command::new(env!("CARGO_BIN_EXE_disk-sweep"))
        .args([
            "--dev",
            dev.to_str().unwrap(),
            "--vt",
            vt.to_str().unwrap(),
            "--target-age-days",
            "nope",
        ])
        .output()
        .expect("spawn disk-sweep");
    assert_eq!(out_bad_age.status.code(), Some(2));

    // Unset or empty HOME without DISK_SWEEP_DEV / --dev fails with exit 2.
    for home_val in [None, Some("")] {
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_disk-sweep"));
        cmd.args(["--vt", vt.to_str().unwrap()])
            .env_remove("DISK_SWEEP_DEV");
        match home_val {
            Some(h) => {
                cmd.env("HOME", h);
            }
            None => {
                cmd.env_remove("HOME");
            }
        }
        let res = cmd.output().expect("spawn disk-sweep");
        assert_eq!(
            res.status.code(),
            Some(2),
            "unset/empty HOME must exit 2; home={home_val:?} stderr={}",
            String::from_utf8_lossy(&res.stderr)
        );
    }

    // Non-UTF-8 IDLE_DAYS / TARGET_AGE_DAYS fail with exit 2 instead of silently falling back.
    #[cfg(unix)]
    {
        use std::ffi::OsStr;
        let bad_utf8 = OsStr::from_bytes(b"\xff\xfe");
        for var in ["IDLE_DAYS", "TARGET_AGE_DAYS"] {
            let res = Command::new(env!("CARGO_BIN_EXE_disk-sweep"))
                .args(["--dev", dev.to_str().unwrap(), "--vt", vt.to_str().unwrap()])
                .env(var, bad_utf8)
                .output()
                .expect("spawn disk-sweep");
            assert_eq!(
                res.status.code(),
                Some(2),
                "non-UTF-8 {var} must exit 2; stderr={}",
                String::from_utf8_lossy(&res.stderr)
            );
        }
    }
}

#[test]
fn symlinked_repo_under_dev_protects_worktrees_and_failed_remove_reports_zero_freed() {
    use std::os::unix::fs::{PermissionsExt, symlink};

    let (_tmp, root) = scratch();
    let dev = root.join("dev");
    let vt = root.join("vt");
    let real_parent = root.join("real");
    let origin = root.join("origin.git");
    let real_repo = real_parent.join("symdemo");
    fs::create_dir_all(&dev).unwrap();
    fs::create_dir_all(&vt).unwrap();
    fs::create_dir_all(&real_parent).unwrap();

    git(
        &root,
        &[
            "init",
            "-q",
            "--bare",
            "-b",
            "main",
            origin.to_str().unwrap(),
        ],
    );
    git(
        &root,
        &["init", "-q", "-b", "main", real_repo.to_str().unwrap()],
    );
    git(
        &real_repo,
        &["remote", "add", "origin", origin.to_str().unwrap()],
    );
    fs::write(real_repo.join("README.md"), "hello\n").unwrap();
    git(&real_repo, &["add", "README.md"]);
    git(&real_repo, &["commit", "-q", "-m", "init"]);
    git(&real_repo, &["push", "-q", "-u", "origin", "main"]);
    git(&real_repo, &["remote", "set-head", "origin", "main"]);

    // Symlink repo into $DEV and add a locked linked worktree outside $DEV.
    symlink(&real_repo, dev.join("symdemo")).unwrap();
    let wt_kept = real_parent.join("symdemo-wt-keep");
    git(
        &real_repo,
        &[
            "worktree",
            "add",
            "-q",
            "-b",
            "keep",
            wt_kept.to_str().unwrap(),
            "origin/main",
        ],
    );
    git(&real_repo, &["worktree", "lock", wt_kept.to_str().unwrap()]);

    let now = SystemTime::now();
    let old_time = now - Duration::from_secs(5 * 86_400);
    set_mtime_recursive(&wt_kept, old_time);

    // Build dir matching the locked worktree of the symlinked repo MUST be protected.
    let protected_target = vt.join("symdemo-wt-keep-target");
    fs::create_dir_all(&protected_target).unwrap();
    fs::write(protected_target.join("a.o"), vec![0u8; 4096]).unwrap();
    set_mtime_recursive(&protected_target, old_time);

    // Verify failed remove_dir_all records `error` and adds 0 to `freed_kb`.
    let unremovable = vt.join("cant-rm-target");
    fs::create_dir_all(&unremovable).unwrap();
    fs::write(unremovable.join("big.bin"), vec![1u8; 65_536]).unwrap();
    set_mtime_recursive(&unremovable, old_time);

    // SAFETY: `geteuid` has no preconditions.
    let is_root = unsafe { libc::geteuid() } == 0;
    if !is_root {
        fs::set_permissions(&vt, fs::Permissions::from_mode(0o555)).unwrap();
    }

    let rep = sweep(
        &SweepConfig {
            dev_dir: dev.clone(),
            vt_dir: vt.clone(),
            idle_days: 2,
            target_gc: true,
            target_age_days: 7,
            apply: true,
            now,
        },
        &[],
    );

    if !is_root {
        fs::set_permissions(&vt, fs::Permissions::from_mode(0o755)).unwrap();
        assert!(
            rep.items
                .iter()
                .any(|i| i.action == "error" && i.path == unremovable.to_str().unwrap()),
            "expected error item for unremovable target: {:?}",
            rep.items
        );
        assert_eq!(
            rep.freed_kb, 0,
            "failed removal must not add bytes to freed_kb"
        );
    }

    assert!(
        protected_target.exists(),
        "build dir for locked worktree of symlinked repo must be protected"
    );
    assert!(
        rep.items
            .iter()
            .any(|i| i.action == "keep" && i.path == wt_kept.to_str().unwrap()),
        "locked worktree of symlinked repo must appear as kept: {:?}",
        rep.items
    );
}

fn write_fp(profile: &Path, dir_name: &str, json_name: &str, json_body: &str, mtime: SystemTime) {
    let dir = profile.join(".fingerprint").join(dir_name);
    fs::create_dir_all(&dir).unwrap();
    fs::write(dir.join(json_name), json_body).unwrap();
    fs::write(dir.join("invoked.timestamp"), "ts").unwrap();
    set_mtime_recursive(&dir, mtime);
}

fn write_inc(profile: &Path, dir_name: &str, bytes: usize, mtime: SystemTime) -> PathBuf {
    let dir = profile.join("incremental").join(dir_name);
    let sess = dir.join("s-session");
    fs::create_dir_all(&sess).unwrap();
    fs::write(sess.join("dep-graph.bin"), vec![0xABu8; bytes]).unwrap();
    set_mtime_recursive(&dir, mtime);
    dir
}

#[test]
fn target_gc_rules_a_b1_b2_c_and_dry_run_apply_parity() {
    let (_tmp, root) = scratch();
    let dev = root.join("dev");
    let vt = root.join("vt");
    fs::create_dir_all(&dev).unwrap();
    fs::create_dir_all(&vt).unwrap();

    let now = SystemTime::now();
    let d1 = now - Duration::from_secs(86_400);
    let d3 = now - Duration::from_secs(3 * 86_400);
    let d4 = now - Duration::from_secs(4 * 86_400);
    let d10 = now - Duration::from_secs(10 * 86_400);
    let d20 = now - Duration::from_secs(20 * 86_400);

    // Standing repo with in-tree `<dev>/app/target` (depth-1 `debug` + depth-2 triple `release`).
    let repo = dev.join("app");
    let target = repo.join("target");
    let debug = target.join("debug");
    let cross_rel = target.join("aarch64-unknown-linux-gnu").join("release");
    for p in [&debug, &cross_rel] {
        fs::create_dir_all(p.join(".fingerprint")).unwrap();
        fs::create_dir_all(p.join("deps")).unwrap();
        fs::create_dir_all(p.join("build")).unwrap();
        fs::create_dir_all(p.join("examples")).unwrap();
        fs::create_dir_all(p.join("incremental")).unwrap();
    }
    fs::write(
        target.join("CACHEDIR.TAG"),
        "Signature: 8a477f597d28d172789f06886806bc55\n",
    )
    .unwrap();

    // --- Rule A: incremental ---
    let inc_old_sole = write_inc(&debug, "crate_a-111aaa", 8192, d10); // > 7d -> PRUNE
    let inc_superseded = write_inc(&debug, "crate_b-old222", 8192, d4); // superseded & > 2d -> PRUNE
    let inc_fresh = write_inc(&debug, "crate_b-new333", 8192, d1); // newest -> KEEP
    let inc_too_fresh = write_inc(&debug, "crate_b-mid444", 8192, d1); // within idle_days (2d) -> KEEP
    let inc_tied_1 = write_inc(&debug, "crate_c-tied1", 4096, d4); // tied at 4d -> KEEP
    let inc_tied_2 = write_inc(&debug, "crate_c-tied2", 4096, d4); // tied at 4d -> KEEP
    let inc_sole_4d = write_inc(&debug, "crate_d-sole4d", 4096, d4); // sole & <= 7d -> KEEP

    // --- Rule B1: old rustc (latest_rustc = 2000 at d1) ---
    write_fp(
        &debug,
        "oldcrate-1111111111111111",
        "lib-oldcrate.json",
        r#"{"rustc":1000,"path":5001,"target":10,"profile":20,"compile_kind":0,"features":"[]"}"#,
        d10,
    );
    let b1_dep_rlib = debug.join("deps/liboldcrate-1111111111111111.rlib");
    let b1_dep_d = debug.join("deps/oldcrate-1111111111111111.d");
    let b1_build = debug.join("build/oldcrate-1111111111111111");
    let b1_ex = debug.join("examples/demo-1111111111111111");
    fs::write(&b1_dep_rlib, vec![1u8; 8192]).unwrap();
    fs::write(&b1_dep_d, "dep").unwrap();
    fs::create_dir_all(&b1_build).unwrap();
    fs::write(b1_build.join("output"), "out").unwrap();
    fs::write(&b1_ex, vec![2u8; 4096]).unwrap();
    for p in [&b1_dep_rlib, &b1_dep_d, &b1_build, &b1_ex] {
        set_mtime_recursive(p, d10);
    }

    // Old `run-build-script` (path=0) with old rustc -> STILL pruned by Rule B1!
    write_fp(
        &debug,
        "bsold-2222222222222222",
        "run-build-script-build-script-build.json",
        r#"{"rustc":1000,"path":0,"target":0,"profile":0,"compile_kind":0,"features":""}"#,
        d10,
    );
    let b1_bs_build = debug.join("build/bsold-2222222222222222");
    fs::create_dir_all(&b1_bs_build).unwrap();
    fs::write(b1_bs_build.join("output"), "out").unwrap();
    set_mtime_recursive(&b1_bs_build, d10);

    // Recent old-rustc unit (3d < 7d) -> KEEP.
    write_fp(
        &debug,
        "recentold-3333333333333333",
        "lib-recentold.json",
        r#"{"rustc":1000,"path":5002,"target":10,"profile":20,"compile_kind":0,"features":"[]"}"#,
        d3,
    );
    let recentold_rlib = debug.join("deps/librecentold-3333333333333333.rlib");
    fs::write(&recentold_rlib, vec![3u8; 4096]).unwrap();
    set_mtime_recursive(&recentold_rlib, d3);

    // Warm current-rustc unit (20d old, sole unit) -> KEEP!
    write_fp(
        &debug,
        "warmdep-4444444444444444",
        "lib-warmdep.json",
        r#"{"rustc":2000,"path":5003,"target":10,"profile":20,"compile_kind":0,"features":"[]"}"#,
        d20,
    );
    let warm_rlib = debug.join("deps/libwarmdep-4444444444444444.rlib");
    fs::write(&warm_rlib, vec![4u8; 4096]).unwrap();
    set_mtime_recursive(&warm_rlib, d20);

    // --- Rule B2: superseded `(pkg, unit_key)` + safety invariants ---
    // Old syn 2.0 (path=2002, d10) superseded by new syn 2.0 (path=2002, d1) -> PRUNE old!
    write_fp(
        &debug,
        "syn-aaaa111111111111",
        "lib-syn.json",
        r#"{"rustc":2000,"path":2002,"target":10,"profile":20,"compile_kind":0,"features":"[\"full\"]"}"#,
        d10,
    );
    let syn2_old_rlib = debug.join("deps/libsyn-aaaa111111111111.rlib");
    fs::write(&syn2_old_rlib, vec![5u8; 8192]).unwrap();
    set_mtime_recursive(&syn2_old_rlib, d10);

    write_fp(
        &debug,
        "syn-bbbb222222222222",
        "lib-syn.json",
        r#"{"rustc":2000,"path":2002,"target":10,"profile":20,"compile_kind":0,"features":"[\"full\"]"}"#,
        d1,
    );
    let syn2_new_rlib = debug.join("deps/libsyn-bbbb222222222222.rlib");
    fs::write(&syn2_new_rlib, vec![6u8; 8192]).unwrap();
    set_mtime_recursive(&syn2_new_rlib, d1);

    // syn 1.0 (distinct path=1001, d20) -> MUST BE KEPT alongside syn 2.0!
    write_fp(
        &debug,
        "syn-cccc333333333333",
        "lib-syn.json",
        r#"{"rustc":2000,"path":1001,"target":10,"profile":20,"compile_kind":0,"features":"[\"full\"]"}"#,
        d20,
    );
    let syn1_rlib = debug.join("deps/libsyn-cccc333333333333.rlib");
    fs::write(&syn1_rlib, vec![7u8; 4096]).unwrap();
    set_mtime_recursive(&syn1_rlib, d20);

    // lib vs test-lib of same crate -> BOTH KEPT!
    write_fp(
        &debug,
        "mycrate-dddd444444444444",
        "lib-mycrate.json",
        r#"{"rustc":2000,"path":7000,"target":10,"profile":20,"compile_kind":0,"features":"[]"}"#,
        d10,
    );
    write_fp(
        &debug,
        "mycrate-eeee555555555555",
        "test-lib-mycrate.json",
        r#"{"rustc":2000,"path":7000,"target":20,"profile":20,"compile_kind":0,"features":"[]"}"#,
        d1,
    );

    // `run-build-script` (path=0) with SAME rustc -> NEVER pruned by Rule B2!
    write_fp(
        &debug,
        "proc-macro2-f000111111111111",
        "run-build-script-build-script-build.json",
        r#"{"rustc":2000,"path":0,"target":0,"profile":0,"compile_kind":0,"features":""}"#,
        d10,
    );
    let rbs_old_build = debug.join("build/proc-macro2-f000111111111111");
    fs::create_dir_all(&rbs_old_build).unwrap();
    set_mtime_recursive(&rbs_old_build, d10);

    write_fp(
        &debug,
        "proc-macro2-f000222222222222",
        "run-build-script-build-script-build.json",
        r#"{"rustc":2000,"path":0,"target":0,"profile":0,"compile_kind":0,"features":""}"#,
        d1,
    );

    // Missing `path` field (path=None) -> NEVER pruned by Rule B2!
    write_fp(
        &debug,
        "nopath-f111111111111111",
        "lib-nopath.json",
        r#"{"rustc":2000,"target":10,"profile":20,"compile_kind":0,"features":"[]"}"#,
        d10,
    );
    write_fp(
        &debug,
        "nopath-f111222222222222",
        "lib-nopath.json",
        r#"{"rustc":2000,"target":10,"profile":20,"compile_kind":0,"features":"[]"}"#,
        d1,
    );

    // Corrupt / unparseable fingerprint dir -> fail-closed KEEP, hash stays in `kept_hashes`!
    write_fp(
        &debug,
        "corrupt-f222111111111111",
        "lib-corrupt.json",
        "not valid json {{{",
        d10,
    );
    let corrupt_rlib = debug.join("deps/libcorrupt-f222111111111111.rlib");
    fs::write(&corrupt_rlib, vec![8u8; 4096]).unwrap();
    set_mtime_recursive(&corrupt_rlib, d10);

    // --- Rule C: orphan `deps/` and `build/` ---
    let orphan_rlib = debug.join("deps/liborphan-9999888877776666.rlib");
    let orphan_bin = debug.join("deps/orphan_test-9999888877776666");
    let orphan_rcgu = debug.join("deps/orphan-9999888877776666.3k4j5h.rcgu.o");
    let orphan_build = debug.join("build/orphanpkg-9999888877776666");
    fs::write(&orphan_rlib, vec![9u8; 8192]).unwrap();
    fs::write(&orphan_bin, vec![9u8; 4096]).unwrap();
    fs::write(&orphan_rcgu, vec![9u8; 4096]).unwrap();
    fs::create_dir_all(&orphan_build).unwrap();
    fs::write(orphan_build.join("out.bin"), vec![9u8; 4096]).unwrap();
    for p in [&orphan_rlib, &orphan_bin, &orphan_rcgu, &orphan_build] {
        set_mtime_recursive(p, d10);
    }

    // Recent orphans (3d < 7d) -> KEEP!
    let recent_orphan_rlib = debug.join("deps/librecentorphan-8888777766665555.rlib");
    let recent_orphan_build = debug.join("build/recentorphan-8888777766665555");
    fs::write(&recent_orphan_rlib, vec![10u8; 4096]).unwrap();
    fs::create_dir_all(&recent_orphan_build).unwrap();
    set_mtime_recursive(&recent_orphan_rlib, d3);
    set_mtime_recursive(&recent_orphan_build, d3);

    // Unhashed files/dirs -> NEVER touched!
    let unhashed_dep = debug.join("deps/unhashed_tool");
    let unhashed_so = debug.join("deps/libcustom.so");
    let unhashed_build = debug.join("build/not-a-hash-dir");
    let orphan_example = debug.join("examples/orphan_ex-7777666655554444");
    fs::write(&unhashed_dep, vec![11u8; 4096]).unwrap();
    fs::write(&unhashed_so, vec![11u8; 4096]).unwrap();
    fs::create_dir_all(&unhashed_build).unwrap();
    fs::write(&orphan_example, vec![11u8; 4096]).unwrap();
    for p in [
        &unhashed_dep,
        &unhashed_so,
        &unhashed_build,
        &orphan_example,
    ] {
        set_mtime_recursive(p, d10);
    }

    // Depth-2 cross-target profile (`aarch64-unknown-linux-gnu/release`): 1 stale orphan -> PRUNE.
    let cross_orphan = cross_rel.join("deps/libcross_old-abcdef0123456789.rlib");
    fs::write(&cross_orphan, vec![12u8; 8192]).unwrap();
    set_mtime_recursive(&cross_orphan, d10);

    // Standing `.sweep-keep` target in `<vt>/pinned-target`: Phase 2 keeps whole dir,
    // while Target-GC STILL prunes provably stale incremental cache inside it!
    let pinned_vt = vt.join("pinned-target");
    let pinned_dbg = pinned_vt.join("debug");
    fs::create_dir_all(pinned_dbg.join(".fingerprint")).unwrap();
    fs::write(pinned_vt.join(".sweep-keep"), "standing\n").unwrap();
    let pinned_stale_inc = write_inc(&pinned_dbg, "pinned_crate-old999", 8192, d10);
    set_mtime_recursive(&pinned_vt, d10);

    // An interactive shell sitting in `<dev>/app` (parent repo!) MUST NOT block target-GC!
    let active_cwds = vec![repo.clone()];

    // 1. Dry-run: verifies exact counts, size_kb, formatting, and zero deletions.
    let dry = sweep(
        &SweepConfig {
            dev_dir: dev.clone(),
            vt_dir: vt.clone(),
            idle_days: 2,
            target_gc: true,
            target_age_days: 7,
            apply: false,
            now,
        },
        &active_cwds,
    );
    let dry_txt = format_report(&dry);
    assert!(
        dry_txt.contains("== cargo target gc (age > 7d)"),
        "{dry_txt}"
    );

    let gc_items: Vec<_> = dry
        .items
        .iter()
        .filter(|i| i.section == "target-gc")
        .collect();
    assert_eq!(gc_items.len(), 2, "expected 2 target-gc items:\n{dry_txt}");

    let app_dry = gc_items
        .iter()
        .find(|i| i.path == target.to_str().unwrap())
        .expect("app target item");
    assert_eq!(app_dry.action, "would-gc");
    // 2 stale incremental (`crate_a-111aaa`, `crate_b-old222`)
    // 5 units: B1 `oldcrate`, B1 `bsold`, B2 `syn-aaaa...`, C `9999888877776666`, C cross `abcdef0123456789`
    assert_eq!(
        app_dry.reason, "2 stale incremental, 5 superseded/orphan units",
        "{dry_txt}"
    );
    assert!(app_dry.size_kb.unwrap_or(0) > 0);

    let pinned_dry = gc_items
        .iter()
        .find(|i| i.path == pinned_vt.to_str().unwrap())
        .expect("pinned target item");
    assert_eq!(pinned_dry.action, "would-gc");
    assert_eq!(
        pinned_dry.reason,
        "1 stale incremental, 0 superseded/orphan units"
    );

    // Phase 2 must have kept `pinned-target` because of `.sweep-keep`.
    assert!(dry.items.iter().any(|i| i.section == "build-dirs"
        && i.action == "keep"
        && i.path == pinned_vt.to_str().unwrap()));
    // Dry-run must not delete anything!
    assert!(inc_old_sole.exists());
    assert!(b1_dep_rlib.exists());
    assert!(syn2_old_rlib.exists());
    assert!(orphan_rlib.exists());
    assert!(cross_orphan.exists());
    assert!(pinned_stale_inc.exists());

    // 2. `--apply`: deletes ONLY prunable items and matches dry-run bytes/counts exactly!
    let applied = sweep(
        &SweepConfig {
            dev_dir: dev.clone(),
            vt_dir: vt.clone(),
            idle_days: 2,
            target_gc: true,
            target_age_days: 7,
            apply: true,
            now,
        },
        &active_cwds,
    );
    let app_applied = applied
        .items
        .iter()
        .find(|i| i.section == "target-gc" && i.path == target.to_str().unwrap())
        .expect("applied app target item");
    assert_eq!(app_applied.action, "gc");
    assert_eq!(app_applied.reason, app_dry.reason);
    assert_eq!(app_applied.size_kb, app_dry.size_kb);
    assert_eq!(applied.freed_kb, dry.freed_kb);

    // Pruned items MUST be gone:
    for gone in [
        &inc_old_sole,
        &inc_superseded,
        &debug.join(".fingerprint/oldcrate-1111111111111111"),
        &b1_dep_rlib,
        &b1_dep_d,
        &b1_build,
        &b1_ex,
        &debug.join(".fingerprint/bsold-2222222222222222"),
        &b1_bs_build,
        &debug.join(".fingerprint/syn-aaaa111111111111"),
        &syn2_old_rlib,
        &orphan_rlib,
        &orphan_bin,
        &orphan_rcgu,
        &orphan_build,
        &cross_orphan,
        &pinned_stale_inc,
    ] {
        assert!(
            !gone.exists(),
            "expected pruned path gone: {}",
            gone.display()
        );
    }

    // Preserved items MUST all survive:
    for kept in [
        &inc_fresh,
        &inc_too_fresh,
        &inc_tied_1,
        &inc_tied_2,
        &inc_sole_4d,
        &debug.join(".fingerprint/recentold-3333333333333333"),
        &recentold_rlib,
        &debug.join(".fingerprint/warmdep-4444444444444444"),
        &warm_rlib,
        &debug.join(".fingerprint/syn-bbbb222222222222"),
        &syn2_new_rlib,
        &debug.join(".fingerprint/syn-cccc333333333333"),
        &syn1_rlib,
        &debug.join(".fingerprint/mycrate-dddd444444444444"),
        &debug.join(".fingerprint/mycrate-eeee555555555555"),
        &debug.join(".fingerprint/proc-macro2-f000111111111111"),
        &rbs_old_build,
        &debug.join(".fingerprint/proc-macro2-f000222222222222"),
        &debug.join(".fingerprint/nopath-f111111111111111"),
        &debug.join(".fingerprint/nopath-f111222222222222"),
        &debug.join(".fingerprint/corrupt-f222111111111111"),
        &corrupt_rlib,
        &recent_orphan_rlib,
        &recent_orphan_build,
        &unhashed_dep,
        &unhashed_so,
        &unhashed_build,
        &orphan_example,
        &pinned_vt,
    ] {
        assert!(
            kept.exists(),
            "expected kept path to survive: {}",
            kept.display()
        );
    }

    // 3. Idempotence: a follow-up dry-run reports zero target-gc items.
    let second = sweep(
        &SweepConfig {
            dev_dir: dev,
            vt_dir: vt,
            idle_days: 2,
            target_gc: true,
            target_age_days: 7,
            apply: false,
            now,
        },
        &active_cwds,
    );
    assert!(
        second.items.iter().all(|i| i.section != "target-gc"),
        "expected clean second pass: {:?}",
        second.items
    );
}

#[test]
fn target_gc_respects_flock_contention_no_gc_marker_symlinks_dedup_and_phase2_skip() {
    use std::os::fd::AsRawFd;
    use std::os::unix::fs::symlink;

    let (_tmp, root) = scratch();
    let dev = root.join("dev");
    let vt = root.join("vt");
    let external = root.join("external");
    fs::create_dir_all(&dev).unwrap();
    fs::create_dir_all(&vt).unwrap();
    fs::create_dir_all(&external).unwrap();

    let now = SystemTime::now();
    let d10 = now - Duration::from_secs(10 * 86_400);

    // 1. Target with 2 profiles (`debug` locked via real flock, `release` unlocked with stale file).
    let partial_target = dev.join("partial").join("target");
    let p_dbg = partial_target.join("debug");
    let p_rel = partial_target.join("release");
    for p in [&p_dbg, &p_rel] {
        fs::create_dir_all(p.join(".fingerprint")).unwrap();
        fs::create_dir_all(p.join("deps")).unwrap();
    }
    let dbg_lock_path = p_dbg.join(".cargo-lock");
    fs::write(&dbg_lock_path, "").unwrap();
    let dbg_stale = p_dbg.join("deps/liblocked-1111222233334444.rlib");
    let rel_stale = p_rel.join("deps/libunlocked-5555666677778888.rlib");
    fs::write(&dbg_stale, vec![1u8; 4096]).unwrap();
    fs::write(&rel_stale, vec![2u8; 4096]).unwrap();
    set_mtime_recursive(&partial_target, d10);

    // Hold real exclusive flock on `debug/.cargo-lock`.
    let lock_file = fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(&dbg_lock_path)
        .unwrap();
    // SAFETY: `lock_file` owns a live open fd.
    assert_eq!(
        unsafe { libc::flock(lock_file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) },
        0
    );

    // 2. Target with ALL profiles locked via `P/.cargo-build-lock` -> `keep` (`cargo build active`).
    let all_locked_target = dev.join("all_locked").join("target");
    let al_dbg = all_locked_target.join("debug");
    fs::create_dir_all(al_dbg.join(".fingerprint")).unwrap();
    fs::create_dir_all(al_dbg.join("deps")).unwrap();
    let build_lock_path = al_dbg.join(".cargo-build-lock");
    fs::write(&build_lock_path, "").unwrap();
    let al_stale = al_dbg.join("deps/libbusy-aaaa111122223333.rlib");
    fs::write(&al_stale, vec![3u8; 4096]).unwrap();
    set_mtime_recursive(&all_locked_target, d10);

    let build_lock_file = fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(&build_lock_path)
        .unwrap();
    // SAFETY: `build_lock_file` owns a live open fd.
    assert_eq!(
        unsafe { libc::flock(build_lock_file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) },
        0
    );

    // 3. Target with `.sweep-no-gc` -> skipped with `keep` (`.sweep-no-gc`).
    let no_gc_target = dev.join("opted_out").join("target");
    let ng_dbg = no_gc_target.join("debug");
    fs::create_dir_all(ng_dbg.join(".fingerprint")).unwrap();
    fs::create_dir_all(ng_dbg.join("deps")).unwrap();
    fs::write(no_gc_target.join(".sweep-no-gc"), "").unwrap();
    let ng_stale = ng_dbg.join("deps/libnogc-bbbb111122223333.rlib");
    fs::write(&ng_stale, vec![4u8; 4096]).unwrap();
    set_mtime_recursive(&no_gc_target, d10);

    // 4. Symlink safety:
    //    (a) `<dev>/symt/target` is a symlink to external Cargo target -> MUST be skipped.
    //    (b) Symlinks inside `deps/`, `build/`, `incremental/` pointing to external victim -> NEVER deleted.
    //    (c) Symlinked `.cargo-lock` -> fail-closed (profile skipped as `cargo build active`).
    let ext_target = external.join("real-target");
    let ext_dbg = ext_target.join("debug");
    fs::create_dir_all(ext_dbg.join(".fingerprint")).unwrap();
    fs::create_dir_all(ext_dbg.join("deps")).unwrap();
    let ext_stale = ext_dbg.join("deps/libext-cccc111122223333.rlib");
    fs::write(&ext_stale, vec![5u8; 4096]).unwrap();
    set_mtime_recursive(&ext_target, d10);
    fs::create_dir_all(dev.join("symt")).unwrap();
    symlink(&ext_target, dev.join("symt").join("target")).unwrap();

    let victim_file = external.join("victim.txt");
    let victim_dir = external.join("victim_dir");
    fs::write(&victim_file, "precious").unwrap();
    fs::create_dir_all(&victim_dir).unwrap();
    fs::write(victim_dir.join("keep.txt"), "precious").unwrap();
    set_mtime_recursive(&victim_file, d10);
    set_mtime_recursive(&victim_dir, d10);

    let sym_entries_target = dev.join("sym_entries").join("target");
    let se_dbg = sym_entries_target.join("debug");
    let se_rel = sym_entries_target.join("release");
    for p in [&se_dbg, &se_rel] {
        fs::create_dir_all(p.join(".fingerprint")).unwrap();
        fs::create_dir_all(p.join("deps")).unwrap();
        fs::create_dir_all(p.join("build")).unwrap();
        fs::create_dir_all(p.join("incremental")).unwrap();
    }
    symlink(&victim_file, se_dbg.join("deps/libv-dddd111122223333.rlib")).unwrap();
    symlink(&victim_dir, se_dbg.join("build/vpkg-dddd111122223333")).unwrap();
    symlink(&victim_dir, se_dbg.join("incremental/vcrate-12345")).unwrap();
    // Symlinked lock file in `release` -> fail-closed skip!
    symlink(&victim_file, se_rel.join(".cargo-lock")).unwrap();
    let se_rel_stale = se_rel.join("deps/librel-eeee111122223333.rlib");
    fs::write(&se_rel_stale, vec![6u8; 4096]).unwrap();
    set_mtime_recursive(&se_rel_stale, d10);

    // 5. Deduplication: two symlinks under `<dev>` pointing to the same repo -> scanned ONCE.
    let real_shared = external.join("shared-repo");
    let shared_target = real_shared.join("target");
    let shared_dbg = shared_target.join("debug");
    fs::create_dir_all(shared_dbg.join(".fingerprint")).unwrap();
    fs::create_dir_all(shared_dbg.join("deps")).unwrap();
    let shared_stale = shared_dbg.join("deps/libshared-ffff111122223333.rlib");
    fs::write(&shared_stale, vec![7u8; 4096]).unwrap();
    set_mtime_recursive(&shared_target, d10);
    symlink(&real_shared, dev.join("alias_a")).unwrap();
    symlink(&real_shared, dev.join("alias_b")).unwrap();

    // 6. Phase 2 orphan Cargo target in `<vt>/ghost-target`: removed by Phase 2, MUST NOT
    //    also appear in Phase 4 (`target-gc`) in dry-run!
    let ghost_vt = vt.join("ghost-target");
    let ghost_dbg = ghost_vt.join("debug");
    fs::create_dir_all(ghost_dbg.join(".fingerprint")).unwrap();
    fs::create_dir_all(ghost_dbg.join("deps")).unwrap();
    fs::write(
        ghost_vt.join("CACHEDIR.TAG"),
        "Signature: 8a477f597d28d172789f06886806bc55\n",
    )
    .unwrap();
    fs::write(
        ghost_dbg.join("deps/libghost-1234123412341234.rlib"),
        vec![8u8; 4096],
    )
    .unwrap();
    set_mtime_recursive(&ghost_vt, d10);

    // 7. Active cwd inside `cwd_target` skips it cleanly.
    let cwd_target = dev.join("cwd_busy").join("target");
    let cwd_dbg = cwd_target.join("debug");
    fs::create_dir_all(cwd_dbg.join(".fingerprint")).unwrap();
    fs::create_dir_all(cwd_dbg.join("deps")).unwrap();
    let cwd_stale = cwd_dbg.join("deps/libcwd-5678567856785678.rlib");
    fs::write(&cwd_stale, vec![9u8; 4096]).unwrap();
    set_mtime_recursive(&cwd_target, d10);

    let active_cwds = vec![cwd_target.clone()];

    // Dry-run first: must NOT create `.cargo-lock` in unlocked `p_rel`!
    let dry = sweep(
        &SweepConfig {
            dev_dir: dev.clone(),
            vt_dir: vt.clone(),
            idle_days: 2,
            target_gc: true,
            target_age_days: 7,
            apply: false,
            now,
        },
        &active_cwds,
    );
    assert!(
        !p_rel.join(".cargo-lock").exists(),
        "dry-run must never create .cargo-lock"
    );
    assert!(
        !p_rel.join(".cargo-build-lock").exists(),
        "dry-run must never create .cargo-build-lock"
    );

    // Check `partial_target` dry-run summary: 1 unit pruned in release, 1 profile skipped for lock.
    let partial_dry = dry
        .items
        .iter()
        .find(|i| i.section == "target-gc" && i.path == partial_target.to_str().unwrap())
        .expect("partial target item");
    assert_eq!(partial_dry.action, "would-gc");
    assert_eq!(
        partial_dry.reason,
        "0 stale incremental, 1 superseded/orphan units, 1 profile(s) skipped: cargo build active"
    );

    // Check `all_locked_target` -> keep (`cargo build active`).
    assert!(dry.items.iter().any(|i| {
        i.section == "target-gc"
            && i.action == "keep"
            && i.path == all_locked_target.to_str().unwrap()
            && i.reason == "cargo build active"
    }));

    // Check `no_gc_target` -> keep (`.sweep-no-gc`).
    assert!(dry.items.iter().any(|i| {
        i.section == "target-gc"
            && i.action == "keep"
            && i.path == no_gc_target.to_str().unwrap()
            && i.reason == ".sweep-no-gc"
    }));

    // Check `sym_entries_target` -> keep (`cargo build active`) due to symlinked `.cargo-lock`,
    // and zero symlinked artifacts planned for deletion!
    assert!(dry.items.iter().any(|i| {
        i.section == "target-gc"
            && i.action == "keep"
            && i.path == sym_entries_target.to_str().unwrap()
            && i.reason == "cargo build active"
    }));

    // Check deduplication of `alias_a` / `alias_b`: only ONE target-gc item for shared target!
    let shared_items: Vec<_> = dry
        .items
        .iter()
        .filter(|i| {
            i.section == "target-gc" && (i.path.contains("alias_a") || i.path.contains("alias_b"))
        })
        .collect();
    assert_eq!(
        shared_items.len(),
        1,
        "canonical dedup must scan shared target only once: {shared_items:?}"
    );

    // Check `ghost-target`: appears in `build-dirs` ONLY, NOT in `target-gc`!
    assert!(dry.items.iter().any(|i| {
        i.section == "build-dirs" && i.action == "would-rm" && i.path == ghost_vt.to_str().unwrap()
    }));
    assert!(
        !dry.items
            .iter()
            .any(|i| i.section == "target-gc" && i.path == ghost_vt.to_str().unwrap()),
        "phase-2 removed target must not be double-counted in target-gc"
    );

    // Check `cwd_target` skipped as `process inside`.
    assert!(dry.items.iter().any(|i| {
        i.section == "target-gc"
            && i.action == "keep"
            && i.path == cwd_target.to_str().unwrap()
            && i.reason == "process inside"
    }));

    // Apply: unlocks nothing we held; prunes only unlocked eligible artifacts.
    let applied = sweep(
        &SweepConfig {
            dev_dir: dev,
            vt_dir: vt,
            idle_days: 2,
            target_gc: true,
            target_age_days: 7,
            apply: true,
            now,
        },
        &active_cwds,
    );
    assert!(applied.items.iter().all(|i| i.action != "error"));

    // Pruned:
    assert!(!rel_stale.exists());
    assert!(!shared_stale.exists());
    assert!(!ghost_vt.exists());

    // Untouched:
    assert!(
        dbg_stale.exists(),
        "flocked debug profile must stay untouched"
    );
    assert!(
        al_stale.exists(),
        "flocked build-lock profile must stay untouched"
    );
    assert!(ng_stale.exists(), ".sweep-no-gc target must stay untouched");
    assert!(
        ext_stale.exists(),
        "symlinked target dir must stay untouched"
    );
    assert!(
        se_rel_stale.exists(),
        "symlinked .cargo-lock must fail closed"
    );
    assert!(
        victim_file.exists(),
        "symlink target file must stay untouched"
    );
    assert!(
        victim_dir.join("keep.txt").exists(),
        "symlink target dir must stay untouched"
    );
    assert!(
        fs::symlink_metadata(se_dbg.join("deps/libv-dddd111122223333.rlib")).is_ok(),
        "symlink in deps/ must not be deleted"
    );
    assert!(
        cwd_stale.exists(),
        "target with active cwd must stay untouched"
    );

    drop(lock_file);
    drop(build_lock_file);
}

#[test]
fn target_gc_handles_root_cargo_lock_phase1_worktree_skip_disabled_and_delete_errors() {
    use std::os::fd::AsRawFd;
    use std::os::unix::fs::PermissionsExt;

    let (_tmp, root) = scratch();
    let dev = root.join("dev");
    let vt = root.join("vt");
    let origin = root.join("origin.git");
    let repo = dev.join("wtgc");
    fs::create_dir_all(&dev).unwrap();
    fs::create_dir_all(&vt).unwrap();

    git(
        &root,
        &[
            "init",
            "-q",
            "--bare",
            "-b",
            "main",
            origin.to_str().unwrap(),
        ],
    );
    git(&root, &["init", "-q", "-b", "main", repo.to_str().unwrap()]);
    git(
        &repo,
        &["remote", "add", "origin", origin.to_str().unwrap()],
    );
    fs::write(repo.join("README.md"), "hi\n").unwrap();
    git(&repo, &["add", "README.md"]);
    git(&repo, &["commit", "-q", "-m", "init"]);
    git(&repo, &["push", "-q", "-u", "origin", "main"]);
    git(&repo, &["remote", "set-head", "origin", "main"]);

    let now = SystemTime::now();
    let d10 = now - Duration::from_secs(10 * 86_400);

    // 1. Clean merged worktree containing a real Cargo target with stale files:
    //    Phase 1 removes the worktree; dry-run MUST NOT double-count its `target/` in Phase 4!
    let wt = dev.join("wtgc-wt-merged");
    git(
        &repo,
        &[
            "worktree",
            "add",
            "-q",
            "-b",
            "merged",
            wt.to_str().unwrap(),
            "origin/main",
        ],
    );
    let wt_dbg = wt.join("target/debug");
    fs::create_dir_all(wt_dbg.join(".fingerprint")).unwrap();
    fs::create_dir_all(wt_dbg.join("deps")).unwrap();
    fs::write(
        wt_dbg.join("deps/libwt-1111222233334444.rlib"),
        vec![1u8; 8192],
    )
    .unwrap();
    set_mtime_recursive(&wt, d10);

    // 2. Target locked at root `T/.cargo-lock` -> skipped (`cargo build active`).
    let root_locked = dev.join("root_locked").join("target");
    let rl_dbg = root_locked.join("debug");
    fs::create_dir_all(rl_dbg.join(".fingerprint")).unwrap();
    fs::create_dir_all(rl_dbg.join("deps")).unwrap();
    let root_lock_path = root_locked.join(".cargo-lock");
    fs::write(&root_lock_path, "").unwrap();
    let rl_stale = rl_dbg.join("deps/librootlock-aaaa111122223333.rlib");
    fs::write(&rl_stale, vec![2u8; 4096]).unwrap();
    set_mtime_recursive(&root_locked, d10);

    let root_lock_file = fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(&root_lock_path)
        .unwrap();
    // SAFETY: `root_lock_file` owns a live open fd.
    assert_eq!(
        unsafe { libc::flock(root_lock_file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) },
        0
    );

    // 3. Dry-run verifies Phase 1 worktree target is NOT in `target-gc`, and root lock skips.
    let dry = sweep(
        &SweepConfig {
            dev_dir: dev.clone(),
            vt_dir: vt.clone(),
            idle_days: 2,
            target_gc: true,
            target_age_days: 7,
            apply: false,
            now,
        },
        &[],
    );
    assert!(dry.items.iter().any(|i| i.section == "worktrees"
        && i.action == "would-rm"
        && i.path == wt.to_str().unwrap()));
    assert!(
        !dry.items
            .iter()
            .any(|i| i.section == "target-gc" && i.path.starts_with(wt.to_str().unwrap())),
        "worktree removed in phase 1 must not be double-counted in phase 4: {:?}",
        dry.items
    );
    assert!(dry.items.iter().any(|i| {
        i.section == "target-gc"
            && i.action == "keep"
            && i.path == root_locked.to_str().unwrap()
            && i.reason == "cargo build active"
    }));

    // 4. `target_gc: false` skips phase 4 completely.
    let disabled = sweep(
        &SweepConfig {
            dev_dir: dev.clone(),
            vt_dir: vt.clone(),
            idle_days: 2,
            target_gc: false,
            target_age_days: 7,
            apply: false,
            now,
        },
        &[],
    );
    assert!(disabled.items.iter().all(|i| i.section != "target-gc"));
    assert!(format_report(&disabled).contains("== cargo target gc (disabled)"));

    // 5. Failed deletion under `--apply` records `action: "error"` and adds 0 bytes to `freed_kb`.
    drop(root_lock_file);
    let err_dev = root.join("err_dev");
    let err_vt = root.join("err_vt");
    let err_target = err_dev.join("ro_app").join("target");
    let err_dbg = err_target.join("debug");
    let err_deps = err_dbg.join("deps");
    fs::create_dir_all(err_dbg.join(".fingerprint")).unwrap();
    fs::create_dir_all(&err_deps).unwrap();
    fs::create_dir_all(&err_vt).unwrap();
    fs::write(
        err_deps.join("libstuck-deadbeefcafebabe.rlib"),
        vec![9u8; 65_536],
    )
    .unwrap();
    set_mtime_recursive(&err_target, d10);

    // SAFETY: `geteuid` has no preconditions.
    let is_root = unsafe { libc::geteuid() } == 0;
    if !is_root {
        fs::set_permissions(&err_deps, fs::Permissions::from_mode(0o555)).unwrap();
        let rep = sweep(
            &SweepConfig {
                dev_dir: err_dev.clone(),
                vt_dir: err_vt.clone(),
                idle_days: 2,
                target_gc: true,
                target_age_days: 7,
                apply: true,
                now,
            },
            &[],
        );
        fs::set_permissions(&err_deps, fs::Permissions::from_mode(0o755)).unwrap();
        assert!(
            rep.items.iter().any(|i| {
                i.section == "target-gc"
                    && i.action == "error"
                    && i.path == err_target.to_str().unwrap()
            }),
            "expected error item for failed target-gc delete: {:?}",
            rep.items
        );
        assert_eq!(
            rep.freed_kb, 0,
            "failed target-gc removal must not add bytes to freed_kb"
        );
    }
}
