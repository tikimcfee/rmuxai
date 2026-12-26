//! Hermetic `tempfile` tests for `disk-sweep` safety guards, dry-run default, and `--apply`.

use std::ffi::CString;
use std::fs;
use std::os::fd::AsRawFd;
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

fn default_cfg(dev: &Path, vt: &Path, apply: bool, now: SystemTime) -> SweepConfig {
    SweepConfig {
        dev_dir: dev.to_path_buf(),
        vt_dir: vt.to_path_buf(),
        idle_days: 2,
        target_gc: true,
        target_age_days: 7,
        apply,
        now,
    }
}

fn init_classic_profile(profile: &Path, with_lock: bool) {
    for sub in [".fingerprint", "deps", "build", "examples", "incremental"] {
        fs::create_dir_all(profile.join(sub)).unwrap();
    }
    if with_lock {
        fs::write(profile.join(".cargo-lock"), "").unwrap();
    }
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

fn hold_flock(path: &Path, shared: bool) -> fs::File {
    let file = fs::OpenOptions::new()
        .read(true)
        .write(!shared)
        .open(path)
        .unwrap();
    let op = if shared { libc::LOCK_SH } else { libc::LOCK_EX } | libc::LOCK_NB;
    // SAFETY: `file` owns a live open file descriptor.
    assert_eq!(
        unsafe { libc::flock(file.as_raw_fd(), op) },
        0,
        "flock failed on {}",
        path.display()
    );
    file
}

fn list_sorted_entries(dir: &Path) -> Vec<String> {
    if !dir.is_dir() {
        return Vec::new();
    }
    let mut names: Vec<String> = fs::read_dir(dir)
        .unwrap()
        .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
        .collect();
    names.sort();
    names
}

#[test]
fn rule_a_prunes_only_stale_incremental() {
    let (_tmp, root) = scratch();
    let dev = root.join("dev");
    let vt = root.join("vt");
    fs::create_dir_all(&dev).unwrap();
    fs::create_dir_all(&vt).unwrap();

    let now = SystemTime::now();
    let d1 = now - Duration::from_secs(86_400);
    let d4 = now - Duration::from_secs(4 * 86_400);
    let d10 = now - Duration::from_secs(10 * 86_400);

    let target = dev.join("app").join("target");
    let debug = target.join("debug");
    init_classic_profile(&debug, true);

    let inc_old = write_inc(&debug, "crate_a-111aaa", 8192, d10); // > 7d -> PRUNE
    // Older sibling at 4d alongside 1d sibling MUST survive (no 2d superseded rule!).
    let inc_sibling_4d = write_inc(&debug, "crate_b-old222", 8192, d4);
    let inc_sibling_1d = write_inc(&debug, "crate_b-new333", 8192, d1);
    let inc_sole_4d = write_inc(&debug, "crate_c-sole4d", 4096, d4);

    let dry = sweep(&default_cfg(&dev, &vt, false, now), &[]);
    let item = dry
        .items
        .iter()
        .find(|i| i.section == "target-gc" && i.path == target.to_str().unwrap())
        .expect("target-gc dry-run item");
    assert_eq!(item.action, "would-gc");
    assert_eq!(item.reason, "1 stale incremental");
    assert!(item.size_kb.unwrap_or(0) > 0);
    assert!(inc_old.exists(), "dry-run must not delete");

    let applied = sweep(&default_cfg(&dev, &vt, true, now), &[]);
    let app_item = applied
        .items
        .iter()
        .find(|i| i.section == "target-gc" && i.path == target.to_str().unwrap())
        .expect("target-gc apply item");
    assert_eq!(app_item.action, "gc");
    assert_eq!(app_item.reason, item.reason);
    assert_eq!(app_item.size_kb, item.size_kb);
    assert_eq!(applied.freed_kb, dry.freed_kb);

    assert!(!inc_old.exists(), "stale > 7d incremental should be pruned");
    assert!(
        inc_sibling_4d.exists(),
        "4d sibling incremental must survive target_age_days=7"
    );
    assert!(
        inc_sibling_1d.exists(),
        "fresh incremental session must survive"
    );
    assert!(inc_sole_4d.exists(), "4d sole incremental must survive");

    // Idempotent second pass reports zero target-gc items.
    let second = sweep(&default_cfg(&dev, &vt, false, now), &[]);
    assert!(
        second.items.iter().all(|i| i.section != "target-gc"),
        "expected clean second pass, got: {:?}",
        second.items
    );
}

#[test]
fn rule_b1_prunes_only_old_rustc_units() {
    let (_tmp, root) = scratch();
    let dev = root.join("dev");
    let vt = root.join("vt");
    fs::create_dir_all(&dev).unwrap();
    fs::create_dir_all(&vt).unwrap();

    let now = SystemTime::now();
    let d1 = now - Duration::from_secs(86_400);
    let d3 = now - Duration::from_secs(3 * 86_400);
    let d10 = now - Duration::from_secs(10 * 86_400);
    let d20 = now - Duration::from_secs(20 * 86_400);

    let target = dev.join("app").join("target");
    let debug = target.join("debug");
    init_classic_profile(&debug, true);

    // Old rustc=1000 unit (10d > 7d) + correlated deps/build/examples -> PRUNE.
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

    // Old `run-build-script` (path=0) with old rustc=1000 -> PRUNE via Rule B1.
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

    // Warm current-rustc unit (20d old, rustc=2000) -> KEEP.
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

    // Two current-rustc units with byte-identical metadata (different hashes via dep feature
    // unification / clippy wrapper) -> BOTH MUST SURVIVE (Rule B2 removed!).
    let same_json =
        r#"{"rustc":2000,"path":2002,"target":10,"profile":20,"compile_kind":0,"features":"[]"}"#;
    write_fp(
        &debug,
        "mid-aaaa111111111111",
        "lib-mid.json",
        same_json,
        d10,
    );
    let mid_a_rlib = debug.join("deps/libmid-aaaa111111111111.rlib");
    fs::write(&mid_a_rlib, vec![5u8; 8192]).unwrap();
    set_mtime_recursive(&mid_a_rlib, d10);

    write_fp(
        &debug,
        "mid-bbbb222222222222",
        "lib-mid.json",
        same_json,
        d1,
    );
    let mid_b_rlib = debug.join("deps/libmid-bbbb222222222222.rlib");
    fs::write(&mid_b_rlib, vec![6u8; 8192]).unwrap();
    set_mtime_recursive(&mid_b_rlib, d1);

    // Corrupt fingerprint JSON -> fail-closed KEEP, hash stays protected from Rule C.
    write_fp(
        &debug,
        "corrupt-f222111111111111",
        "lib-corrupt.json",
        "{bad",
        d10,
    );
    let corrupt_rlib = debug.join("deps/libcorrupt-f222111111111111.rlib");
    fs::write(&corrupt_rlib, vec![7u8; 4096]).unwrap();
    set_mtime_recursive(&corrupt_rlib, d10);

    // Second target where two distinct `rustc` hashes tie at max mtime -> fail-closed KEEP ALL.
    let tied_target = dev.join("tied").join("target");
    let tied_dbg = tied_target.join("debug");
    init_classic_profile(&tied_dbg, true);
    write_fp(
        &tied_dbg,
        "a-1111111111111111",
        "lib-a.json",
        r#"{"rustc":2000}"#,
        d1,
    );
    write_fp(
        &tied_dbg,
        "b-2222222222222222",
        "lib-b.json",
        r#"{"rustc":3000}"#,
        d1,
    );
    write_fp(
        &tied_dbg,
        "old-3333333333333333",
        "lib-old.json",
        r#"{"rustc":1000}"#,
        d10,
    );

    let dry = sweep(&default_cfg(&dev, &vt, false, now), &[]);
    let gc_items: Vec<_> = dry
        .items
        .iter()
        .filter(|i| i.section == "target-gc")
        .collect();
    assert_eq!(
        gc_items.len(),
        1,
        "tied target must not prune: {gc_items:?}"
    );
    assert_eq!(gc_items[0].action, "would-gc");
    assert_eq!(gc_items[0].path, target.to_str().unwrap());
    assert_eq!(gc_items[0].reason, "2 old-rustc units");
    assert!(gc_items[0].size_kb.unwrap_or(0) > 0);

    let applied = sweep(&default_cfg(&dev, &vt, true, now), &[]);
    let app_item = applied
        .items
        .iter()
        .find(|i| i.section == "target-gc" && i.path == target.to_str().unwrap())
        .expect("applied item");
    assert_eq!(app_item.action, "gc");
    assert_eq!(app_item.reason, gc_items[0].reason);
    assert_eq!(app_item.size_kb, gc_items[0].size_kb);

    for gone in [
        &debug.join(".fingerprint/oldcrate-1111111111111111"),
        &b1_dep_rlib,
        &b1_dep_d,
        &b1_build,
        &b1_ex,
        &debug.join(".fingerprint/bsold-2222222222222222"),
        &b1_bs_build,
    ] {
        assert!(!gone.exists(), "expected pruned: {}", gone.display());
    }

    for kept in [
        &debug.join(".fingerprint/recentold-3333333333333333"),
        &recentold_rlib,
        &debug.join(".fingerprint/warmdep-4444444444444444"),
        &warm_rlib,
        &debug.join(".fingerprint/mid-aaaa111111111111"),
        &mid_a_rlib,
        &debug.join(".fingerprint/mid-bbbb222222222222"),
        &mid_b_rlib,
        &debug.join(".fingerprint/corrupt-f222111111111111"),
        &corrupt_rlib,
        &tied_dbg.join(".fingerprint/old-3333333333333333"),
    ] {
        assert!(kept.exists(), "expected kept: {}", kept.display());
    }

    let second = sweep(&default_cfg(&dev, &vt, false, now), &[]);
    assert!(
        second.items.iter().all(|i| i.section != "target-gc"),
        "expected clean second pass, got: {:?}",
        second.items
    );
}

#[test]
fn rule_c_prunes_only_orphan_hashed_artifacts() {
    let (_tmp, root) = scratch();
    let dev = root.join("dev");
    let vt = root.join("vt");
    fs::create_dir_all(&dev).unwrap();
    fs::create_dir_all(&vt).unwrap();

    let now = SystemTime::now();
    let d3 = now - Duration::from_secs(3 * 86_400);
    let d10 = now - Duration::from_secs(10 * 86_400);

    let target = dev.join("app").join("target");
    let debug = target.join("debug");
    let cross_rel = target.join("aarch64-unknown-linux-gnu").join("release");
    init_classic_profile(&debug, true);
    init_classic_profile(&cross_rel, true);

    // Live fingerprint protects its deps artifact even at 10d.
    write_fp(
        &debug,
        "live-aaaa111111111111",
        "lib-live.json",
        r#"{"rustc":2000}"#,
        d10,
    );
    let live_rlib = debug.join("deps/liblive-aaaa111111111111.rlib");
    fs::write(&live_rlib, vec![1u8; 4096]).unwrap();
    set_mtime_recursive(&live_rlib, d10);

    // Stale orphans (> 7d) across depth-1 and depth-2 profiles -> PRUNE (5 artifacts total).
    let orphan_rlib = debug.join("deps/liborphan-9999888877776666.rlib");
    let orphan_bin = debug.join("deps/orphan_test-9999888877776666");
    let orphan_rcgu = debug.join("deps/orphan-9999888877776666.3k4j5h.rcgu.o");
    let orphan_build = debug.join("build/orphanpkg-9999888877776666");
    let cross_orphan = cross_rel.join("deps/libcross_old-abcdef0123456789.rlib");
    fs::write(&orphan_rlib, vec![2u8; 8192]).unwrap();
    fs::write(&orphan_bin, vec![2u8; 4096]).unwrap();
    fs::write(&orphan_rcgu, vec![2u8; 4096]).unwrap();
    fs::create_dir_all(&orphan_build).unwrap();
    fs::write(orphan_build.join("out.bin"), vec![2u8; 4096]).unwrap();
    fs::write(&cross_orphan, vec![3u8; 8192]).unwrap();
    for p in [
        &orphan_rlib,
        &orphan_bin,
        &orphan_rcgu,
        &orphan_build,
        &cross_orphan,
    ] {
        set_mtime_recursive(p, d10);
    }

    // Recent orphans (3d < 7d) -> KEEP.
    let recent_orphan_rlib = debug.join("deps/librecent-8888777766665555.rlib");
    let recent_orphan_build = debug.join("build/recent-8888777766665555");
    fs::write(&recent_orphan_rlib, vec![4u8; 4096]).unwrap();
    fs::create_dir_all(&recent_orphan_build).unwrap();
    set_mtime_recursive(&recent_orphan_rlib, d3);
    set_mtime_recursive(&recent_orphan_build, d3);

    // Unhashed files/dirs + examples binary (never Rule C) -> KEEP.
    let unhashed_dep = debug.join("deps/unhashed_tool");
    let unhashed_so = debug.join("deps/libcustom.so");
    let unhashed_build = debug.join("build/not-a-hash-dir");
    let orphan_example = debug.join("examples/orphan_ex-7777666655554444");
    fs::write(&unhashed_dep, vec![5u8; 4096]).unwrap();
    fs::write(&unhashed_so, vec![5u8; 4096]).unwrap();
    fs::create_dir_all(&unhashed_build).unwrap();
    fs::write(&orphan_example, vec![5u8; 4096]).unwrap();
    for p in [
        &unhashed_dep,
        &unhashed_so,
        &unhashed_build,
        &orphan_example,
    ] {
        set_mtime_recursive(p, d10);
    }

    let dry = sweep(&default_cfg(&dev, &vt, false, now), &[]);
    let item = dry
        .items
        .iter()
        .find(|i| i.section == "target-gc" && i.path == target.to_str().unwrap())
        .expect("rule C dry-run item");
    assert_eq!(item.action, "would-gc");
    assert_eq!(item.reason, "5 orphan artifacts");
    assert!(item.size_kb.unwrap_or(0) > 0);

    let applied = sweep(&default_cfg(&dev, &vt, true, now), &[]);
    let app_item = applied
        .items
        .iter()
        .find(|i| i.section == "target-gc" && i.path == target.to_str().unwrap())
        .expect("rule C apply item");
    assert_eq!(app_item.action, "gc");
    assert_eq!(app_item.reason, item.reason);
    assert_eq!(app_item.size_kb, item.size_kb);

    for gone in [
        &orphan_rlib,
        &orphan_bin,
        &orphan_rcgu,
        &orphan_build,
        &cross_orphan,
    ] {
        assert!(!gone.exists(), "expected orphan pruned: {}", gone.display());
    }
    for kept in [
        &live_rlib,
        &recent_orphan_rlib,
        &recent_orphan_build,
        &unhashed_dep,
        &unhashed_so,
        &unhashed_build,
        &orphan_example,
    ] {
        assert!(
            kept.exists(),
            "expected non-orphan kept: {}",
            kept.display()
        );
    }

    let second = sweep(&default_cfg(&dev, &vt, false, now), &[]);
    assert!(
        second.items.iter().all(|i| i.section != "target-gc"),
        "expected clean second pass, got: {:?}",
        second.items
    );
}

#[test]
fn flock_contention_skips_active_profile() {
    let (_tmp, root) = scratch();
    let dev = root.join("dev");
    let vt = root.join("vt");
    fs::create_dir_all(&dev).unwrap();
    fs::create_dir_all(&vt).unwrap();

    let now = SystemTime::now();
    let d10 = now - Duration::from_secs(10 * 86_400);

    // 1. Partial lock: `debug/.cargo-lock` held LOCK_SH (real Cargo behavior); `release` unlocked.
    let partial_target = dev.join("partial").join("target");
    let p_dbg = partial_target.join("debug");
    let p_rel = partial_target.join("release");
    init_classic_profile(&p_dbg, true);
    init_classic_profile(&p_rel, true);
    let dbg_stale = p_dbg.join("deps/liblocked-1111222233334444.rlib");
    let rel_stale = p_rel.join("deps/libunlocked-5555666677778888.rlib");
    fs::write(&dbg_stale, vec![1u8; 4096]).unwrap();
    fs::write(&rel_stale, vec![2u8; 4096]).unwrap();
    set_mtime_recursive(&partial_target, d10);
    let _dbg_lock = hold_flock(&p_dbg.join(".cargo-lock"), true);

    // 2. `P/.cargo-build-lock` held LOCK_EX -> skip whole target.
    let build_locked = dev.join("build_locked").join("target");
    let bl_dbg = build_locked.join("debug");
    init_classic_profile(&bl_dbg, false);
    let bl_lock_path = bl_dbg.join(".cargo-build-lock");
    fs::write(&bl_lock_path, "").unwrap();
    let bl_stale = bl_dbg.join("deps/libbl-aaaa111122223333.rlib");
    fs::write(&bl_stale, vec![3u8; 4096]).unwrap();
    set_mtime_recursive(&build_locked, d10);
    let _bl_lock = hold_flock(&bl_lock_path, false);

    // 3. `P/.cargo-artifact-lock` held LOCK_EX -> skip whole target (D2).
    let artifact_locked = dev.join("artifact_locked").join("target");
    let al_dbg = artifact_locked.join("debug");
    init_classic_profile(&al_dbg, true);
    let al_lock_path = al_dbg.join(".cargo-artifact-lock");
    fs::write(&al_lock_path, "").unwrap();
    let al_stale = al_dbg.join("deps/libal-bbbb111122223333.rlib");
    fs::write(&al_stale, vec![4u8; 4096]).unwrap();
    set_mtime_recursive(&artifact_locked, d10);
    let _al_lock = hold_flock(&al_lock_path, false);

    // 4. Root `T/.cargo-lock` held LOCK_EX -> skip whole target.
    let root_locked = dev.join("root_locked").join("target");
    let rl_dbg = root_locked.join("debug");
    init_classic_profile(&rl_dbg, false);
    let rl_lock_path = root_locked.join(".cargo-lock");
    fs::write(&rl_lock_path, "").unwrap();
    let rl_stale = rl_dbg.join("deps/librl-cccc111122223333.rlib");
    fs::write(&rl_stale, vec![5u8; 4096]).unwrap();
    set_mtime_recursive(&root_locked, d10);
    let _rl_lock = hold_flock(&rl_lock_path, false);

    let dry = sweep(&default_cfg(&dev, &vt, false, now), &[]);

    assert!(
        !p_rel.join(".cargo-build-lock").exists() && !p_rel.join(".cargo-artifact-lock").exists(),
        "dry-run must never create missing Cargo lock files"
    );

    let partial_dry = dry
        .items
        .iter()
        .find(|i| i.section == "target-gc" && i.path == partial_target.to_str().unwrap())
        .expect("partial target item");
    assert_eq!(partial_dry.action, "would-gc");
    assert_eq!(
        partial_dry.reason,
        "1 orphan artifact, 1 profile(s) skipped: cargo build active"
    );

    for locked_target in [&build_locked, &artifact_locked, &root_locked] {
        assert!(
            dry.items.iter().any(|i| {
                i.section == "target-gc"
                    && i.action == "keep"
                    && i.path == locked_target.to_str().unwrap()
                    && i.reason == "cargo build active"
            }),
            "expected cargo build active keep for {}: {:?}",
            locked_target.display(),
            dry.items
        );
    }

    let applied = sweep(&default_cfg(&dev, &vt, true, now), &[]);
    assert!(applied.items.iter().all(|i| i.action != "error"));
    assert!(
        !rel_stale.exists(),
        "unlocked release orphan should be pruned"
    );
    assert!(
        dbg_stale.exists(),
        "shared-locked debug must stay untouched"
    );
    assert!(
        bl_stale.exists(),
        "build-locked profile must stay untouched"
    );
    assert!(
        al_stale.exists(),
        "artifact-locked profile must stay untouched"
    );
    assert!(rl_stale.exists(), "root-locked target must stay untouched");
}

#[test]
fn missing_lock_file_fails_closed() {
    let (_tmp, root) = scratch();
    let dev = root.join("dev");
    let vt = root.join("vt");
    fs::create_dir_all(&dev).unwrap();
    fs::create_dir_all(&vt).unwrap();

    let now = SystemTime::now();
    let d10 = now - Duration::from_secs(10 * 86_400);

    // 1. Target whose only profile has ZERO Cargo lock files -> fail-closed keep.
    let no_lock_target = dev.join("nolock").join("target");
    let nl_dbg = no_lock_target.join("debug");
    init_classic_profile(&nl_dbg, false);
    let nl_inc = write_inc(&nl_dbg, "crate_a-old111", 8192, d10);
    let nl_orphan = nl_dbg.join("deps/libnl-1111222233334444.rlib");
    fs::write(&nl_orphan, vec![1u8; 4096]).unwrap();
    set_mtime_recursive(&no_lock_target, d10);

    // 2. Target with one locked-present profile (`debug`) and one lockless profile (`release`).
    let mixed_target = dev.join("mixed").join("target");
    let m_dbg = mixed_target.join("debug");
    let m_rel = mixed_target.join("release");
    init_classic_profile(&m_dbg, true);
    init_classic_profile(&m_rel, false);
    let m_dbg_orphan = m_dbg.join("deps/libdbg-aaaa111122223333.rlib");
    let m_rel_orphan = m_rel.join("deps/librel-bbbb111122223333.rlib");
    fs::write(&m_dbg_orphan, vec![2u8; 4096]).unwrap();
    fs::write(&m_rel_orphan, vec![3u8; 4096]).unwrap();
    set_mtime_recursive(&mixed_target, d10);

    let dry = sweep(&default_cfg(&dev, &vt, false, now), &[]);
    assert!(
        dry.items.iter().any(|i| {
            i.section == "target-gc"
                && i.action == "keep"
                && i.path == no_lock_target.to_str().unwrap()
                && i.reason == "no cargo lock file"
        }),
        "lockless target must report keep (no cargo lock file): {:?}",
        dry.items
    );

    let mixed_dry = dry
        .items
        .iter()
        .find(|i| i.section == "target-gc" && i.path == mixed_target.to_str().unwrap())
        .expect("mixed target item");
    assert_eq!(mixed_dry.action, "would-gc");
    assert_eq!(
        mixed_dry.reason,
        "1 orphan artifact, 1 profile(s) skipped: no cargo lock file"
    );

    let applied = sweep(&default_cfg(&dev, &vt, true, now), &[]);
    assert!(applied.items.iter().all(|i| i.action != "error"));
    assert!(
        nl_inc.exists(),
        "lockless incremental must never be deleted"
    );
    assert!(nl_orphan.exists(), "lockless orphan must never be deleted");
    assert!(
        !nl_dbg.join(".cargo-lock").exists()
            && !nl_dbg.join(".cargo-build-lock").exists()
            && !nl_dbg.join(".cargo-artifact-lock").exists(),
        "sweeper must never synthesize lock files"
    );
    assert!(!m_dbg_orphan.exists(), "profile with lock should prune");
    assert!(
        m_rel_orphan.exists(),
        "lockless sibling profile must stay untouched"
    );
}

#[test]
fn new_cargo_build_dir_layout_runs_incremental_gc_and_reports_visibility() {
    let (_tmp, root) = scratch();
    let dev = root.join("dev");
    let vt = root.join("vt");
    fs::create_dir_all(&dev).unwrap();
    fs::create_dir_all(&vt).unwrap();

    let now = SystemTime::now();
    let d1 = now - Duration::from_secs(86_400);
    let d10 = now - Duration::from_secs(10 * 86_400);

    // 1. Cargo >= 1.99 target with depth-1 `debug` + depth-2 cross `debug` (no `.fingerprint/`).
    let stale_target = dev.join("new_stale").join("target");
    let ns_dbg = stale_target.join("debug");
    let ns_cross = stale_target.join("aarch64-unknown-linux-gnu").join("debug");
    let ns_build_unit = ns_dbg.join("build/demo/ddeb22115ddda348/out");
    fs::create_dir_all(&ns_build_unit).unwrap();
    fs::write(ns_build_unit.join("demo.rlib"), vec![1u8; 4096]).unwrap();
    fs::create_dir_all(ns_dbg.join("incremental")).unwrap();
    fs::write(ns_dbg.join(".cargo-lock"), "").unwrap();
    fs::write(ns_dbg.join(".cargo-build-lock"), "").unwrap();
    fs::write(ns_dbg.join(".cargo-artifact-lock"), "").unwrap();
    let ns_inc_stale = write_inc(&ns_dbg, "demo-old111", 8192, d10);
    let ns_inc_fresh = write_inc(&ns_dbg, "demo-fresh222", 8192, d1);
    set_mtime_recursive(&ns_build_unit, d10);

    fs::create_dir_all(ns_cross.join("incremental")).unwrap();
    fs::write(ns_cross.join(".cargo-artifact-lock"), "").unwrap();
    let ns_cross_stale = write_inc(&ns_cross, "demo-cross333", 8192, d10);

    // 2. Cargo >= 1.99 release-only target (no `.fingerprint/`, no `incremental/`, only `build/`).
    let clean_target = dev.join("new_clean").join("target");
    let nc_rel = clean_target.join("release");
    fs::create_dir_all(nc_rel.join("build/demo/0123456789abcdef")).unwrap();
    fs::write(nc_rel.join(".cargo-build-lock"), "").unwrap();
    set_mtime_recursive(&clean_target, d10);

    // 3. Cargo >= 1.99 target with active `.cargo-artifact-lock` -> skipped (`cargo build active`).
    let locked_target = dev.join("new_locked").join("target");
    let nl_dbg = locked_target.join("debug");
    fs::create_dir_all(nl_dbg.join("incremental")).unwrap();
    let nl_lock_path = nl_dbg.join(".cargo-artifact-lock");
    fs::write(&nl_lock_path, "").unwrap();
    let nl_inc_stale = write_inc(&nl_dbg, "locked-old444", 8192, d10);
    let _nl_lock = hold_flock(&nl_lock_path, false);

    // Dry-run checks visibility for all 3 targets.
    let dry = sweep(&default_cfg(&dev, &vt, false, now), &[]);
    let stale_dry = dry
        .items
        .iter()
        .find(|i| i.section == "target-gc" && i.path == stale_target.to_str().unwrap())
        .expect("new_stale dry-run item");
    assert_eq!(stale_dry.action, "would-gc");
    assert_eq!(
        stale_dry.reason,
        "2 stale incremental, new build-dir layout: incremental GC only"
    );

    assert!(
        dry.items.iter().any(|i| {
            i.section == "target-gc"
                && i.action == "keep"
                && i.path == clean_target.to_str().unwrap()
                && i.reason == "new build-dir layout (incremental GC only, none stale)"
        }),
        "clean new-layout target must never be silently ignored: {:?}",
        dry.items
    );

    assert!(
        dry.items.iter().any(|i| {
            i.section == "target-gc"
                && i.action == "keep"
                && i.path == locked_target.to_str().unwrap()
                && i.reason == "cargo build active"
        }),
        "locked new-layout target must report cargo build active: {:?}",
        dry.items
    );

    // Apply prunes only stale incremental dirs; `build/` and fresh incremental survive.
    let applied = sweep(&default_cfg(&dev, &vt, true, now), &[]);
    assert!(applied.items.iter().all(|i| i.action != "error"));
    assert!(!ns_inc_stale.exists());
    assert!(!ns_cross_stale.exists());
    assert!(ns_inc_fresh.exists(), "fresh incremental must survive");
    assert!(
        ns_build_unit.join("demo.rlib").exists(),
        "new build-dir layout `build/` artifacts must never be touched"
    );
    assert!(
        nl_inc_stale.exists(),
        "locked new-layout incremental must survive"
    );

    // Follow-up sweep reports `new_stale` as visible keep (none stale).
    let second = sweep(&default_cfg(&dev, &vt, false, now), &[]);
    assert!(
        second.items.iter().any(|i| {
            i.section == "target-gc"
                && i.action == "keep"
                && i.path == stale_target.to_str().unwrap()
                && i.reason == "new build-dir layout (incremental GC only, none stale)"
        }),
        "second pass on new-layout target should report visible keep: {:?}",
        second.items
    );
}

#[test]
fn symlink_traps_never_followed() {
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

    // (a) `<dev>/symt/target` symlinked to external Cargo target -> skipped.
    let ext_target = external.join("real-target");
    let ext_dbg = ext_target.join("debug");
    init_classic_profile(&ext_dbg, true);
    let ext_stale = ext_dbg.join("deps/libext-cccc111122223333.rlib");
    fs::write(&ext_stale, vec![1u8; 4096]).unwrap();
    set_mtime_recursive(&ext_target, d10);
    fs::create_dir_all(dev.join("symt")).unwrap();
    symlink(&ext_target, dev.join("symt").join("target")).unwrap();

    // (b) Symlinks inside `deps/`, `build/`, `incremental/` pointing to external victim.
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
    init_classic_profile(&se_dbg, true);
    init_classic_profile(&se_rel, false);
    symlink(&victim_file, se_dbg.join("deps/libv-dddd111122223333.rlib")).unwrap();
    symlink(&victim_dir, se_dbg.join("build/vpkg-dddd111122223333")).unwrap();
    symlink(&victim_dir, se_dbg.join("incremental/vcrate-12345")).unwrap();

    // (c) Symlinked `.cargo-lock` in `release` -> fail-closed skip.
    symlink(&victim_file, se_rel.join(".cargo-lock")).unwrap();
    let se_rel_stale = se_rel.join("deps/librel-eeee111122223333.rlib");
    fs::write(&se_rel_stale, vec![2u8; 4096]).unwrap();
    set_mtime_recursive(&se_rel_stale, d10);

    // (d) Symlinked `.fingerprint` alongside `build/` + `.cargo-lock` + stale `incremental/`
    //     MUST NOT be misclassified as a new build-dir layout profile.
    let sym_fp_target = dev.join("sym_fp").join("target");
    let sf_dbg = sym_fp_target.join("debug");
    fs::create_dir_all(sf_dbg.join("build")).unwrap();
    fs::create_dir_all(sf_dbg.join("incremental")).unwrap();
    fs::write(sf_dbg.join(".cargo-lock"), "").unwrap();
    symlink(&victim_dir, sf_dbg.join(".fingerprint")).unwrap();
    let sf_stale_inc = write_inc(&sf_dbg, "trap-12345", 4096, d10);

    let applied = sweep(&default_cfg(&dev, &vt, true, now), &[]);
    assert!(applied.items.iter().all(|i| i.action != "error"));
    assert!(
        applied.items.iter().any(|i| {
            i.section == "target-gc"
                && i.action == "keep"
                && i.path == sym_entries_target.to_str().unwrap()
                && i.reason == "cargo build active"
        }),
        "symlinked .cargo-lock must fail closed: {:?}",
        applied.items
    );

    assert!(
        ext_stale.exists(),
        "symlinked target dir must stay untouched"
    );
    assert!(
        se_rel_stale.exists(),
        "symlinked lock profile must stay untouched"
    );
    assert!(
        sf_stale_inc.exists(),
        "symlinked .fingerprint must fail closed"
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
}

#[test]
fn sweep_no_gc_and_sweep_keep_markers() {
    let (_tmp, root) = scratch();
    let dev = root.join("dev");
    let vt = root.join("vt");
    fs::create_dir_all(&dev).unwrap();
    fs::create_dir_all(&vt).unwrap();

    let now = SystemTime::now();
    let d10 = now - Duration::from_secs(10 * 86_400);

    // 1. `.sweep-no-gc` opts out of Phase 4 completely.
    let no_gc_target = dev.join("opted_out").join("target");
    let ng_dbg = no_gc_target.join("debug");
    init_classic_profile(&ng_dbg, true);
    fs::write(no_gc_target.join(".sweep-no-gc"), "").unwrap();
    let ng_stale = ng_dbg.join("deps/libnogc-bbbb111122223333.rlib");
    fs::write(&ng_stale, vec![1u8; 4096]).unwrap();
    set_mtime_recursive(&no_gc_target, d10);

    // 2. `.sweep-keep` protects `<vt>/pinned-target` from Phase 2 whole-dir removal,
    //    while Phase 4 still prunes stale incremental inside it.
    let pinned_vt = vt.join("pinned-target");
    let pinned_dbg = pinned_vt.join("debug");
    init_classic_profile(&pinned_dbg, true);
    fs::write(pinned_vt.join(".sweep-keep"), "standing\n").unwrap();
    let pinned_stale_inc = write_inc(&pinned_dbg, "pinned-old999", 8192, d10);
    set_mtime_recursive(&pinned_vt, d10);

    let dry = sweep(&default_cfg(&dev, &vt, false, now), &[]);
    assert!(dry.items.iter().any(|i| {
        i.section == "target-gc"
            && i.action == "keep"
            && i.path == no_gc_target.to_str().unwrap()
            && i.reason == ".sweep-no-gc"
    }));
    assert!(dry.items.iter().any(|i| {
        i.section == "build-dirs"
            && i.action == "keep"
            && i.path == pinned_vt.to_str().unwrap()
            && i.reason == ".sweep-keep"
    }));
    let pinned_dry = dry
        .items
        .iter()
        .find(|i| i.section == "target-gc" && i.path == pinned_vt.to_str().unwrap())
        .expect("pinned target-gc item");
    assert_eq!(pinned_dry.action, "would-gc");
    assert_eq!(pinned_dry.reason, "1 stale incremental");

    let applied = sweep(&default_cfg(&dev, &vt, true, now), &[]);
    assert!(applied.items.iter().all(|i| i.action != "error"));
    assert!(ng_stale.exists(), ".sweep-no-gc target must stay untouched");
    assert!(
        pinned_vt.exists(),
        ".sweep-keep target dir itself must stay"
    );
    assert!(
        !pinned_stale_inc.exists(),
        "stale incremental inside .sweep-keep target should be pruned"
    );
}

#[test]
fn dedup_and_phase_interaction_skip_removed_targets() {
    use std::os::unix::fs::symlink;

    let (_tmp, root) = scratch();
    let dev = root.join("dev");
    let vt = root.join("vt");
    let external = root.join("external");
    let origin = root.join("origin.git");
    let repo = dev.join("wtgc");
    fs::create_dir_all(&dev).unwrap();
    fs::create_dir_all(&vt).unwrap();
    fs::create_dir_all(&external).unwrap();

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

    // 1. Canonical dedup: two symlinks under `<dev>` pointing to one real repo -> scanned ONCE.
    let real_shared = external.join("shared-repo");
    let shared_target = real_shared.join("target");
    let shared_dbg = shared_target.join("debug");
    init_classic_profile(&shared_dbg, true);
    let shared_stale = shared_dbg.join("deps/libshared-ffff111122223333.rlib");
    fs::write(&shared_stale, vec![1u8; 4096]).unwrap();
    set_mtime_recursive(&shared_target, d10);
    symlink(&real_shared, dev.join("alias_a")).unwrap();
    symlink(&real_shared, dev.join("alias_b")).unwrap();

    // 2. Phase 1 merged worktree with a Cargo target -> NOT double-counted in Phase 4.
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
    init_classic_profile(&wt_dbg, true);
    fs::write(
        wt_dbg.join("deps/libwt-1111222233334444.rlib"),
        vec![2u8; 8192],
    )
    .unwrap();
    set_mtime_recursive(&wt, d10);

    // 3. Phase 2 orphan target in `<vt>/ghost-target` -> NOT double-counted in Phase 4.
    let ghost_vt = vt.join("ghost-target");
    let ghost_dbg = ghost_vt.join("debug");
    init_classic_profile(&ghost_dbg, true);
    fs::write(
        ghost_vt.join("CACHEDIR.TAG"),
        "Signature: 8a477f597d28d172789f06886806bc55\n",
    )
    .unwrap();
    fs::write(
        ghost_dbg.join("deps/libghost-1234123412341234.rlib"),
        vec![3u8; 4096],
    )
    .unwrap();
    set_mtime_recursive(&ghost_vt, d10);

    let dry = sweep(&default_cfg(&dev, &vt, false, now), &[]);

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
        "shared target must scan once: {shared_items:?}"
    );

    assert!(dry.items.iter().any(|i| {
        i.section == "worktrees" && i.action == "would-rm" && i.path == wt.to_str().unwrap()
    }));
    assert!(
        !dry.items
            .iter()
            .any(|i| i.section == "target-gc" && i.path.starts_with(wt.to_str().unwrap())),
        "phase-1 worktree target must not be double-counted"
    );

    assert!(dry.items.iter().any(|i| {
        i.section == "build-dirs" && i.action == "would-rm" && i.path == ghost_vt.to_str().unwrap()
    }));
    assert!(
        !dry.items
            .iter()
            .any(|i| i.section == "target-gc" && i.path == ghost_vt.to_str().unwrap()),
        "phase-2 orphan target must not be double-counted"
    );

    // `target_gc: false` skips Phase 4 completely.
    let mut disabled_cfg = default_cfg(&dev, &vt, false, now);
    disabled_cfg.target_gc = false;
    let disabled = sweep(&disabled_cfg, &[]);
    assert!(disabled.items.iter().all(|i| i.section != "target-gc"));
    assert!(format_report(&disabled).contains("== cargo target gc (disabled)"));
}

#[test]
fn active_cwd_blocks_target_not_parent_repo() {
    let (_tmp, root) = scratch();
    let dev = root.join("dev");
    let vt = root.join("vt");
    fs::create_dir_all(&dev).unwrap();
    fs::create_dir_all(&vt).unwrap();

    let now = SystemTime::now();
    let d10 = now - Duration::from_secs(10 * 86_400);

    let ok_repo = dev.join("app");
    let ok_target = ok_repo.join("target");
    let ok_dbg = ok_target.join("debug");
    init_classic_profile(&ok_dbg, true);
    let ok_stale = ok_dbg.join("deps/libok-1111222233334444.rlib");
    fs::write(&ok_stale, vec![1u8; 4096]).unwrap();
    set_mtime_recursive(&ok_target, d10);

    let busy_target = dev.join("busy").join("target");
    let busy_dbg = busy_target.join("debug");
    init_classic_profile(&busy_dbg, true);
    let busy_stale = busy_dbg.join("deps/libbusy-5678567856785678.rlib");
    fs::write(&busy_stale, vec![2u8; 4096]).unwrap();
    set_mtime_recursive(&busy_target, d10);

    let active_cwds = vec![ok_repo.clone(), busy_target.clone()];

    let applied = sweep(&default_cfg(&dev, &vt, true, now), &active_cwds);
    assert!(applied.items.iter().all(|i| i.action != "error"));
    assert!(
        !ok_stale.exists(),
        "cwd in parent repo must not block target-gc"
    );
    assert!(
        busy_stale.exists(),
        "cwd inside target must block target-gc"
    );
    assert!(applied.items.iter().any(|i| {
        i.section == "target-gc"
            && i.action == "keep"
            && i.path == busy_target.to_str().unwrap()
            && i.reason == "process inside"
    }));
}

#[test]
fn failed_target_gc_delete_reports_error_and_zero_freed_kb() {
    use std::os::unix::fs::PermissionsExt;

    let (_tmp, root) = scratch();
    let dev = root.join("dev");
    let vt = root.join("vt");
    fs::create_dir_all(&dev).unwrap();
    fs::create_dir_all(&vt).unwrap();

    let now = SystemTime::now();
    let d10 = now - Duration::from_secs(10 * 86_400);

    let target = dev.join("ro_app").join("target");
    let dbg = target.join("debug");
    let deps = dbg.join("deps");
    init_classic_profile(&dbg, true);
    fs::write(
        deps.join("libstuck-deadbeefcafebabe.rlib"),
        vec![9u8; 65_536],
    )
    .unwrap();
    set_mtime_recursive(&target, d10);

    // SAFETY: `geteuid` has no preconditions.
    let is_root = unsafe { libc::geteuid() } == 0;
    if !is_root {
        fs::set_permissions(&deps, fs::Permissions::from_mode(0o555)).unwrap();
        let rep = sweep(&default_cfg(&dev, &vt, true, now), &[]);
        fs::set_permissions(&deps, fs::Permissions::from_mode(0o755)).unwrap();
        assert!(
            rep.items.iter().any(|i| {
                i.section == "target-gc"
                    && i.action == "error"
                    && i.path == target.to_str().unwrap()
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

fn run_cargo_offline(ws_dir: &Path, args: &[&str]) -> String {
    let cargo = std::env::var_os("CARGO").unwrap_or_else(|| "cargo".into());
    let out = Command::new(cargo)
        .current_dir(ws_dir)
        .args(args)
        .env_remove("CARGO_TARGET_DIR")
        .env_remove("RUSTFLAGS")
        .env_remove("CARGO_ENCODED_RUSTFLAGS")
        .env("CARGO_INCREMENTAL", "1")
        .output()
        .expect("spawn cargo");
    assert!(
        out.status.success(),
        "cargo {args:?} failed:\nstdout:\n{}\nstderr:\n{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8(out.stdout).expect("cargo stdout utf-8")
}

fn assert_all_artifacts_fresh(cmd_label: &str, json_stdout: &str) {
    let mut artifact_count = 0usize;
    let mut recompiled: Vec<String> = Vec::new();
    for line in json_stdout.lines() {
        let Ok(v) = serde_json::from_str::<serde_json::Value>(line) else {
            continue;
        };
        if v["reason"] == "compiler-artifact" {
            artifact_count += 1;
            if v["fresh"] != serde_json::Value::Bool(true) {
                let pkg = v["package_id"].as_str().unwrap_or("?");
                let target = v["target"]["name"].as_str().unwrap_or("?");
                recompiled.push(format!("{pkg} ({target})"));
            }
        }
    }
    assert!(
        artifact_count > 0,
        "{cmd_label}: expected at least one compiler-artifact message"
    );
    assert!(
        recompiled.is_empty(),
        "{cmd_label}: expected 0 crates recompiled, but recompiled: {recompiled:?}"
    );
}

#[test]
fn real_cargo_multi_crate_sweep_converges_with_zero_rebuilds() {
    let (_tmp, root) = scratch();
    let dev = root.join("dev");
    let vt = root.join("vt");
    let ws = dev.join("ws");
    fs::create_dir_all(&vt).unwrap();

    // Offline path-only multi-crate Cargo workspace exercising feature unification
    // (`common` with and without `extra`), a build script (`mid/build.rs`), lib + bin + test + check.
    for dir in [
        ws.join("common/src"),
        ws.join("mid/src"),
        ws.join("app_a/src"),
        ws.join("app_b/src"),
    ] {
        fs::create_dir_all(dir).unwrap();
    }

    fs::write(
        ws.join("Cargo.toml"),
        "[workspace]\nmembers = [\"common\", \"mid\", \"app_a\", \"app_b\"]\nresolver = \"2\"\n",
    )
    .unwrap();

    fs::write(
        ws.join("common/Cargo.toml"),
        "[package]\nname = \"common\"\nversion = \"0.1.0\"\nedition = \"2021\"\n\n[features]\nextra = []\n",
    )
    .unwrap();
    fs::write(
        ws.join("common/src/lib.rs"),
        "pub fn base() -> usize { 1 }\n#[cfg(feature = \"extra\")]\npub fn extra_val() -> usize { 42 }\n",
    )
    .unwrap();

    fs::write(
        ws.join("mid/Cargo.toml"),
        "[package]\nname = \"mid\"\nversion = \"0.1.0\"\nedition = \"2021\"\n\n[dependencies]\ncommon = { path = \"../common\" }\n",
    )
    .unwrap();
    fs::write(
        ws.join("mid/build.rs"),
        "fn main() { println!(\"cargo:rerun-if-changed=build.rs\"); }\n",
    )
    .unwrap();
    fs::write(
        ws.join("mid/src/lib.rs"),
        "pub fn combined() -> usize { common::base() + 10 }\n",
    )
    .unwrap();

    fs::write(
        ws.join("app_a/Cargo.toml"),
        "[package]\nname = \"app_a\"\nversion = \"0.1.0\"\nedition = \"2021\"\n\n[dependencies]\ncommon = { path = \"../common\" }\nmid = { path = \"../mid\" }\n",
    )
    .unwrap();
    fs::write(
        ws.join("app_a/src/lib.rs"),
        "pub fn compute() -> usize { mid::combined() + common::base() }\n\n#[cfg(test)]\nmod tests {\n    #[test]\n    fn works() { assert_eq!(super::compute(), 12); }\n}\n",
    )
    .unwrap();
    fs::write(
        ws.join("app_a/src/main.rs"),
        "fn main() { println!(\"{}\", app_a::compute()); }\n",
    )
    .unwrap();

    fs::write(
        ws.join("app_b/Cargo.toml"),
        "[package]\nname = \"app_b\"\nversion = \"0.1.0\"\nedition = \"2021\"\n\n[dependencies]\ncommon = { path = \"../common\", features = [\"extra\"] }\nmid = { path = \"../mid\" }\n",
    )
    .unwrap();
    fs::write(
        ws.join("app_b/src/main.rs"),
        "fn main() { println!(\"{}\", mid::combined() + common::extra_val()); }\n",
    )
    .unwrap();

    // Build in both single-crate (without `extra`) and full-workspace (unified `extra`) modes,
    // plus test harness and check, populating multiple live hashes for `mid` and `app_a`.
    run_cargo_offline(&ws, &["build", "--offline", "-p", "app_a"]);
    run_cargo_offline(&ws, &["build", "--offline", "--workspace"]);
    run_cargo_offline(&ws, &["test", "--offline", "--no-run", "--workspace"]);
    run_cargo_offline(&ws, &["check", "--offline", "--workspace"]);

    let target = ws.join("target");
    let debug = target.join("debug");
    let is_classic = debug.join(".fingerprint").is_dir();

    let fp_before = list_sorted_entries(&debug.join(".fingerprint"));
    let deps_before = list_sorted_entries(&debug.join("deps"));
    let build_before = list_sorted_entries(&debug.join("build"));
    let inc_before = list_sorted_entries(&debug.join("incremental"));
    assert!(
        !inc_before.is_empty(),
        "expected real Cargo build to populate incremental/ caches"
    );

    let sweep_now = SystemTime::now() + Duration::from_secs(10);
    let zero_age_cfg = SweepConfig {
        dev_dir: dev.clone(),
        vt_dir: vt.clone(),
        idle_days: 0,
        target_gc: true,
        target_age_days: 0,
        apply: true,
        now: sweep_now,
    };

    // Pass 1: prunes ONLY `incremental/` dirs; 0 units pruned from `.fingerprint/`/`deps/`/`build/`.
    let pass1 = sweep(&zero_age_cfg, &[]);
    assert!(
        pass1.items.iter().all(|i| i.action != "error"),
        "pass 1 errors: {:?}",
        pass1.items
    );
    let p1_gc = pass1
        .items
        .iter()
        .find(|i| i.section == "target-gc" && i.path == target.to_str().unwrap())
        .expect("pass 1 target-gc item");
    assert_eq!(p1_gc.action, "gc");
    assert!(
        p1_gc.reason.contains("stale incremental"),
        "expected stale incremental pruned: {}",
        p1_gc.reason
    );
    assert!(
        !p1_gc.reason.contains("old-rustc") && !p1_gc.reason.contains("orphan"),
        "must prune 0 units/orphans on live workspace: {}",
        p1_gc.reason
    );
    assert!(
        list_sorted_entries(&debug.join("incremental")).is_empty(),
        "all incremental dirs should be pruned at target_age_days=0"
    );
    assert_eq!(
        list_sorted_entries(&debug.join(".fingerprint")),
        fp_before,
        ".fingerprint/ must be completely untouched"
    );
    assert_eq!(
        list_sorted_entries(&debug.join("deps")),
        deps_before,
        "deps/ must be completely untouched"
    );
    assert_eq!(
        list_sorted_entries(&debug.join("build")),
        build_before,
        "build/ must be completely untouched"
    );

    // Pass 2: converges with 0 items pruned!
    let pass2 = sweep(&zero_age_cfg, &[]);
    assert!(
        pass2
            .items
            .iter()
            .all(|i| !matches!(i.action, "gc" | "would-gc" | "rm" | "would-rm" | "error")),
        "pass 2 must prune 0 items: {:?}",
        pass2.items
    );
    if is_classic {
        assert!(
            pass2.items.iter().all(|i| i.section != "target-gc"),
            "classic layout pass 2 must emit zero target-gc items: {:?}",
            pass2.items
        );
    }

    // Re-running build, test --no-run, and check reports fresh == true for EVERY artifact!
    let build_a_json = run_cargo_offline(
        &ws,
        &["build", "--offline", "-p", "app_a", "--message-format=json"],
    );
    assert_all_artifacts_fresh("cargo build -p app_a", &build_a_json);

    let build_ws_json = run_cargo_offline(
        &ws,
        &["build", "--offline", "--workspace", "--message-format=json"],
    );
    assert_all_artifacts_fresh("cargo build --workspace", &build_ws_json);

    let test_ws_json = run_cargo_offline(
        &ws,
        &[
            "test",
            "--offline",
            "--no-run",
            "--workspace",
            "--message-format=json",
        ],
    );
    assert_all_artifacts_fresh("cargo test --no-run --workspace", &test_ws_json);

    let check_ws_json = run_cargo_offline(
        &ws,
        &["check", "--offline", "--workspace", "--message-format=json"],
    );
    assert_all_artifacts_fresh("cargo check --workspace", &check_ws_json);
}
