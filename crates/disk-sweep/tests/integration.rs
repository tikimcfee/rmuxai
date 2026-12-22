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
        .output()
        .expect("spawn disk-sweep");
    assert_eq!(out.status.code(), Some(0));
    let v: serde_json::Value = serde_json::from_slice(&out.stdout).expect("valid json");
    assert_eq!(v["apply"], false);
    assert_eq!(v["idle_days"], 2);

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

    // Non-UTF-8 IDLE_DAYS fails with exit 2 instead of silently falling back to 2.
    #[cfg(unix)]
    {
        use std::ffi::OsStr;
        let bad_utf8 = OsStr::from_bytes(b"\xff\xfe");
        let res = Command::new(env!("CARGO_BIN_EXE_disk-sweep"))
            .args(["--dev", dev.to_str().unwrap(), "--vt", vt.to_str().unwrap()])
            .env("IDLE_DAYS", bad_utf8)
            .output()
            .expect("spawn disk-sweep");
        assert_eq!(
            res.status.code(),
            Some(2),
            "non-UTF-8 IDLE_DAYS must exit 2; stderr={}",
            String::from_utf8_lossy(&res.stderr)
        );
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
