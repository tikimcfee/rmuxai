//! Standalone zero-DB cross-platform sweeper for merged linked git worktrees,
//! orphan Rust build directories (`*-target`, `*-target-*`), stale Cargo target
//! artifacts, and stale test scratch.
//!
//! Dry-run by default (`apply: false`); pass `--apply` to actually delete.
//!
//! Safety invariants (fail-closed):
//! - Never removes a main checkout, a locked/dirty/unmerged worktree, or a worktree
//!   without a resolvable origin default branch.
//! - Never removes anything marked `.sweep-keep` (target-GC honors `.sweep-no-gc`).
//! - Never removes anything with an active process cwd inside it (Linux `/proc/<pid>/cwd`,
//!   macOS `proc_listallpids` + `proc_pidinfo(PROC_PIDVNODEPATHINFO)`).
//! - Never removes anything containing a file modified within `idle_days` (or
//!   `target_age_days` for Cargo target-GC), or if walking the tree hits an I/O error.
//! - Guards against cross-repo checkout basename collisions (`kept_wt_names`, `kept_wt_paths`,
//!   live `dev/<name>` or `vt/<name>`).
//! - Cargo target-GC probes exclusive `flock(LOCK_EX | LOCK_NB)` on existing Cargo
//!   lock files without creating them (failing closed when none exist, dropping
//!   probes immediately on dry-run, and holding locks across the `--apply` unlink pass).

mod target_gc;

use std::collections::{BTreeSet, HashSet};
use std::ffi::CString;
use std::fs;
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::{Duration, SystemTime};

use serde::Serialize;

pub use target_gc::extract_unit_hash;

/// Default minimum idle age in days for worktrees, orphan build dirs, and scratch.
pub const DEFAULT_IDLE_DAYS: u64 = 2;

/// Default minimum stale artifact age in days for Cargo target-GC.
pub const DEFAULT_TARGET_AGE_DAYS: u64 = 7;

/// Sweep parameters.
#[derive(Clone, Debug)]
pub struct SweepConfig {
    pub dev_dir: PathBuf,
    pub vt_dir: PathBuf,
    pub idle_days: u64,
    pub target_gc: bool,
    pub target_age_days: u64,
    pub apply: bool,
    pub now: SystemTime,
}

/// One action recorded during a sweep.
#[derive(Clone, Debug, Serialize, PartialEq, Eq)]
pub struct SweepItem {
    pub section: &'static str,
    pub action: &'static str,
    pub path: String,
    pub reason: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub size_kb: Option<u64>,
}

/// Structured summary of a sweep run.
#[derive(Clone, Debug, Serialize)]
pub struct SweepReport {
    pub apply: bool,
    pub dev_dir: String,
    pub vt_dir: String,
    pub idle_days: u64,
    pub target_gc: bool,
    pub target_age_days: u64,
    pub freed_kb: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub disk_before: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub disk_after: Option<String>,
    pub items: Vec<SweepItem>,
}

/// Collects current working directories of all inspectable live processes on this host.
pub fn collect_active_cwds() -> Vec<PathBuf> {
    #[cfg(target_os = "linux")]
    {
        collect_active_cwds_linux()
    }
    #[cfg(target_os = "macos")]
    {
        collect_active_cwds_macos()
    }
    #[cfg(not(any(target_os = "linux", target_os = "macos")))]
    {
        Vec::new()
    }
}

#[cfg(target_os = "linux")]
fn collect_active_cwds_linux() -> Vec<PathBuf> {
    let mut seen = BTreeSet::new();
    let Ok(entries) = fs::read_dir("/proc") else {
        return Vec::new();
    };
    for entry in entries.flatten() {
        let name = entry.file_name();
        let bytes = name.as_bytes();
        if bytes.is_empty() || !bytes.iter().all(|b| b.is_ascii_digit()) {
            continue;
        }
        let cwd_link = entry.path().join("cwd");
        if let Ok(target) = fs::read_link(&cwd_link) {
            seen.insert(normalize_path_for_prefix(&target));
        }
    }
    seen.into_iter().collect()
}

#[cfg(target_os = "macos")]
fn collect_active_cwds_macos() -> Vec<PathBuf> {
    let mut seen = BTreeSet::new();
    // SAFETY: `proc_listallpids(NULL, 0)` queries the current count of PIDs without writing.
    let count = unsafe { libc::proc_listallpids(std::ptr::null_mut(), 0) };
    if count <= 0 {
        return Vec::new();
    }
    let mut pids: Vec<libc::pid_t> = vec![0; (count as usize).saturating_add(64)];
    let byte_len = pids
        .len()
        .saturating_mul(std::mem::size_of::<libc::pid_t>())
        .min(libc::c_int::MAX as usize) as libc::c_int;
    // SAFETY: `pids` is a valid writable buffer of `byte_len` bytes.
    let got = unsafe { libc::proc_listallpids(pids.as_mut_ptr().cast(), byte_len) };
    if got <= 0 {
        return Vec::new();
    }
    let n = (got as usize).min(pids.len());
    for &pid in &pids[..n] {
        if pid <= 0 {
            continue;
        }
        if let Some(cwd) = proc_cwd_macos(pid) {
            seen.insert(normalize_path_for_prefix(&cwd));
        }
    }
    seen.into_iter().collect()
}

#[cfg(target_os = "macos")]
fn proc_cwd_macos(pid: libc::pid_t) -> Option<PathBuf> {
    // SAFETY: `proc_vnodepathinfo` is a plain C struct; zero-initialization is valid.
    let mut vpi: libc::proc_vnodepathinfo = unsafe { std::mem::zeroed() };
    let size = std::mem::size_of::<libc::proc_vnodepathinfo>() as libc::c_int;
    // SAFETY: `proc_pidinfo` writes at most `size` bytes into `vpi`.
    let n = unsafe {
        libc::proc_pidinfo(
            pid,
            libc::PROC_PIDVNODEPATHINFO,
            0,
            (&raw mut vpi).cast(),
            size,
        )
    };
    if n != size {
        return None;
    }
    let flat = vpi.pvi_cdir.vip_path.as_flattened();
    let nul = flat.iter().position(|&c| c == 0).unwrap_or(flat.len());
    if nul == 0 {
        return None;
    }
    let bytes: Vec<u8> = flat[..nul].iter().map(|&c| c as u8).collect();
    Some(PathBuf::from(std::ffi::OsStr::from_bytes(&bytes)))
}

pub(crate) fn normalize_path_for_prefix(path: &Path) -> PathBuf {
    let s = path.as_os_str().as_bytes();
    let mut end = s.len();
    while end > 1 && s[end - 1] == b'/' {
        end -= 1;
    }
    PathBuf::from(std::ffi::OsStr::from_bytes(&s[..end]))
}

/// Returns true if any active process cwd is equal to or nested inside `target`
/// (comparing both raw and canonicalized forms).
pub fn path_in_use(target: &Path, active_cwds: &[PathBuf]) -> bool {
    let raw = normalize_path_for_prefix(target);
    if raw.as_os_str().is_empty() {
        return true;
    }
    let resolved = fs::canonicalize(&raw)
        .map(|p| normalize_path_for_prefix(&p))
        .unwrap_or_else(|_| raw.clone());
    for cwd in active_cwds {
        let norm_cwd = normalize_path_for_prefix(cwd);
        if norm_cwd == raw
            || norm_cwd.starts_with(&raw)
            || norm_cwd == resolved
            || norm_cwd.starts_with(&resolved)
        {
            return true;
        }
    }
    false
}

/// Returns true if any entry inside `root` (on the same filesystem/device) was modified
/// strictly after `cutoff`. Fail-closed: returns `true` on any metadata/readdir error.
pub fn is_recently_modified(root: &Path, cutoff: SystemTime) -> bool {
    let Ok(root_meta) = fs::symlink_metadata(root) else {
        return true;
    };
    let root_dev = root_meta.dev();
    if root_meta.modified().map_or(true, |m| m > cutoff) {
        return true;
    }
    if !root_meta.is_dir() {
        return false;
    }
    let mut stack = vec![root.to_path_buf()];
    while let Some(dir) = stack.pop() {
        let Ok(entries) = fs::read_dir(&dir) else {
            return true;
        };
        for entry in entries {
            let Ok(entry) = entry else {
                return true;
            };
            let path = entry.path();
            let Ok(meta) = fs::symlink_metadata(&path) else {
                return true;
            };
            if meta.dev() != root_dev {
                continue;
            }
            if meta.modified().map_or(true, |m| m > cutoff) {
                return true;
            }
            if meta.is_dir() {
                stack.push(path);
            }
        }
    }
    false
}

/// Computes single-filesystem disk usage in KiB (matching `du -xs`, counting each
/// `(dev, ino)` once to handle hardlinks/reflinks cleanly).
pub fn dir_size_kb(root: &Path) -> u64 {
    let Ok(root_meta) = fs::symlink_metadata(root) else {
        return 0;
    };
    let root_dev = root_meta.dev();
    let mut seen_inodes: HashSet<(u64, u64)> = HashSet::new();
    let mut total_blocks_512: u64 = 0;

    let mut add_meta = |meta: &fs::Metadata| {
        if meta.nlink() > 1 && !seen_inodes.insert((meta.dev(), meta.ino())) {
            return;
        }
        total_blocks_512 = total_blocks_512.saturating_add(meta.blocks());
    };
    add_meta(&root_meta);

    if root_meta.is_dir() {
        let mut stack = vec![root.to_path_buf()];
        while let Some(dir) = stack.pop() {
            let Ok(entries) = fs::read_dir(&dir) else {
                continue;
            };
            for entry in entries.flatten() {
                let path = entry.path();
                let Ok(meta) = fs::symlink_metadata(&path) else {
                    continue;
                };
                if meta.dev() != root_dev {
                    continue;
                }
                add_meta(&meta);
                if meta.is_dir() {
                    stack.push(path);
                }
            }
        }
    }
    total_blocks_512 / 2
}

/// Formats root filesystem free space (`<free>G free (<pct>% used)`) via `statvfs`.
pub fn format_disk_usage(path: &Path) -> Option<String> {
    let cpath = CString::new(path.as_os_str().as_bytes()).ok()?;
    // SAFETY: `statvfs` struct is plain C data; zero-initialization is valid.
    let mut st: libc::statvfs = unsafe { std::mem::zeroed() };
    // SAFETY: `cpath` is NUL-terminated and `st` is writable.
    let rc = unsafe { libc::statvfs(cpath.as_ptr(), &raw mut st) };
    if rc != 0 {
        return None;
    }
    let frsize = if st.f_frsize > 0 {
        st.f_frsize as u128
    } else {
        st.f_bsize as u128
    };
    let total = (st.f_blocks as u128).saturating_mul(frsize);
    let avail = (st.f_bavail as u128).saturating_mul(frsize);
    let free_root = (st.f_bfree as u128).saturating_mul(frsize);
    let used = total.saturating_sub(free_root);
    let denom = used.saturating_add(avail);
    let pct = if denom > 0 {
        (used * 100).div_ceil(denom)
    } else {
        0
    };
    let avail_gib = (avail as f64) / (1024.0 * 1024.0 * 1024.0);
    Some(format!("{avail_gib:.1}G free ({pct}% used)"))
}

#[derive(Clone, Debug)]
struct WorktreeEntry {
    path: PathBuf,
    locked: bool,
}

fn parse_worktree_porcelain(text: &str) -> Vec<WorktreeEntry> {
    let mut out = Vec::new();
    let mut cur_path: Option<PathBuf> = None;
    let mut cur_locked = false;

    for line in text.lines() {
        if let Some(rest) = line.strip_prefix("worktree ") {
            if let Some(p) = cur_path.take() {
                out.push(WorktreeEntry {
                    path: p,
                    locked: cur_locked,
                });
            }
            cur_path = Some(normalize_path_for_prefix(Path::new(rest)));
            cur_locked = false;
        } else if line == "locked" || line.starts_with("locked ") {
            cur_locked = true;
        }
    }
    if let Some(p) = cur_path {
        out.push(WorktreeEntry {
            path: p,
            locked: cur_locked,
        });
    }
    out
}

fn git_stdout(dir: &Path, args: &[&str]) -> Option<String> {
    let out = Command::new("git")
        .arg("-C")
        .arg(dir)
        .args(args)
        .output()
        .ok()?;
    if !out.status.success() {
        return None;
    }
    Some(String::from_utf8_lossy(&out.stdout).into_owned())
}

fn git_ok(dir: &Path, args: &[&str]) -> bool {
    Command::new("git")
        .arg("-C")
        .arg(dir)
        .args(args)
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .status()
        .map(|s| s.success())
        .unwrap_or(false)
}

/// Extracts checkout basename `<name>` from `<name>-target` or `<name>-target-*`.
pub fn extract_target_owner_name(dir_name: &str) -> Option<&str> {
    if let Some(prefix) = dir_name.strip_suffix("-target") {
        return (!prefix.is_empty()).then_some(prefix);
    }
    // Match bash `${b%-target-*}` (strip shortest suffix `-target-*` from the right).
    if let Some(idx) = dir_name.rfind("-target-") {
        let prefix = &dir_name[..idx];
        return (!prefix.is_empty()).then_some(prefix);
    }
    None
}

pub(crate) fn sorted_child_dirs(dir: &Path, follow_symlinks: bool) -> Vec<PathBuf> {
    let Ok(entries) = fs::read_dir(dir) else {
        return Vec::new();
    };
    let mut out = Vec::new();
    for entry in entries.flatten() {
        let path = entry.path();
        let is_dir = if follow_symlinks {
            fs::metadata(&path).is_ok_and(|m| m.is_dir())
        } else {
            fs::symlink_metadata(&path).is_ok_and(|m| m.is_dir())
        };
        if is_dir {
            out.push(normalize_path_for_prefix(&path));
        }
    }
    out.sort();
    out
}

fn record_remove(
    items: &mut Vec<SweepItem>,
    freed_kb: &mut u64,
    apply: bool,
    section: &'static str,
    path: &Path,
    reason: String,
) -> bool {
    let kb = dir_size_kb(path);
    let ok = if apply {
        fs::remove_dir_all(path).is_ok()
    } else {
        true
    };
    if ok {
        *freed_kb = freed_kb.saturating_add(kb);
        items.push(SweepItem {
            section,
            action: if apply { "rm" } else { "would-rm" },
            path: path.display().to_string(),
            reason,
            size_kb: Some(kb),
        });
    } else {
        items.push(SweepItem {
            section,
            action: "error",
            path: path.display().to_string(),
            reason: format!("failed to remove ({reason})"),
            size_kb: None,
        });
    }
    ok
}

/// Runs the sweep over worktrees, orphan build directories, and test scratch.
pub fn sweep(cfg: &SweepConfig, active_cwds: &[PathBuf]) -> SweepReport {
    // Resolved, as git names worktrees: a build dir's owner is looked up among the paths git gave,
    // and a dry run through a link (macOS's /var is one) must list what `--apply` removes.
    let resolved =
        |dir: &Path| fs::canonicalize(dir).unwrap_or_else(|_| normalize_path_for_prefix(dir));
    let dev = resolved(&cfg.dev_dir);
    let vt = resolved(&cfg.vt_dir);
    let cutoff = cfg
        .now
        .checked_sub(Duration::from_secs(cfg.idle_days.saturating_mul(86_400)))
        .unwrap_or(SystemTime::UNIX_EPOCH);

    let disk_before = format_disk_usage(&vt).or_else(|| format_disk_usage(Path::new("/")));
    let mut items = Vec::new();
    let mut freed_kb: u64 = 0;

    let mut kept_wt_names: HashSet<String> = HashSet::new();
    let mut kept_wt_paths: HashSet<PathBuf> = HashSet::new();
    let mut removed_wt_names: HashSet<String> = HashSet::new();
    let mut removed_paths: HashSet<PathBuf> = HashSet::new();
    let mut removed_canon: HashSet<PathBuf> = HashSet::new();

    // 1. Linked git worktrees of repos under DEV (follows symlinked repo dirs under DEV,
    //    matching `disk-sweep.sh`, so linked worktrees of symlinked repos stay protected).
    for repo in sorted_child_dirs(&dev, true) {
        if !repo.join(".git").is_dir() {
            continue;
        }
        let repo_canon = fs::canonicalize(&repo).ok();
        if cfg.apply {
            let _ = git_ok(&repo, &["worktree", "prune"]);
        }
        let base = git_stdout(
            &repo,
            &["symbolic-ref", "-q", "--short", "refs/remotes/origin/HEAD"],
        )
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .or_else(|| {
            git_ok(&repo, &["rev-parse", "-q", "--verify", "origin/main"])
                .then(|| "origin/main".to_string())
        });

        let Some(porcelain) = git_stdout(&repo, &["worktree", "list", "--porcelain"]) else {
            items.push(SweepItem {
                section: "worktrees",
                action: "skip",
                path: repo.display().to_string(),
                reason: "git worktree list failed".to_string(),
                size_kb: None,
            });
            continue;
        };

        let entries = parse_worktree_porcelain(&porcelain);
        for (idx, wt) in entries.into_iter().enumerate() {
            // Index 0 is always the main worktree; also guard by path and canonical equality.
            if idx == 0
                || wt.path == repo
                || (repo_canon.is_some() && fs::canonicalize(&wt.path).ok() == repo_canon)
            {
                continue;
            }
            if !wt.path.is_dir() {
                continue;
            }
            let name = wt
                .path
                .file_name()
                .map(|s| s.to_string_lossy().into_owned())
                .unwrap_or_default();

            let mut keep = |reason: &str| {
                kept_wt_names.insert(name.clone());
                kept_wt_paths.insert(wt.path.clone());
                if !reason.is_empty() {
                    items.push(SweepItem {
                        section: "worktrees",
                        action: "keep",
                        path: wt.path.display().to_string(),
                        reason: reason.to_string(),
                        size_kb: None,
                    });
                }
            };

            if wt.locked {
                keep("locked");
                continue;
            }
            let Some(ref base_ref) = base else {
                keep("no origin default branch");
                continue;
            };
            let Some(head) = git_stdout(&wt.path, &["rev-parse", "-q", "HEAD"])
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty())
            else {
                keep("git rev-parse HEAD failed");
                continue;
            };
            if !git_ok(&repo, &["merge-base", "--is-ancestor", &head, base_ref]) {
                keep("unmerged");
                continue;
            }
            let Some(status_out) = git_stdout(&wt.path, &["status", "--porcelain"]) else {
                keep("git status failed");
                continue;
            };
            let dirty = status_out
                .lines()
                .filter(|l| !l.is_empty())
                .any(|l| l != "?? target/");
            if dirty {
                keep("changes");
                continue;
            }
            if path_in_use(&wt.path, active_cwds) {
                keep("process inside");
                continue;
            }
            if is_recently_modified(&wt.path, cutoff) {
                keep("written recently");
                continue;
            }

            let wt_canon = fs::canonicalize(&wt.path)
                .ok()
                .map(|p| normalize_path_for_prefix(&p));
            if record_remove(
                &mut items,
                &mut freed_kb,
                cfg.apply,
                "worktrees",
                &wt.path,
                format!("merged into {base_ref}, clean"),
            ) {
                removed_paths.insert(wt.path.clone());
                if let Some(c) = wt_canon {
                    removed_canon.insert(c);
                }
                removed_wt_names.insert(name);
                if cfg.apply {
                    let _ = git_ok(&repo, &["worktree", "prune"]);
                }
            } else {
                kept_wt_names.insert(name);
                kept_wt_paths.insert(wt.path);
            }
        }
    }

    // 2. Orphan build dirs in VT (`*-target`, `*-target-*`); never follow symlinks in VT.
    for target_dir in sorted_child_dirs(&vt, false) {
        let Some(base_name) = target_dir.file_name().and_then(|s| s.to_str()) else {
            continue;
        };
        let Some(owner_name) = extract_target_owner_name(base_name) else {
            continue;
        };
        // Never treat a git checkout/worktree itself as a build dir.
        if target_dir.join(".git").exists() || kept_wt_paths.contains(&target_dir) {
            continue;
        }
        let vt_owner = vt.join(owner_name);
        if vt_owner.exists() && !removed_paths.contains(&vt_owner) {
            continue;
        }
        let dev_owner = dev.join(owner_name);
        if dev_owner.exists() && !removed_paths.contains(&dev_owner) {
            continue;
        }
        if kept_wt_names.contains(owner_name) {
            continue;
        }
        if target_dir.join(".sweep-keep").exists() {
            items.push(SweepItem {
                section: "build-dirs",
                action: "keep",
                path: target_dir.display().to_string(),
                reason: ".sweep-keep".to_string(),
                size_kb: None,
            });
            continue;
        }
        if path_in_use(&target_dir, active_cwds) {
            items.push(SweepItem {
                section: "build-dirs",
                action: "keep",
                path: target_dir.display().to_string(),
                reason: "process inside".to_string(),
                size_kb: None,
            });
            continue;
        }
        if is_recently_modified(&target_dir, cutoff) {
            items.push(SweepItem {
                section: "build-dirs",
                action: "keep",
                path: target_dir.display().to_string(),
                reason: "written recently".to_string(),
                size_kb: None,
            });
            continue;
        }
        let reason = if removed_wt_names.contains(owner_name) {
            format!("build dir of removed worktree {owner_name}")
        } else {
            format!("no checkout named {owner_name}")
        };
        let target_canon = fs::canonicalize(&target_dir)
            .ok()
            .map(|p| normalize_path_for_prefix(&p));
        if record_remove(
            &mut items,
            &mut freed_kb,
            cfg.apply,
            "build-dirs",
            &target_dir,
            reason,
        ) {
            removed_paths.insert(target_dir.clone());
            if let Some(c) = target_canon {
                removed_canon.insert(c);
            }
        }
    }

    // 3. Test scratch in VT (`agent-cli-e2e-*`, `agent-service-test-*`); never follow symlinks.
    for scratch_dir in sorted_child_dirs(&vt, false) {
        let Some(base_name) = scratch_dir.file_name().and_then(|s| s.to_str()) else {
            continue;
        };
        if !base_name.starts_with("agent-cli-e2e-") && !base_name.starts_with("agent-service-test-")
        {
            continue;
        }
        if path_in_use(&scratch_dir, active_cwds) || is_recently_modified(&scratch_dir, cutoff) {
            continue;
        }
        let _ = record_remove(
            &mut items,
            &mut freed_kb,
            cfg.apply,
            "test-scratch",
            &scratch_dir,
            "test scratch".to_string(),
        );
    }

    // 4. Cargo target GC inside standing target dirs under DEV and VT.
    if cfg.target_gc {
        target_gc::run_target_gc(
            cfg,
            &dev,
            &vt,
            active_cwds,
            &kept_wt_paths,
            &removed_paths,
            &removed_canon,
            &mut items,
            &mut freed_kb,
        );
    }

    let disk_after = if cfg.apply {
        format_disk_usage(&vt).or_else(|| format_disk_usage(Path::new("/")))
    } else {
        None
    };

    SweepReport {
        apply: cfg.apply,
        dev_dir: dev.display().to_string(),
        vt_dir: vt.display().to_string(),
        idle_days: cfg.idle_days,
        target_gc: cfg.target_gc,
        target_age_days: cfg.target_age_days,
        freed_kb,
        disk_before,
        disk_after,
        items,
    }
}

/// Formats a [`SweepReport`] into human-readable output matching `disk-sweep.sh`.
pub fn format_report(report: &SweepReport) -> String {
    use std::fmt::Write as _;
    let mut out = String::new();
    if let Some(ref before) = report.disk_before {
        let _ = writeln!(out, "== disk before: {before}");
    }
    let target_gc_header = if report.target_gc {
        format!("== cargo target gc (age > {}d)", report.target_age_days)
    } else {
        "== cargo target gc (disabled)".to_string()
    };
    let sections = [
        ("worktrees", "== worktrees".to_string()),
        (
            "build-dirs",
            format!("== orphan build dirs in {}", report.vt_dir),
        ),
        (
            "test-scratch",
            format!("== test scratch in {}", report.vt_dir),
        ),
        ("target-gc", target_gc_header),
    ];
    for (sec_key, header) in sections {
        let _ = writeln!(out, "{header}");
        for item in report.items.iter().filter(|i| i.section == sec_key) {
            match item.size_kb {
                Some(kb) => {
                    let gib = (kb as f64) / 1_048_576.0;
                    let _ = writeln!(
                        out,
                        "  {} {:6.1}G {}  ({})",
                        item.action, gib, item.path, item.reason
                    );
                }
                None => {
                    let _ = writeln!(out, "  {:<5} {} ({})", item.action, item.path, item.reason);
                }
            }
        }
    }
    let freed_gib = (report.freed_kb as f64) / 1_048_576.0;
    let verb = if report.apply { "freed" } else { "would free" };
    let _ = writeln!(out, "== {verb} {freed_gib:.1}G");
    if let Some(ref after) = report.disk_after {
        let _ = writeln!(out, "== disk after: {after}");
    }
    if !report.apply {
        let _ = writeln!(out, "(dry run; --apply removes)");
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn extracts_target_owner_names() {
        assert_eq!(extract_target_owner_name("rmuxai-target"), Some("rmuxai"));
        assert_eq!(
            extract_target_owner_name("rmuxai-wt-feat-target"),
            Some("rmuxai-wt-feat")
        );
        assert_eq!(
            extract_target_owner_name("rmuxai-target-vendor"),
            Some("rmuxai")
        );
        assert_eq!(
            extract_target_owner_name("foo-target-a-target-b"),
            Some("foo-target-a")
        );
        assert_eq!(extract_target_owner_name("-target"), None);
        assert_eq!(extract_target_owner_name("-target-x"), None);
        assert_eq!(extract_target_owner_name("plain-dir"), None);
    }

    #[test]
    fn parses_worktree_porcelain() {
        let sample = "\
worktree /work/repo
HEAD 1111111
branch refs/heads/main

worktree /work/repo-wt-a
HEAD 2222222
branch refs/heads/a
locked standing: live wall

worktree /work/repo-wt-b
HEAD 3333333
detached
";
        let entries = parse_worktree_porcelain(sample);
        assert_eq!(entries.len(), 3);
        assert_eq!(entries[0].path, PathBuf::from("/work/repo"));
        assert!(!entries[0].locked);
        assert_eq!(entries[1].path, PathBuf::from("/work/repo-wt-a"));
        assert!(entries[1].locked);
        assert_eq!(entries[2].path, PathBuf::from("/work/repo-wt-b"));
        assert!(!entries[2].locked);
    }

    #[test]
    fn detects_active_process_cwds() {
        let cwds = vec![PathBuf::from("/tmp/work/sub/dir")];
        assert!(path_in_use(Path::new("/tmp/work"), &cwds));
        assert!(path_in_use(Path::new("/tmp/work/sub/dir"), &cwds));
        assert!(!path_in_use(Path::new("/tmp/work-other"), &cwds));
    }
}
