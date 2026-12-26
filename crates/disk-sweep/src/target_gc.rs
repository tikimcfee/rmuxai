//! Fail-closed, cross-platform (Linux + macOS) Cargo target-directory GC phase.
//!
//! Scans standing Cargo target directories discovered under `<dev>/<child>/target`
//! and `<vt>/<owner>-target*` (skipping anything already removed by phases 1-2 or
//! opted out via `.sweep-no-gc`) and reclaims:
//! - Rule A (classic + Cargo >= 1.99 new build-dir layouts): non-symlink
//!   `P/incremental/<dir>` session caches older than `target_age_days`
//! - Rule B1 (classic `.fingerprint/` layout only): old-`rustc`
//!   `P/.fingerprint/<pkg>-<hash16>` units strictly older than the profile's
//!   latest `rustc` hash and older than `target_age_days`, plus their correlated
//!   entries in `P/deps/`, `P/build/`, and `P/examples/`
//! - Rule C (classic `.fingerprint/` layout only): orphaned hashed entries in
//!   `P/deps/` (regular files) and `P/build/` (directories) whose `<hash16>` is
//!   absent from `kept_hashes` and older than `target_age_days`
//!
//! Safety invariants (fail-closed):
//! - Never follows or traverses symlinks; never removes symlinks.
//! - Never creates Cargo lock files; acquires non-blocking exclusive
//!   `flock(LOCK_EX | LOCK_NB)` on existing `T/.cargo-lock`, `P/.cargo-lock`,
//!   `P/.cargo-build-lock`, and `P/.cargo-artifact-lock` files, failing closed
//!   (`no cargo lock file`) when zero lock files exist for a profile.
//! - On dry-run (`apply == false`, including `agent ground`), lock handles are
//!   dropped immediately after probing so concurrent Cargo builds are not blocked
//!   across the directory walk; on `--apply`, all acquired lock descriptors stay
//!   held across the profile's entire planning and unlink pass.
//! - Skips profiles whose directory or target directory holds an active process cwd
//!   (without blocking on a shell sitting in the parent repo checkout).
//! - Never touches `deps/` or `build/` entries lacking a valid `-<16-lowercase-hex>`
//!   hash, and never silently ignores Cargo >= 1.99 new build-dir layouts.

use std::collections::HashSet;
use std::fs::{self, OpenOptions};
use std::io::{ErrorKind, Read};
use std::os::fd::AsRawFd;
use std::os::unix::fs::{MetadataExt, OpenOptionsExt};
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime};

use serde::Deserialize;

use crate::{
    SweepConfig, SweepItem, extract_target_owner_name, is_recently_modified,
    normalize_path_for_prefix, path_in_use, sorted_child_dirs,
};

/// Upper bound on a single Cargo `.fingerprint/*/*.json` file read (16 MiB).
const MAX_FINGERPRINT_JSON_BYTES: u64 = 16 * 1024 * 1024;

#[derive(Debug, Deserialize)]
struct FingerprintJson {
    #[serde(default)]
    rustc: Option<u64>,
}

struct ParsedFingerprint {
    path: PathBuf,
    hash: String,
    mtime: SystemTime,
    rustc: Option<u64>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ProfileLayout {
    Classic,
    NewBuildDir,
}

#[derive(Clone, Debug)]
struct DiscoveredProfile {
    path: PathBuf,
    layout: ProfileLayout,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum LockError {
    Busy,
    NoLockFile,
}

/// RAII guard for acquired Cargo `flock(LOCK_EX | LOCK_NB)` descriptors.
///
/// Explicitly issues `flock(LOCK_UN)` on every descriptor before closing so the
/// lock is released on the underlying open file description immediately — even
/// if another thread in the same process (such as `agent ground`'s concurrent
/// `git` spawns) forked a child that briefly inherited the `O_CLOEXEC` fd pre-`exec`.
struct CargoLockGuard {
    files: Vec<fs::File>,
}

impl Drop for CargoLockGuard {
    fn drop(&mut self) {
        for file in &self.files {
            loop {
                // SAFETY: `file.as_raw_fd()` is a live open descriptor owned by `file`.
                let rc = unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_UN) };
                if rc == 0 || std::io::Error::last_os_error().kind() != ErrorKind::Interrupted {
                    break;
                }
            }
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum DeleteKind {
    File,
    Dir,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum PruneRule {
    OldRustc,
    OrphanArtifact,
}

#[derive(Clone, Debug)]
struct PlannedDelete {
    path: PathBuf,
    kind: DeleteKind,
    rule: PruneRule,
    unit_hash: Option<String>,
}

struct ProfilePlan {
    incremental_dirs: Vec<PathBuf>,
    unit_deletes: Vec<PlannedDelete>,
}

fn is_real_dir(path: &Path) -> bool {
    fs::symlink_metadata(path).is_ok_and(|m| m.file_type().is_dir())
}

fn is_real_file(path: &Path) -> bool {
    fs::symlink_metadata(path).is_ok_and(|m| m.file_type().is_file())
}

fn is_hex16_lower(s: &str) -> bool {
    s.len() == 16 && s.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}

fn split_pkg_hash16(dir_name: &str) -> Option<(&str, &str)> {
    let (pkg, hash) = dir_name.rsplit_once('-')?;
    if pkg.is_empty() || !is_hex16_lower(hash) {
        return None;
    }
    Some((pkg, hash))
}

/// Extracts Cargo's 16-lowercase-hex unit hash from an artifact filename:
/// the last `-<16-lowercase-hex>` (preceded by a non-empty prefix) followed by
/// end-of-string or `.` (handling `.rlib`, `.rmeta`, `.d`, `.so`, `.dylib`,
/// `.rcgu.o`, `.dSYM`, and extensionless test binaries).
pub fn extract_unit_hash(file_name: &str) -> Option<&str> {
    let bytes = file_name.as_bytes();
    if bytes.len() < 18 {
        return None;
    }
    for dash in (1..=bytes.len() - 17).rev() {
        if bytes[dash] != b'-' {
            continue;
        }
        let start = dash + 1;
        let end = start + 16;
        if end < bytes.len() && bytes[end] != b'.' {
            continue;
        }
        if bytes[start..end]
            .iter()
            .all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
        {
            return Some(&file_name[start..end]);
        }
    }
    None
}

/// Computes single-filesystem 512-byte disk blocks for `root` without mutating
/// `seen_inodes`; returns `(blocks_512, newly_seen_inodes)` so failed removals
/// never contribute bytes or pollute `seen_inodes`.
fn measure_blocks_512(root: &Path, already_seen: &HashSet<(u64, u64)>) -> (u64, Vec<(u64, u64)>) {
    let Ok(root_meta) = fs::symlink_metadata(root) else {
        return (0, Vec::new());
    };
    let root_dev = root_meta.dev();
    let mut local_seen: HashSet<(u64, u64)> = HashSet::new();
    let mut new_inodes: Vec<(u64, u64)> = Vec::new();
    let mut total_blocks_512: u64 = 0;

    let mut add_meta = |meta: &fs::Metadata| {
        if meta.nlink() > 1 {
            let key = (meta.dev(), meta.ino());
            if already_seen.contains(&key) || !local_seen.insert(key) {
                return;
            }
            new_inodes.push(key);
        }
        total_blocks_512 = total_blocks_512.saturating_add(meta.blocks());
    };
    add_meta(&root_meta);

    if root_meta.file_type().is_dir() {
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
                if meta.file_type().is_dir() {
                    stack.push(path);
                }
            }
        }
    }
    (total_blocks_512, new_inodes)
}

fn is_removed_or_under_removed(
    raw: &Path,
    canon: Option<&Path>,
    removed_paths: &HashSet<PathBuf>,
    removed_canon: &HashSet<PathBuf>,
) -> bool {
    if raw.ancestors().any(|a| removed_paths.contains(a)) {
        return true;
    }
    if let Some(c) = canon
        && c.ancestors().any(|a| removed_canon.contains(a))
    {
        return true;
    }
    false
}

/// Discovers standing Cargo target directory candidates under `dev` and `vt`,
/// deduplicated by canonical path and excluding any path removed by phases 1-2.
fn discover_target_candidates(
    dev: &Path,
    vt: &Path,
    kept_wt_paths: &HashSet<PathBuf>,
    removed_paths: &HashSet<PathBuf>,
    removed_canon: &HashSet<PathBuf>,
) -> Vec<PathBuf> {
    let mut seen_canon: HashSet<PathBuf> = HashSet::new();
    let mut candidates: Vec<PathBuf> = Vec::new();

    // (a) `<dev>/<child>/target`: follows symlinks on `<dev>/<child>` just like
    //     phase 1, while requiring `<child>/target` itself to be a real non-symlink dir.
    for child in sorted_child_dirs(dev, true) {
        let child_canon = fs::canonicalize(&child)
            .ok()
            .map(|p| normalize_path_for_prefix(&p));
        if is_removed_or_under_removed(&child, child_canon.as_deref(), removed_paths, removed_canon)
        {
            continue;
        }
        let target = normalize_path_for_prefix(&child.join("target"));
        if !is_real_dir(&target) {
            continue;
        }
        let Ok(canon) = fs::canonicalize(&target).map(|p| normalize_path_for_prefix(&p)) else {
            continue;
        };
        if is_removed_or_under_removed(&target, Some(&canon), removed_paths, removed_canon) {
            continue;
        }
        if seen_canon.insert(canon) {
            candidates.push(target);
        }
    }

    // (b) `<vt>/<dir>`: non-symlink child dirs matching `extract_target_owner_name`,
    //     not removed by phase 2, and not a git checkout/worktree.
    for dir in sorted_child_dirs(vt, false) {
        let Some(name) = dir.file_name().and_then(|s| s.to_str()) else {
            continue;
        };
        if extract_target_owner_name(name).is_none() {
            continue;
        }
        if fs::symlink_metadata(dir.join(".git")).is_ok() || kept_wt_paths.contains(&dir) {
            continue;
        }
        let Ok(canon) = fs::canonicalize(&dir).map(|p| normalize_path_for_prefix(&p)) else {
            continue;
        };
        if is_removed_or_under_removed(&dir, Some(&canon), removed_paths, removed_canon) {
            continue;
        }
        if seen_canon.insert(canon) {
            candidates.push(dir);
        }
    }

    candidates
}

fn has_profile_cargo_lock(dir: &Path) -> bool {
    fs::symlink_metadata(dir.join(".cargo-lock")).is_ok()
        || fs::symlink_metadata(dir.join(".cargo-build-lock")).is_ok()
        || fs::symlink_metadata(dir.join(".cargo-artifact-lock")).is_ok()
}

/// Classifies a non-symlink directory as either a classic Cargo profile
/// (`P/.fingerprint` is a real directory) or a Cargo >= 1.99 new build-dir
/// profile (`P/.fingerprint` absent, `P/build` or `P/incremental` is a real dir,
/// and at least one profile Cargo lock file exists).
fn detect_profile_layout(dir: &Path) -> Option<ProfileLayout> {
    let fp_path = dir.join(".fingerprint");
    match fs::symlink_metadata(&fp_path) {
        Ok(meta) if meta.file_type().is_dir() => return Some(ProfileLayout::Classic),
        Ok(_) => return None, // Symlink or non-dir `.fingerprint` fails closed.
        Err(e) if e.kind() == ErrorKind::NotFound => {}
        Err(_) => return None,
    }

    if (is_real_dir(&dir.join("build")) || is_real_dir(&dir.join("incremental")))
        && has_profile_cargo_lock(dir)
    {
        return Some(ProfileLayout::NewBuildDir);
    }

    None
}

/// Discovers Cargo profile directories inside `target_dir` at depth 1 (`T/<profile>`)
/// and depth 2 (`T/<triple_or_sub>/<profile>`), supporting both classic
/// `.fingerprint/` profiles and Cargo >= 1.99 new build-dir layouts.
fn discover_profile_dirs(target_dir: &Path) -> Vec<DiscoveredProfile> {
    let mut seen_canon: HashSet<PathBuf> = HashSet::new();
    let mut profiles: Vec<DiscoveredProfile> = Vec::new();

    for d1 in sorted_child_dirs(target_dir, false) {
        if let Some(layout) = detect_profile_layout(&d1) {
            if let Ok(c) = fs::canonicalize(&d1)
                && seen_canon.insert(c)
            {
                profiles.push(DiscoveredProfile { path: d1, layout });
            }
            continue;
        }
        if d1
            .file_name()
            .and_then(|s| s.to_str())
            .is_some_and(|n| n.starts_with('.'))
        {
            continue;
        }
        for d2 in sorted_child_dirs(&d1, false) {
            if let Some(layout) = detect_profile_layout(&d2)
                && let Ok(c) = fs::canonicalize(&d2)
                && seen_canon.insert(c)
            {
                profiles.push(DiscoveredProfile { path: d2, layout });
            }
        }
    }

    profiles
}

/// Returns true if an active process cwd is inside `profile_dir`, at `target_dir`,
/// or in an intermediate directory between `target_dir` and `profile_dir` (e.g.
/// `target/<triple>`), without triggering on the parent repo checkout (`~/dev/repo`).
fn profile_in_use(target_dir: &Path, profile_dir: &Path, active_cwds: &[PathBuf]) -> bool {
    if path_in_use(profile_dir, active_cwds) {
        return true;
    }
    let t_raw = normalize_path_for_prefix(target_dir);
    let t_canon = fs::canonicalize(&t_raw)
        .map(|p| normalize_path_for_prefix(&p))
        .unwrap_or_else(|_| t_raw.clone());
    let p_raw = normalize_path_for_prefix(profile_dir);
    let p_canon = fs::canonicalize(&p_raw)
        .map(|p| normalize_path_for_prefix(&p))
        .unwrap_or_else(|_| p_raw.clone());

    for cwd in active_cwds {
        let norm_cwd = normalize_path_for_prefix(cwd);
        let raw_between = norm_cwd.starts_with(&t_raw) && p_raw.starts_with(&norm_cwd);
        let canon_between = norm_cwd.starts_with(&t_canon) && p_canon.starts_with(&norm_cwd);
        if raw_between || canon_between {
            return true;
        }
    }
    false
}

/// Acquires non-blocking exclusive `flock(LOCK_EX | LOCK_NB)` on whichever of
/// `T/.cargo-lock`, `P/.cargo-lock`, `P/.cargo-build-lock`, and
/// `P/.cargo-artifact-lock` exist as regular non-symlink files.
/// Never creates lock files.
///
/// Fail-closed:
/// - Any symlink, non-regular file, open error, or lock contention returns
///   `Err(LockError::Busy)` and drops any already-acquired locks.
/// - Zero existing lock files (`ENOENT` on all candidate paths) returns
///   `Err(LockError::NoLockFile)` so an unlocked/unrecognized profile is never
///   collected without a lock.
fn acquire_cargo_locks(target_dir: &Path, profile_dir: &Path) -> Result<CargoLockGuard, LockError> {
    let lock_paths = [
        target_dir.join(".cargo-lock"),
        profile_dir.join(".cargo-lock"),
        profile_dir.join(".cargo-build-lock"),
        profile_dir.join(".cargo-artifact-lock"),
    ];
    let mut guard = CargoLockGuard { files: Vec::new() };
    let mut locked_inodes: HashSet<(u64, u64)> = HashSet::new();

    for lock_path in &lock_paths {
        let meta = match fs::symlink_metadata(lock_path) {
            Ok(m) => m,
            Err(e) if e.kind() == ErrorKind::NotFound => continue,
            Err(_) => return Err(LockError::Busy),
        };
        if !meta.file_type().is_file() {
            return Err(LockError::Busy);
        }
        let key = (meta.dev(), meta.ino());
        if locked_inodes.contains(&key) {
            continue;
        }
        let file = match OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
            .open(lock_path)
        {
            Ok(f) => f,
            Err(e) if e.kind() == ErrorKind::NotFound => continue,
            Err(_) => return Err(LockError::Busy),
        };
        let Ok(fd_meta) = file.metadata() else {
            return Err(LockError::Busy);
        };
        if !fd_meta.file_type().is_file() {
            return Err(LockError::Busy);
        }
        let fd_key = (fd_meta.dev(), fd_meta.ino());
        if locked_inodes.contains(&fd_key) {
            continue;
        }
        loop {
            // SAFETY: `file.as_raw_fd()` is an open descriptor owned by `file`.
            let rc = unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) };
            if rc == 0 {
                break;
            }
            let err = std::io::Error::last_os_error();
            if err.kind() == ErrorKind::Interrupted {
                continue;
            }
            return Err(LockError::Busy);
        }
        locked_inodes.insert(fd_key);
        guard.files.push(file);
    }

    if guard.files.is_empty() {
        return Err(LockError::NoLockFile);
    }

    Ok(guard)
}

fn read_regular_file_nofollow(path: &Path) -> Option<Vec<u8>> {
    let meta = fs::symlink_metadata(path).ok()?;
    if !meta.file_type().is_file() || meta.len() > MAX_FINGERPRINT_JSON_BYTES {
        return None;
    }
    let mut file = OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(path)
        .ok()?;
    let fd_meta = file.metadata().ok()?;
    if !fd_meta.file_type().is_file() || fd_meta.len() > MAX_FINGERPRINT_JSON_BYTES {
        return None;
    }
    let mut buf = Vec::with_capacity(fd_meta.len().min(65_536) as usize);
    file.read_to_end(&mut buf).ok()?;
    Some(buf)
}

/// Rule A: identifies non-symlink child directories of `P/incremental/` older
/// than `target_cutoff` (`!is_recently_modified(&dir, target_cutoff)`).
fn plan_rule_a_incremental(profile_dir: &Path, target_cutoff: SystemTime) -> Vec<PathBuf> {
    let inc_root = profile_dir.join("incremental");
    if !is_real_dir(&inc_root) {
        return Vec::new();
    }
    let Ok(rd) = fs::read_dir(&inc_root) else {
        return Vec::new();
    };
    let mut raw_paths = Vec::new();
    for entry in rd {
        let Ok(entry) = entry else {
            // Fail-closed: incomplete readdir of incremental/ aborts Rule A for this profile.
            return Vec::new();
        };
        raw_paths.push(entry.path());
    }
    raw_paths.sort();

    let mut prunable = Vec::new();
    for path in raw_paths {
        let Ok(meta) = fs::symlink_metadata(&path) else {
            continue;
        };
        if !meta.file_type().is_dir() {
            continue;
        }
        if !is_recently_modified(&path, target_cutoff) {
            prunable.push(path);
        }
    }
    prunable
}

/// Inspects one `P/.fingerprint/<pkg>-<hash16>` directory.
/// Fail-closed: returns `None` on any metadata/readdir/read/JSON error or when no
/// `*.json` direct child files exist.
fn inspect_fingerprint_dir(fp_dir: &Path, hash: String) -> Option<ParsedFingerprint> {
    let entries = fs::read_dir(fp_dir).ok()?;
    let mut max_child_mtime: Option<SystemTime> = None;
    let mut saw_json = false;
    let mut rustc_seen: Option<Option<u64>> = None;

    for entry in entries {
        let entry = entry.ok()?;
        let child_path = entry.path();
        let meta = fs::symlink_metadata(&child_path).ok()?;
        let mt = meta.modified().ok()?;
        max_child_mtime = Some(match max_child_mtime {
            Some(cur) => cur.max(mt),
            None => mt,
        });

        let name = entry.file_name();
        let name_str = name.to_str()?;
        if name_str.ends_with(".json") {
            let bytes = read_regular_file_nofollow(&child_path)?;
            let parsed: FingerprintJson = serde_json::from_slice(&bytes).ok()?;
            saw_json = true;
            rustc_seen = match (rustc_seen, parsed.rustc) {
                (None, r) => Some(r),
                (Some(Some(prev)), Some(cur)) if prev == cur => Some(Some(prev)),
                _ => Some(None),
            };
        }
    }

    let mtime = max_child_mtime?;
    if !saw_json {
        return None;
    }

    Some(ParsedFingerprint {
        path: fp_dir.to_path_buf(),
        hash,
        mtime,
        rustc: rustc_seen.flatten(),
    })
}

/// Rules B1 + C: plans deletions for old-`rustc` `.fingerprint/` units, their
/// correlated `deps/`/`build/`/`examples/` entries, and orphan hashed entries
/// in `deps/` and `build/`.
fn plan_rules_b1_and_c(profile_dir: &Path, target_cutoff: SystemTime) -> Vec<PlannedDelete> {
    let fp_root = profile_dir.join(".fingerprint");
    if !is_real_dir(&fp_root) {
        return Vec::new();
    }
    let Ok(rd) = fs::read_dir(&fp_root) else {
        return Vec::new();
    };
    let mut fp_paths = Vec::new();
    for entry in rd {
        let Ok(entry) = entry else {
            // Fail-closed: an incomplete `.fingerprint/` scan must abort BOTH
            // Rule B1 and Rule C so live hashes are never misclassified as orphans.
            return Vec::new();
        };
        fp_paths.push(entry.path());
    }
    fp_paths.sort();

    let mut kept_hashes: HashSet<String> = HashSet::new();
    let mut parsed_fps: Vec<ParsedFingerprint> = Vec::new();

    for path in fp_paths {
        let Ok(meta) = fs::symlink_metadata(&path) else {
            // Fail-closed: unable to stat an entry inside `.fingerprint/`.
            return Vec::new();
        };
        let name = path.file_name().and_then(|s| s.to_str());
        if !meta.file_type().is_dir() {
            if let Some(h) = name.and_then(extract_unit_hash) {
                kept_hashes.insert(h.to_string());
            }
            continue;
        }
        if let Some((_pkg, hash)) = name.and_then(split_pkg_hash16) {
            match inspect_fingerprint_dir(&path, hash.to_string()) {
                Some(fp) => parsed_fps.push(fp),
                None => {
                    // Fail-closed: unparseable fingerprint dir stays kept.
                    kept_hashes.insert(hash.to_string());
                }
            }
        } else if let Some(h) = name.and_then(extract_unit_hash) {
            kept_hashes.insert(h.to_string());
        }
    }

    // Latest `rustc` hash from the newest-mtime fingerprint dir in `P` with `rustc: Some(r)`.
    // If multiple distinct `rustc` hashes tie at the exact maximum mtime, fail-closed (`None`).
    let latest_rustc: Option<(u64, SystemTime)> = parsed_fps
        .iter()
        .filter(|fp| fp.rustc.is_some())
        .map(|fp| fp.mtime)
        .max()
        .and_then(|max_mt| {
            let mut rustcs = parsed_fps
                .iter()
                .filter(|fp| fp.mtime == max_mt)
                .filter_map(|fp| fp.rustc);
            let first = rustcs.next()?;
            rustcs.all(|r| r == first).then_some((first, max_mt))
        });

    let mut prunable_fps: Vec<&ParsedFingerprint> = Vec::new();
    let mut pruned_hashes: HashSet<String> = HashSet::new();

    for fp in &parsed_fps {
        let rule_b1 = match (fp.rustc, latest_rustc) {
            (Some(r), Some((lr, lr_mtime))) => r != lr && lr_mtime > fp.mtime,
            _ => false,
        };

        if rule_b1 && !is_recently_modified(&fp.path, target_cutoff) {
            pruned_hashes.insert(fp.hash.clone());
            prunable_fps.push(fp);
        } else {
            kept_hashes.insert(fp.hash.clone());
        }
    }

    // Only hashes in `pruned_hashes \ kept_hashes` get deleted!
    let final_pruned_hashes: HashSet<String> = pruned_hashes
        .into_iter()
        .filter(|h| !kept_hashes.contains(h))
        .collect();

    let mut deletes: Vec<PlannedDelete> = Vec::new();

    // 1. Pruned `.fingerprint/<pkg>-<hash16>` directories (unlinked first for crash safety).
    for fp in prunable_fps {
        if final_pruned_hashes.contains(&fp.hash) {
            deletes.push(PlannedDelete {
                path: fp.path.clone(),
                kind: DeleteKind::Dir,
                rule: PruneRule::OldRustc,
                unit_hash: Some(fp.hash.clone()),
            });
        }
    }

    // 2. Correlated Rule B1 + orphan Rule C entries in `P/deps/`.
    let deps_dir = profile_dir.join("deps");
    if is_real_dir(&deps_dir)
        && let Ok(rd) = fs::read_dir(&deps_dir)
    {
        let mut child_paths: Vec<PathBuf> = rd.flatten().map(|e| e.path()).collect();
        child_paths.sort();
        for path in child_paths {
            let Some(name) = path.file_name().and_then(|s| s.to_str()) else {
                continue;
            };
            let Some(hash) = extract_unit_hash(name) else {
                continue;
            };
            let in_pruned = final_pruned_hashes.contains(hash);
            let is_orphan = !in_pruned && !kept_hashes.contains(hash);
            if !in_pruned && !is_orphan {
                // Fast path: live hash in `kept_hashes` -> skip with zero `lstat`.
                continue;
            }
            let Ok(meta) = fs::symlink_metadata(&path) else {
                continue;
            };
            let ft = meta.file_type();
            if ft.is_symlink() {
                continue;
            }
            if in_pruned {
                let unit_hash = Some(hash.to_string());
                if ft.is_file() {
                    deletes.push(PlannedDelete {
                        path,
                        kind: DeleteKind::File,
                        rule: PruneRule::OldRustc,
                        unit_hash,
                    });
                } else if ft.is_dir() {
                    deletes.push(PlannedDelete {
                        path,
                        kind: DeleteKind::Dir,
                        rule: PruneRule::OldRustc,
                        unit_hash,
                    });
                }
            } else if is_orphan && ft.is_file() {
                // Rule C: non-symlink file in `P/deps/` not in `kept_hashes` and older than cutoff.
                if meta.modified().is_ok_and(|m| m <= target_cutoff) {
                    deletes.push(PlannedDelete {
                        path,
                        kind: DeleteKind::File,
                        rule: PruneRule::OrphanArtifact,
                        unit_hash: None,
                    });
                }
            }
        }
    }

    // 3. Correlated Rule B1 + orphan Rule C entries in `P/build/`.
    let build_dir = profile_dir.join("build");
    if is_real_dir(&build_dir)
        && let Ok(rd) = fs::read_dir(&build_dir)
    {
        let mut child_paths: Vec<PathBuf> = rd.flatten().map(|e| e.path()).collect();
        child_paths.sort();
        for path in child_paths {
            let Some(name) = path.file_name().and_then(|s| s.to_str()) else {
                continue;
            };
            let Some(hash) = extract_unit_hash(name) else {
                continue;
            };
            let in_pruned = final_pruned_hashes.contains(hash);
            let is_orphan = !in_pruned && !kept_hashes.contains(hash);
            if !in_pruned && !is_orphan {
                continue;
            }
            let Ok(meta) = fs::symlink_metadata(&path) else {
                continue;
            };
            let ft = meta.file_type();
            if ft.is_symlink() {
                continue;
            }
            if in_pruned {
                let unit_hash = Some(hash.to_string());
                if ft.is_dir() {
                    deletes.push(PlannedDelete {
                        path,
                        kind: DeleteKind::Dir,
                        rule: PruneRule::OldRustc,
                        unit_hash,
                    });
                } else if ft.is_file() {
                    deletes.push(PlannedDelete {
                        path,
                        kind: DeleteKind::File,
                        rule: PruneRule::OldRustc,
                        unit_hash,
                    });
                }
            } else if is_orphan && ft.is_dir() && !is_recently_modified(&path, target_cutoff) {
                // Rule C: non-symlink dir in `P/build/` not in `kept_hashes` and older than cutoff.
                deletes.push(PlannedDelete {
                    path,
                    kind: DeleteKind::Dir,
                    rule: PruneRule::OrphanArtifact,
                    unit_hash: None,
                });
            }
        }
    }

    // 4. Correlated Rule B1 entries in `P/examples/` (never Rule C).
    if !final_pruned_hashes.is_empty() {
        let examples_dir = profile_dir.join("examples");
        if is_real_dir(&examples_dir)
            && let Ok(rd) = fs::read_dir(&examples_dir)
        {
            let mut child_paths: Vec<PathBuf> = rd.flatten().map(|e| e.path()).collect();
            child_paths.sort();
            for path in child_paths {
                let Some(name) = path.file_name().and_then(|s| s.to_str()) else {
                    continue;
                };
                let Some(hash) = extract_unit_hash(name) else {
                    continue;
                };
                if !final_pruned_hashes.contains(hash) {
                    continue;
                }
                let Ok(meta) = fs::symlink_metadata(&path) else {
                    continue;
                };
                let ft = meta.file_type();
                if ft.is_symlink() {
                    continue;
                }
                let unit_hash = Some(hash.to_string());
                if ft.is_file() {
                    deletes.push(PlannedDelete {
                        path,
                        kind: DeleteKind::File,
                        rule: PruneRule::OldRustc,
                        unit_hash,
                    });
                } else if ft.is_dir() {
                    deletes.push(PlannedDelete {
                        path,
                        kind: DeleteKind::Dir,
                        rule: PruneRule::OldRustc,
                        unit_hash,
                    });
                }
            }
        }
    }

    deletes
}

fn plan_profile_gc(profile: &DiscoveredProfile, target_cutoff: SystemTime) -> ProfilePlan {
    let incremental_dirs = plan_rule_a_incremental(&profile.path, target_cutoff);
    let unit_deletes = match profile.layout {
        ProfileLayout::Classic => plan_rules_b1_and_c(&profile.path, target_cutoff),
        ProfileLayout::NewBuildDir => Vec::new(),
    };
    ProfilePlan {
        incremental_dirs,
        unit_deletes,
    }
}

fn delete_path_checked(path: &Path, kind: DeleteKind) -> Result<(), String> {
    let meta = fs::symlink_metadata(path).map_err(|e| format!("{}: {e}", path.display()))?;
    match kind {
        DeleteKind::File => {
            if !meta.file_type().is_file() {
                return Err(format!("refusing to remove non-file {}", path.display()));
            }
            fs::remove_file(path).map_err(|e| format!("{}: {e}", path.display()))
        }
        DeleteKind::Dir => {
            if !meta.file_type().is_dir() {
                return Err(format!("refusing to remove non-dir {}", path.display()));
            }
            fs::remove_dir_all(path).map_err(|e| format!("{}: {e}", path.display()))
        }
    }
}

fn format_gc_reason(
    stale_incremental_count: usize,
    old_rustc_unit_count: usize,
    orphan_artifact_count: usize,
    scanned_new_layout_profiles: usize,
    skipped_lock_profiles: usize,
    skipped_no_lock_profiles: usize,
    skipped_cwd_profiles: usize,
) -> String {
    let mut parts: Vec<String> = Vec::new();
    if stale_incremental_count > 0 {
        parts.push(format!("{stale_incremental_count} stale incremental"));
    }
    if old_rustc_unit_count > 0 {
        let noun = if old_rustc_unit_count == 1 {
            "unit"
        } else {
            "units"
        };
        parts.push(format!("{old_rustc_unit_count} old-rustc {noun}"));
    }
    if orphan_artifact_count > 0 {
        let noun = if orphan_artifact_count == 1 {
            "artifact"
        } else {
            "artifacts"
        };
        parts.push(format!("{orphan_artifact_count} orphan {noun}"));
    }
    if scanned_new_layout_profiles > 0 {
        parts.push("new build-dir layout: incremental GC only".to_string());
    }
    if skipped_lock_profiles > 0 {
        parts.push(format!(
            "{skipped_lock_profiles} profile(s) skipped: cargo build active"
        ));
    }
    if skipped_no_lock_profiles > 0 {
        parts.push(format!(
            "{skipped_no_lock_profiles} profile(s) skipped: no cargo lock file"
        ));
    }
    if skipped_cwd_profiles > 0 {
        parts.push(format!(
            "{skipped_cwd_profiles} profile(s) skipped: process inside"
        ));
    }
    parts.join(", ")
}

/// Executes Phase 4 (`section: "target-gc"`) over standing Cargo target directories.
#[allow(clippy::too_many_arguments)]
pub(crate) fn run_target_gc(
    cfg: &SweepConfig,
    dev: &Path,
    vt: &Path,
    active_cwds: &[PathBuf],
    kept_wt_paths: &HashSet<PathBuf>,
    removed_paths: &HashSet<PathBuf>,
    removed_canon: &HashSet<PathBuf>,
    items: &mut Vec<SweepItem>,
    freed_kb: &mut u64,
) {
    let target_cutoff = cfg
        .now
        .checked_sub(Duration::from_secs(
            cfg.target_age_days.saturating_mul(86_400),
        ))
        .unwrap_or(SystemTime::UNIX_EPOCH);

    let candidates =
        discover_target_candidates(dev, vt, kept_wt_paths, removed_paths, removed_canon);

    for target_dir in candidates {
        let profiles = discover_profile_dirs(&target_dir);
        let is_cargo_target =
            is_real_file(&target_dir.join("CACHEDIR.TAG")) || !profiles.is_empty();
        if !is_cargo_target {
            continue;
        }
        if fs::symlink_metadata(target_dir.join(".sweep-no-gc")).is_ok() {
            items.push(SweepItem {
                section: "target-gc",
                action: "keep",
                path: target_dir.display().to_string(),
                reason: ".sweep-no-gc".to_string(),
                size_kb: None,
            });
            continue;
        }
        if profiles.is_empty() {
            continue;
        }

        let mut seen_inodes: HashSet<(u64, u64)> = HashSet::new();
        let mut target_blocks_512: u64 = 0;
        let mut stale_incremental_count: usize = 0;
        let mut old_rustc_unit_count: usize = 0;
        let mut orphan_artifact_count: usize = 0;
        let mut scanned_new_layout_profiles: usize = 0;
        let mut skipped_lock_profiles: usize = 0;
        let mut skipped_no_lock_profiles: usize = 0;
        let mut skipped_cwd_profiles: usize = 0;
        let mut error_count: usize = 0;
        let mut first_error: Option<String> = None;

        for profile in profiles {
            if profile_in_use(&target_dir, &profile.path, active_cwds) {
                skipped_cwd_profiles += 1;
                continue;
            }
            let locks = match acquire_cargo_locks(&target_dir, &profile.path) {
                Ok(locks) => locks,
                Err(LockError::Busy) => {
                    skipped_lock_profiles += 1;
                    continue;
                }
                Err(LockError::NoLockFile) => {
                    skipped_no_lock_profiles += 1;
                    continue;
                }
            };

            // On dry-run (`agent ground`), drop exclusive lock probes immediately before
            // walking files so concurrent `cargo` builds are not blocked for the scan.
            // On `--apply`, hold all lock descriptors across planning and unlinking.
            let held_locks = if cfg.apply {
                Some(locks)
            } else {
                drop(locks);
                None
            };

            if profile.layout == ProfileLayout::NewBuildDir {
                scanned_new_layout_profiles += 1;
            }

            let plan = plan_profile_gc(&profile, target_cutoff);

            for inc_dir in &plan.incremental_dirs {
                let (blocks, new_inodes) = measure_blocks_512(inc_dir, &seen_inodes);
                if cfg.apply {
                    match delete_path_checked(inc_dir, DeleteKind::Dir) {
                        Ok(()) => {
                            seen_inodes.extend(new_inodes);
                            target_blocks_512 = target_blocks_512.saturating_add(blocks);
                            stale_incremental_count += 1;
                        }
                        Err(e) => {
                            error_count += 1;
                            if first_error.is_none() {
                                first_error = Some(e);
                            }
                        }
                    }
                } else {
                    seen_inodes.extend(new_inodes);
                    target_blocks_512 = target_blocks_512.saturating_add(blocks);
                    stale_incremental_count += 1;
                }
            }

            let mut profile_old_rustc_units: HashSet<String> = HashSet::new();
            for item in &plan.unit_deletes {
                let (blocks, new_inodes) = measure_blocks_512(&item.path, &seen_inodes);
                let ok = if cfg.apply {
                    match delete_path_checked(&item.path, item.kind) {
                        Ok(()) => true,
                        Err(e) => {
                            error_count += 1;
                            if first_error.is_none() {
                                first_error = Some(e);
                            }
                            false
                        }
                    }
                } else {
                    true
                };
                if ok {
                    seen_inodes.extend(new_inodes);
                    target_blocks_512 = target_blocks_512.saturating_add(blocks);
                    match item.rule {
                        PruneRule::OldRustc => {
                            if let Some(ref h) = item.unit_hash {
                                profile_old_rustc_units.insert(h.clone());
                            }
                        }
                        PruneRule::OrphanArtifact => {
                            orphan_artifact_count += 1;
                        }
                    }
                }
            }
            old_rustc_unit_count += profile_old_rustc_units.len();

            drop(held_locks);
        }

        let target_kb = target_blocks_512 / 2;
        let pruned_any =
            stale_incremental_count > 0 || old_rustc_unit_count > 0 || orphan_artifact_count > 0;
        if pruned_any {
            let reason = format_gc_reason(
                stale_incremental_count,
                old_rustc_unit_count,
                orphan_artifact_count,
                scanned_new_layout_profiles,
                skipped_lock_profiles,
                skipped_no_lock_profiles,
                skipped_cwd_profiles,
            );
            *freed_kb = freed_kb.saturating_add(target_kb);
            items.push(SweepItem {
                section: "target-gc",
                action: if cfg.apply { "gc" } else { "would-gc" },
                path: target_dir.display().to_string(),
                reason,
                size_kb: Some(target_kb),
            });
        } else {
            let mut keep_reasons: Vec<&str> = Vec::new();
            if skipped_lock_profiles > 0 {
                keep_reasons.push("cargo build active");
            }
            if skipped_no_lock_profiles > 0 {
                keep_reasons.push("no cargo lock file");
            }
            if skipped_cwd_profiles > 0 {
                keep_reasons.push("process inside");
            }
            if scanned_new_layout_profiles > 0 && error_count == 0 {
                keep_reasons.push("new build-dir layout (incremental GC only, none stale)");
            }
            if !keep_reasons.is_empty() {
                items.push(SweepItem {
                    section: "target-gc",
                    action: "keep",
                    path: target_dir.display().to_string(),
                    reason: keep_reasons.join(", "),
                    size_kb: None,
                });
            }
        }

        if error_count > 0 {
            let detail = first_error.unwrap_or_else(|| "unknown error".to_string());
            items.push(SweepItem {
                section: "target-gc",
                action: "error",
                path: target_dir.display().to_string(),
                reason: format!("failed to remove {error_count} item(s) ({detail})"),
                size_kb: None,
            });
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn extracts_cargo_unit_hashes_and_rejects_unhashed_names() {
        assert_eq!(
            extract_unit_hash("libserde-a1b2c3d4e5f60718.rlib"),
            Some("a1b2c3d4e5f60718")
        );
        assert_eq!(
            extract_unit_hash("libserde-a1b2c3d4e5f60718.rmeta"),
            Some("a1b2c3d4e5f60718")
        );
        assert_eq!(
            extract_unit_hash("serde-a1b2c3d4e5f60718.d"),
            Some("a1b2c3d4e5f60718")
        );
        assert_eq!(
            extract_unit_hash("libproc_macro-0123456789abcdef.so"),
            Some("0123456789abcdef")
        );
        assert_eq!(
            extract_unit_hash("libproc_macro-0123456789abcdef.dylib"),
            Some("0123456789abcdef")
        );
        assert_eq!(
            extract_unit_hash("my_crate-0123456789abcdef.3k4j5h.rcgu.o"),
            Some("0123456789abcdef")
        );
        assert_eq!(
            extract_unit_hash("integration_test-fedcba9876543210"),
            Some("fedcba9876543210")
        );
        assert_eq!(
            extract_unit_hash("my_bin-fedcba9876543210.dSYM"),
            Some("fedcba9876543210")
        );
        // Takes the LAST valid `-<16-lowercase-hex>` followed by EOF or `.`
        assert_eq!(
            extract_unit_hash("foo-1111111111111111.bar-2222222222222222.o"),
            Some("2222222222222222")
        );

        // Must reject invalid / unhashed names:
        assert_eq!(extract_unit_hash("plain_binary"), None);
        assert_eq!(extract_unit_hash("foo-1234567890abcde.rlib"), None); // 15 hex
        assert_eq!(extract_unit_hash("foo-1234567890abcdef0.rlib"), None); // 17 hex
        assert_eq!(extract_unit_hash("foo-1234567890ABCDEF.rlib"), None); // uppercase
        assert_eq!(extract_unit_hash("-0123456789abcdef.rlib"), None); // empty prefix
        assert_eq!(extract_unit_hash("foo-0123456789abcdef-extra"), None); // trailing -extra
        assert_eq!(extract_unit_hash("libfoo.rlib"), None);
    }

    #[test]
    fn splits_fingerprint_pkg_and_hash16() {
        assert_eq!(
            split_pkg_hash16("proc-macro2-a205b5a76f2c7da0"),
            Some(("proc-macro2", "a205b5a76f2c7da0"))
        );
        assert_eq!(split_pkg_hash16("-a205b5a76f2c7da0"), None);
        assert_eq!(split_pkg_hash16("foo-A205B5A76F2C7DA0"), None);
        assert_eq!(split_pkg_hash16("foo-a205b5a76f2c7da0.bak"), None);
        assert_eq!(split_pkg_hash16("nohash"), None);
    }

    #[test]
    fn formats_per_rule_gc_reasons_omitting_zeros() {
        assert_eq!(
            format_gc_reason(25, 12, 3, 0, 0, 0, 0),
            "25 stale incremental, 12 old-rustc units, 3 orphan artifacts"
        );
        assert_eq!(format_gc_reason(0, 1, 0, 0, 0, 0, 0), "1 old-rustc unit");
        assert_eq!(
            format_gc_reason(0, 0, 1, 0, 1, 0, 0),
            "1 orphan artifact, 1 profile(s) skipped: cargo build active"
        );
        assert_eq!(
            format_gc_reason(2, 0, 0, 1, 0, 1, 0),
            "2 stale incremental, new build-dir layout: incremental GC only, 1 profile(s) skipped: no cargo lock file"
        );
    }
}
