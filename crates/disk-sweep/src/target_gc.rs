//! Fail-closed, cross-platform (Linux + macOS) Cargo target-directory GC phase.
//!
//! Scans standing Cargo target directories discovered under `<dev>/<child>/target`
//! and `<vt>/<owner>-target*` (skipping anything already removed by phases 1-2 or
//! opted out via `.sweep-no-gc`) and reclaims:
//! - Rule A: stale or superseded `P/incremental/<dir>` session caches
//! - Rule B: old-`rustc` or superseded `P/.fingerprint/<pkg>-<hash16>` units and
//!   their correlated entries in `P/deps/`, `P/build/`, and `P/examples/`
//! - Rule C: orphaned hashed entries in `P/deps/` (regular files) and `P/build/`
//!   (directories) whose `<hash16>` is absent from `kept_hashes` and older than
//!   `target_age_days`
//!
//! Safety invariants (fail-closed):
//! - Never follows or traverses symlinks; never removes symlinks.
//! - Never creates Cargo lock files; exclusively flocks (`LOCK_EX | LOCK_NB`) all
//!   existing `.cargo-lock` / `.cargo-build-lock` files and holds those descriptors
//!   across the entire `--apply` unlink pass for each profile.
//! - Skips profiles whose directory or target directory holds an active process cwd
//!   (without blocking on a shell sitting in the parent repo checkout).
//! - Never prunes `run-build-script` (`path == 0` or missing) via Rule B2, and never
//!   touches `deps/` or `build/` entries lacking a valid `-<16-lowercase-hex>` hash.

use std::collections::{HashMap, HashSet};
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
    #[serde(default)]
    path: Option<u64>,
    #[serde(default)]
    target: Option<u64>,
    #[serde(default)]
    profile: Option<u64>,
    #[serde(default)]
    compile_kind: Option<u64>,
    #[serde(default)]
    features: Option<String>,
}

type UnitKeyEntry = (
    String,
    Option<u64>,
    Option<u64>,
    Option<u64>,
    Option<u64>,
    Option<String>,
);

struct ParsedFingerprint {
    path: PathBuf,
    pkg: String,
    hash: String,
    mtime: SystemTime,
    rustc: Option<u64>,
    unit_key: Vec<UnitKeyEntry>,
    all_nonzero_path: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum DeleteKind {
    File,
    Dir,
}

#[derive(Clone, Debug)]
struct PlannedDelete {
    path: PathBuf,
    kind: DeleteKind,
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

fn incremental_crate_prefix(dir_name: &str) -> Option<&str> {
    let (prefix, _suffix) = dir_name.rsplit_once('-')?;
    (!prefix.is_empty()).then_some(prefix)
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

/// Returns the maximum mtime across `root` and all same-device descendants using
/// `symlink_metadata` (never follows symlinks). Fail-closed: returns `None` on
/// any metadata or `read_dir` error.
fn max_mtime_recursive(root: &Path) -> Option<SystemTime> {
    let root_meta = fs::symlink_metadata(root).ok()?;
    let root_dev = root_meta.dev();
    let mut max_mt = root_meta.modified().ok()?;
    if !root_meta.file_type().is_dir() {
        return Some(max_mt);
    }
    let mut stack = vec![root.to_path_buf()];
    while let Some(dir) = stack.pop() {
        let entries = fs::read_dir(&dir).ok()?;
        for entry in entries {
            let entry = entry.ok()?;
            let path = entry.path();
            let meta = fs::symlink_metadata(&path).ok()?;
            if meta.dev() != root_dev {
                continue;
            }
            let mt = meta.modified().ok()?;
            if mt > max_mt {
                max_mt = mt;
            }
            if meta.file_type().is_dir() {
                stack.push(path);
            }
        }
    }
    Some(max_mt)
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

/// Discovers Cargo profile directories inside `target_dir` at depth 1 (`T/<profile>`)
/// and depth 2 (`T/<triple_or_sub>/<profile>`) where `P` is a non-symlink directory
/// containing a non-symlink `.fingerprint` directory.
fn discover_profile_dirs(target_dir: &Path) -> Vec<PathBuf> {
    let mut seen_canon: HashSet<PathBuf> = HashSet::new();
    let mut profiles: Vec<PathBuf> = Vec::new();

    for d1 in sorted_child_dirs(target_dir, false) {
        if is_real_dir(&d1.join(".fingerprint")) {
            if let Ok(c) = fs::canonicalize(&d1)
                && seen_canon.insert(c)
            {
                profiles.push(d1);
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
            if is_real_dir(&d2.join(".fingerprint"))
                && let Ok(c) = fs::canonicalize(&d2)
                && seen_canon.insert(c)
            {
                profiles.push(d2);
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
/// `T/.cargo-lock`, `P/.cargo-lock`, and `P/.cargo-build-lock` exist as regular
/// non-symlink files. Never creates lock files; skips only `ENOENT`.
/// Fail-closed: any symlink, non-regular file, open error, or lock contention
/// returns `Err(())` and drops any already-acquired locks.
fn acquire_cargo_locks(target_dir: &Path, profile_dir: &Path) -> Result<Vec<fs::File>, ()> {
    let lock_paths = [
        target_dir.join(".cargo-lock"),
        profile_dir.join(".cargo-lock"),
        profile_dir.join(".cargo-build-lock"),
    ];
    let mut held: Vec<fs::File> = Vec::new();
    let mut locked_inodes: HashSet<(u64, u64)> = HashSet::new();

    for lock_path in &lock_paths {
        let meta = match fs::symlink_metadata(lock_path) {
            Ok(m) => m,
            Err(e) if e.kind() == ErrorKind::NotFound => continue,
            Err(_) => return Err(()),
        };
        if !meta.file_type().is_file() {
            return Err(());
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
            Err(_) => return Err(()),
        };
        let Ok(fd_meta) = file.metadata() else {
            return Err(());
        };
        if !fd_meta.file_type().is_file() {
            return Err(());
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
            return Err(());
        }
        locked_inodes.insert(fd_key);
        held.push(file);
    }

    Ok(held)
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

/// Rule A: identifies prunable non-symlink child directories of `P/incremental/`.
fn plan_rule_a_incremental(
    profile_dir: &Path,
    target_cutoff: SystemTime,
    idle_cutoff: SystemTime,
) -> Vec<PathBuf> {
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

    struct IncEntry {
        path: PathBuf,
        crate_prefix: Option<String>,
        max_mtime: SystemTime,
    }

    let mut entries: Vec<IncEntry> = Vec::new();
    let mut group_max_mtime: HashMap<String, SystemTime> = HashMap::new();

    for path in raw_paths {
        let Ok(meta) = fs::symlink_metadata(&path) else {
            continue;
        };
        if !meta.file_type().is_dir() {
            continue;
        }
        let Some(name) = path.file_name().and_then(|s| s.to_str()) else {
            continue;
        };
        let Some(max_mtime) = max_mtime_recursive(&path) else {
            // Fail-closed: metadata/readdir error keeps this dir and never supersedes peers.
            continue;
        };
        let crate_prefix = incremental_crate_prefix(name).map(ToString::to_string);
        if let Some(ref prefix) = crate_prefix {
            group_max_mtime
                .entry(prefix.clone())
                .and_modify(|cur| {
                    if max_mtime > *cur {
                        *cur = max_mtime;
                    }
                })
                .or_insert(max_mtime);
        }
        entries.push(IncEntry {
            path,
            crate_prefix,
            max_mtime,
        });
    }

    let mut prunable = Vec::new();
    for entry in entries {
        // Because `max_mtime` is the exact max across `entry` and all same-device
        // descendants, `max_mtime <= cutoff` is identical to `!is_recently_modified(path, cutoff)`.
        let stale_by_age = entry.max_mtime <= target_cutoff;
        let superseded = entry.crate_prefix.as_deref().is_some_and(|prefix| {
            group_max_mtime
                .get(prefix)
                .is_some_and(|&group_mt| group_mt > entry.max_mtime)
        }) && entry.max_mtime <= idle_cutoff;
        if stale_by_age || superseded {
            prunable.push(entry.path);
        }
    }
    prunable
}

/// Inspects one `P/.fingerprint/<pkg>-<hash16>` directory.
/// Fail-closed: returns `None` on any metadata/readdir/read/JSON error or when no
/// `*.json` direct child files exist.
fn inspect_fingerprint_dir(fp_dir: &Path, pkg: String, hash: String) -> Option<ParsedFingerprint> {
    let entries = fs::read_dir(fp_dir).ok()?;
    let mut max_child_mtime: Option<SystemTime> = None;
    let mut unit_key: Vec<UnitKeyEntry> = Vec::new();
    let mut rustc_seen: Option<Option<u64>> = None;
    let mut all_nonzero_path = true;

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
            rustc_seen = match (rustc_seen, parsed.rustc) {
                (None, r) => Some(r),
                (Some(Some(prev)), Some(cur)) if prev == cur => Some(Some(prev)),
                _ => Some(None),
            };
            if !parsed.path.is_some_and(|p| p != 0) {
                all_nonzero_path = false;
            }
            unit_key.push((
                name_str.to_string(),
                parsed.path,
                parsed.target,
                parsed.profile,
                parsed.compile_kind,
                parsed.features,
            ));
        }
    }

    let mtime = max_child_mtime?;
    if unit_key.is_empty() {
        return None;
    }
    unit_key.sort();

    Some(ParsedFingerprint {
        path: fp_dir.to_path_buf(),
        pkg,
        hash,
        mtime,
        rustc: rustc_seen.flatten(),
        unit_key,
        all_nonzero_path,
    })
}

/// Rules B + C: plans deletions for superseded/old-`rustc` `.fingerprint/` units,
/// their correlated `deps/`/`build/`/`examples/` entries, and orphan hashed entries
/// in `deps/` and `build/`.
fn plan_rules_b_and_c(profile_dir: &Path, target_cutoff: SystemTime) -> Vec<PlannedDelete> {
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
            // Rule B and Rule C so live hashes are never misclassified as orphans.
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
        if let Some((pkg, hash)) = name.and_then(split_pkg_hash16) {
            match inspect_fingerprint_dir(&path, pkg.to_string(), hash.to_string()) {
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

    // Rule B2 group max mtime per `(pkg, unit_key)` among `all_nonzero_path` units.
    let mut unit_max_mtime: HashMap<(&str, &[UnitKeyEntry]), SystemTime> = HashMap::new();
    for fp in &parsed_fps {
        if !fp.all_nonzero_path {
            continue;
        }
        unit_max_mtime
            .entry((fp.pkg.as_str(), fp.unit_key.as_slice()))
            .and_modify(|cur| {
                if fp.mtime > *cur {
                    *cur = fp.mtime;
                }
            })
            .or_insert(fp.mtime);
    }

    let mut prunable_fps: Vec<&ParsedFingerprint> = Vec::new();
    let mut pruned_hashes: HashSet<String> = HashSet::new();

    for fp in &parsed_fps {
        let rule_b1 = match (fp.rustc, latest_rustc) {
            (Some(r), Some((lr, lr_mtime))) => r != lr && lr_mtime > fp.mtime,
            _ => false,
        };
        let rule_b2 = fp.all_nonzero_path
            && unit_max_mtime
                .get(&(fp.pkg.as_str(), fp.unit_key.as_slice()))
                .is_some_and(|&max_mt| max_mt > fp.mtime);

        if (rule_b1 || rule_b2) && !is_recently_modified(&fp.path, target_cutoff) {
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
                unit_hash: Some(fp.hash.clone()),
            });
        }
    }

    // 2. Correlated + orphan entries in `P/deps/`.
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
            let unit_hash = Some(hash.to_string());
            if in_pruned {
                if ft.is_file() {
                    deletes.push(PlannedDelete {
                        path,
                        kind: DeleteKind::File,
                        unit_hash,
                    });
                } else if ft.is_dir() {
                    deletes.push(PlannedDelete {
                        path,
                        kind: DeleteKind::Dir,
                        unit_hash,
                    });
                }
            } else if is_orphan && ft.is_file() {
                // Rule C: non-symlink file in `P/deps/` not in `kept_hashes` and older than cutoff.
                if meta.modified().is_ok_and(|m| m <= target_cutoff) {
                    deletes.push(PlannedDelete {
                        path,
                        kind: DeleteKind::File,
                        unit_hash,
                    });
                }
            }
        }
    }

    // 3. Correlated + orphan entries in `P/build/`.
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
            let unit_hash = Some(hash.to_string());
            if in_pruned {
                if ft.is_dir() {
                    deletes.push(PlannedDelete {
                        path,
                        kind: DeleteKind::Dir,
                        unit_hash,
                    });
                } else if ft.is_file() {
                    deletes.push(PlannedDelete {
                        path,
                        kind: DeleteKind::File,
                        unit_hash,
                    });
                }
            } else if is_orphan && ft.is_dir() && !is_recently_modified(&path, target_cutoff) {
                // Rule C: non-symlink dir in `P/build/` not in `kept_hashes` and older than cutoff.
                deletes.push(PlannedDelete {
                    path,
                    kind: DeleteKind::Dir,
                    unit_hash,
                });
            }
        }
    }

    // 4. Correlated Rule B entries in `P/examples/` (never Rule C).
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
                        unit_hash,
                    });
                } else if ft.is_dir() {
                    deletes.push(PlannedDelete {
                        path,
                        kind: DeleteKind::Dir,
                        unit_hash,
                    });
                }
            }
        }
    }

    deletes
}

fn plan_profile_gc(
    profile_dir: &Path,
    target_cutoff: SystemTime,
    idle_cutoff: SystemTime,
) -> ProfilePlan {
    let incremental_dirs = plan_rule_a_incremental(profile_dir, target_cutoff, idle_cutoff);
    let unit_deletes = plan_rules_b_and_c(profile_dir, target_cutoff);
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
    let idle_cutoff = cfg
        .now
        .checked_sub(Duration::from_secs(cfg.idle_days.saturating_mul(86_400)))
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
        let mut unit_count: usize = 0;
        let mut skipped_lock_profiles: usize = 0;
        let mut skipped_cwd_profiles: usize = 0;
        let mut error_count: usize = 0;
        let mut first_error: Option<String> = None;

        for profile_dir in profiles {
            if profile_in_use(&target_dir, &profile_dir, active_cwds) {
                skipped_cwd_profiles += 1;
                continue;
            }
            let Ok(_held_locks) = acquire_cargo_locks(&target_dir, &profile_dir) else {
                skipped_lock_profiles += 1;
                continue;
            };

            // Lock handles stay alive across both planning and the full `--apply` unlink pass.
            let plan = plan_profile_gc(&profile_dir, target_cutoff, idle_cutoff);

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

            let mut profile_pruned_units: HashSet<String> = HashSet::new();
            for item in &plan.unit_deletes {
                let (blocks, new_inodes) = measure_blocks_512(&item.path, &seen_inodes);
                if cfg.apply {
                    match delete_path_checked(&item.path, item.kind) {
                        Ok(()) => {
                            seen_inodes.extend(new_inodes);
                            target_blocks_512 = target_blocks_512.saturating_add(blocks);
                            if let Some(ref h) = item.unit_hash {
                                profile_pruned_units.insert(h.clone());
                            }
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
                    if let Some(ref h) = item.unit_hash {
                        profile_pruned_units.insert(h.clone());
                    }
                }
            }
            unit_count += profile_pruned_units.len();
        }

        let target_kb = target_blocks_512 / 2;
        let pruned_any = stale_incremental_count > 0 || unit_count > 0;
        if pruned_any {
            let mut reason = format!(
                "{stale_incremental_count} stale incremental, {unit_count} superseded/orphan units"
            );
            if skipped_lock_profiles > 0 {
                reason.push_str(&format!(
                    ", {skipped_lock_profiles} profile(s) skipped: cargo build active"
                ));
            }
            if skipped_cwd_profiles > 0 {
                reason.push_str(&format!(
                    ", {skipped_cwd_profiles} profile(s) skipped: process inside"
                ));
            }
            *freed_kb = freed_kb.saturating_add(target_kb);
            items.push(SweepItem {
                section: "target-gc",
                action: if cfg.apply { "gc" } else { "would-gc" },
                path: target_dir.display().to_string(),
                reason,
                size_kb: Some(target_kb),
            });
        } else if skipped_lock_profiles > 0 {
            items.push(SweepItem {
                section: "target-gc",
                action: "keep",
                path: target_dir.display().to_string(),
                reason: "cargo build active".to_string(),
                size_kb: None,
            });
        } else if skipped_cwd_profiles > 0 {
            items.push(SweepItem {
                section: "target-gc",
                action: "keep",
                path: target_dir.display().to_string(),
                reason: "process inside".to_string(),
                size_kb: None,
            });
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
    fn extracts_incremental_crate_prefix() {
        assert_eq!(
            incremental_crate_prefix("agb_macros-2b0vs3k1i9r3y"),
            Some("agb_macros")
        );
        assert_eq!(
            incremental_crate_prefix("my-crate-name-0m96j5iq3muqn"),
            Some("my-crate-name")
        );
        assert_eq!(incremental_crate_prefix("-hashonly"), None);
        assert_eq!(incremental_crate_prefix("nodash"), None);
    }
}
