//! Immutable, content-addressed, monotonically versioned practice snapshots
//! under `<data_dir>/practice/`.
//!
//! Layout:
//! - `<data_dir>/practice/config.json` — optional host configuration (`source`, `auto_apply`)
//! - `<data_dir>/practice/snapshots/v<N>/` — immutable copy of store files + `meta.json`
//! - `<data_dir>/practice/current` — atomic symlink to `snapshots/v<N>`

use std::collections::{BTreeMap, BTreeSet};
use std::fs::{self, File};
use std::os::fd::AsRawFd;
use std::os::unix::fs::{PermissionsExt, symlink};
use std::path::{Component, Path, PathBuf};

use anyhow::{Context, Result, bail};
use chrono::Utc;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::store::{HookPoliciesFile, IssueSeverity, PracticeManifest, PracticeStore};
use crate::{
    SCHEMA_VERSION, config_path, current_link, is_safe_ident, lock_path, practice_dir,
    snapshots_dir, validate_store_rel_path,
};

/// Host-local practice configuration (`<data_dir>/practice/config.json`).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct HostPracticeConfig {
    /// Path to the authoritative git-backed Practice Store on the store host (empty on leaves).
    #[serde(default)]
    pub source: String,
    /// Optional host name that owns the authoritative practice store when the
    /// task store and practice store live on different hosts (empty means local
    /// when `source` is set).
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub store_host: String,
    /// Optional display name for CHANGELOG stubs and git commits on this host
    /// (overrides store repo `git config user.name` when non-empty).
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub author_name: String,
}

pub(crate) struct PracticeLock(File);

impl PracticeLock {
    pub(crate) fn acquire(data_dir: &Path) -> Result<Self> {
        let pdir = practice_dir(data_dir);
        fs::create_dir_all(&pdir).with_context(|| format!("creating {}", pdir.display()))?;
        let _ = fs::set_permissions(&pdir, fs::Permissions::from_mode(0o700));
        let lpath = lock_path(data_dir);
        let file = fs::OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(&lpath)
            .with_context(|| format!("opening {}", lpath.display()))?;
        let _ = fs::set_permissions(&lpath, fs::Permissions::from_mode(0o600));
        // SAFETY: `file` owns a valid open fd; LOCK_EX blocks until acquired.
        let rc = unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX) };
        if rc != 0 {
            return Err(std::io::Error::last_os_error())
                .with_context(|| format!("locking {}", lpath.display()));
        }
        Ok(Self(file))
    }
}

impl Drop for PracticeLock {
    fn drop(&mut self) {
        // SAFETY: `self.0` is an open fd locked by this guard.
        unsafe {
            libc::flock(self.0.as_raw_fd(), libc::LOCK_UN);
        }
    }
}

/// Metadata written atomically to `snapshots/v<N>/meta.json`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct SnapshotMeta {
    pub schema_version: u32,
    pub store_id: String,
    pub practice_ver: u64,
    pub content_sha256: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub git_rev: String,
    pub published_at: String,
    pub file_count: usize,
    pub total_bytes: usize,
}

impl SnapshotMeta {
    /// Short 12-hex content digest prefix for watermarks and status lines.
    pub fn short_sha(&self) -> &str {
        let n = self.content_sha256.len().min(12);
        &self.content_sha256[..n]
    }
}

/// Self-contained immutable snapshot bundle (used for publishing and future bus sync).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SnapshotBundle {
    pub meta: SnapshotMeta,
    pub files: BTreeMap<String, Vec<u8>>,
}

/// Active practice snapshot currently pointed to by `<data_dir>/practice/current`.
#[derive(Debug, Clone)]
pub struct ActivePractice {
    pub meta: SnapshotMeta,
    pub store: PracticeStore,
    pub snapshot_dir: PathBuf,
}

/// Outcome of [`publish`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PublishOutcome {
    pub meta: SnapshotMeta,
    pub changed: bool,
    pub snapshot_dir: String,
}

/// Reads `<data_dir>/practice/config.json`, returning defaults if absent.
pub fn load_host_config(data_dir: impl AsRef<Path>) -> Result<HostPracticeConfig> {
    let path = config_path(data_dir);
    match fs::read(&path) {
        Ok(bytes) => {
            serde_json::from_slice(&bytes).with_context(|| format!("parsing {}", path.display()))
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(HostPracticeConfig::default()),
        Err(e) => Err(e).with_context(|| format!("reading {}", path.display())),
    }
}

/// Writes `<data_dir>/practice/config.json` atomically (`0o600`).
pub fn save_host_config(data_dir: impl AsRef<Path>, cfg: &HostPracticeConfig) -> Result<()> {
    let pdir = practice_dir(&data_dir);
    fs::create_dir_all(&pdir).with_context(|| format!("creating {}", pdir.display()))?;
    let _ = fs::set_permissions(&pdir, fs::Permissions::from_mode(0o700));
    let bytes = serde_json::to_vec_pretty(cfg)?;
    write_file_atomic(&config_path(&data_dir), &bytes, 0o600)
}

fn load_snapshot_dir(snap_dir: PathBuf) -> Result<ActivePractice> {
    let meta_path = snap_dir.join("meta.json");
    let meta_bytes =
        fs::read(&meta_path).with_context(|| format!("reading {}", meta_path.display()))?;
    let meta: SnapshotMeta = serde_json::from_slice(&meta_bytes)
        .with_context(|| format!("parsing {}", meta_path.display()))?;
    let store = PracticeStore::load(&snap_dir)?;
    Ok(ActivePractice {
        meta,
        store,
        snapshot_dir: snap_dir,
    })
}

/// Loads the active published or cached snapshot from `<data_dir>/practice/current`.
/// Returns `Ok(None)` when no practice snapshot has been published or synced yet.
pub fn load_active(data_dir: impl AsRef<Path>) -> Result<Option<ActivePractice>> {
    let link = current_link(&data_dir);
    let snap_dir = match fs::canonicalize(&link) {
        Ok(p) => p,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(e).with_context(|| format!("resolving {}", link.display())),
    };
    load_snapshot_dir(snap_dir).map(Some)
}

/// Loads a specific immutable snapshot version (`<data_dir>/practice/snapshots/v<ver>-<sha>`)
/// if present on disk. When `content_sha256` is non-empty, looks up the exact
/// content-addressed directory and verifies its full digest; otherwise scans
/// `snapshots/` for a directory matching `practice_ver == ver` (and `store_id`
/// when non-empty). Returns `Ok(None)` when `ver == 0` or no matching snapshot
/// exists on disk.
pub fn load_snapshot_version(
    data_dir: impl AsRef<Path>,
    ver: u64,
    content_sha256: &str,
    store_id: &str,
) -> Result<Option<ActivePractice>> {
    if ver == 0 {
        return Ok(None);
    }
    let sdir = snapshots_dir(&data_dir);
    let short_sha: String = content_sha256.chars().take(12).collect();
    let exact = sdir.join(snapshot_dir_name(ver, &short_sha));
    let candidate = match fs::canonicalize(&exact) {
        Ok(p) => Some(p),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            if !content_sha256.is_empty() {
                None
            } else {
                let prefix = format!("v{ver}-");
                let exact_name = format!("v{ver}");
                let mut found = None;
                if let Ok(rd) = fs::read_dir(&sdir) {
                    let mut dirs: Vec<PathBuf> = rd
                        .flatten()
                        .filter_map(|entry| {
                            let name = entry.file_name();
                            let name_s = name.to_string_lossy();
                            ((name_s == exact_name || name_s.starts_with(&prefix))
                                && entry.path().is_dir())
                            .then(|| entry.path())
                        })
                        .collect();
                    dirs.sort();
                    for dir in dirs {
                        if let Ok(canon) = fs::canonicalize(&dir)
                            && let Ok(meta_bytes) = fs::read(canon.join("meta.json"))
                            && let Ok(meta) = serde_json::from_slice::<SnapshotMeta>(&meta_bytes)
                            && meta.practice_ver == ver
                            && (store_id.is_empty() || meta.store_id == store_id)
                        {
                            found = Some(canon);
                            break;
                        }
                    }
                }
                found
            }
        }
        Err(e) => return Err(e).with_context(|| format!("resolving {}", exact.display())),
    };
    let Some(snap_dir) = candidate else {
        return Ok(None);
    };
    let snap = load_snapshot_dir(snap_dir)?;
    if snap.meta.practice_ver != ver {
        bail!(
            "practice snapshot {} records practice_ver v{}, expected v{ver}",
            snap.snapshot_dir.display(),
            snap.meta.practice_ver
        );
    }
    if !content_sha256.is_empty() && snap.meta.content_sha256 != content_sha256 {
        bail!(
            "practice snapshot {} sha {} does not match applied sha {}",
            snap.snapshot_dir.display(),
            snap.meta.content_sha256,
            content_sha256
        );
    }
    Ok(Some(snap))
}

/// Reads only the active snapshot metadata (cheap hot path for `list`/`fleet`).
pub fn load_active_meta(data_dir: impl AsRef<Path>) -> Option<SnapshotMeta> {
    let snap_dir = fs::canonicalize(current_link(data_dir)).ok()?;
    let bytes = fs::read(snap_dir.join("meta.json")).ok()?;
    serde_json::from_slice(&bytes).ok()
}

/// Fast path for `PreToolUse` guardrails: reads only `practice.toml` (for
/// `defaults.hooks_policy`) and `hooks/policies.toml` without parsing the rest
/// of the store. Returns `Ok(None)` if no snapshot is active; returns `Err`
/// if an active snapshot exists but is corrupt.
pub fn load_active_hooks(data_dir: impl AsRef<Path>) -> Result<Option<HookPoliciesFile>> {
    let link = current_link(&data_dir);
    let snap_dir = match fs::canonicalize(&link) {
        Ok(p) => p,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(e).with_context(|| format!("resolving {}", link.display())),
    };
    let manifest_path = snap_dir.join("practice.toml");
    let manifest_text = fs::read_to_string(&manifest_path)
        .with_context(|| format!("reading {}", manifest_path.display()))?;
    let manifest: PracticeManifest = toml::from_str(&manifest_text)
        .with_context(|| format!("parsing {}", manifest_path.display()))?;
    validate_store_rel_path("defaults.hooks_policy", &manifest.defaults.hooks_policy)?;
    let hooks_path = snap_dir.join(&manifest.defaults.hooks_policy);
    if !hooks_path.is_file() {
        return Ok(Some(HookPoliciesFile::default()));
    }
    let hooks_text = fs::read_to_string(&hooks_path)
        .with_context(|| format!("reading {}", hooks_path.display()))?;
    let parsed: HookPoliciesFile =
        toml::from_str(&hooks_text).with_context(|| format!("parsing {}", hooks_path.display()))?;
    Ok(Some(parsed))
}

/// Maximum total raw file bytes in a single practice snapshot (matches the bus
/// wire limit `MAX_PRACTICE_BUNDLE_BYTES` so publish fails early instead of on
/// every leaf sync).
pub const MAX_SNAPSHOT_BYTES: usize = 4 << 20;

/// Result of [`install_bundle_with_options`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InstallOutcome {
    pub snapshot_dir: PathBuf,
    pub changed: bool,
}

/// Validates `source_dir`, computes a deterministic content hash, bumps
/// `practice_ver` monotonically (unless unchanged and `!force`), writes an
/// immutable snapshot under `<data_dir>/practice/snapshots/v<N>/`, and
/// atomically updates `<data_dir>/practice/current`.
pub fn publish(
    source_dir: impl AsRef<Path>,
    data_dir: impl AsRef<Path>,
    force: bool,
) -> Result<PublishOutcome> {
    let source_dir = source_dir.as_ref();
    let data_dir = data_dir.as_ref();

    let store = PracticeStore::load(source_dir)?;
    let issues = store.validate();
    let errors: Vec<_> = issues
        .iter()
        .filter(|i| i.severity == IssueSeverity::Error)
        .collect();
    if !errors.is_empty() {
        let mut msg = format!(
            "cannot publish {}: {} validation error(s):",
            source_dir.display(),
            errors.len()
        );
        for err in errors {
            msg.push_str(&format!("\n  - {}: {}", err.path, err.message));
        }
        bail!("{msg}");
    }

    let _lock = PracticeLock::acquire(data_dir)?;

    let files = collect_store_files(source_dir)?;
    let content_sha256 = compute_bundle_sha256(&files);
    let total_bytes: usize = files.values().map(Vec::len).sum();
    if total_bytes > MAX_SNAPSHOT_BYTES {
        bail!(
            "cannot publish {}: total file bytes ({total_bytes} B) exceed {MAX_SNAPSHOT_BYTES} B fleet sync limit",
            source_dir.display()
        );
    }
    let git_rev = git_head_short(source_dir)?;

    let prev = load_active_meta(data_dir);
    if !force
        && let Some(ref prev_meta) = prev
        && prev_meta.store_id == store.manifest.store_id
        && prev_meta.content_sha256 == content_sha256
    {
        let snap_dir = fs::canonicalize(current_link(data_dir)).unwrap_or_else(|_| {
            snapshots_dir(data_dir).join(snapshot_dir_name(
                prev_meta.practice_ver,
                prev_meta.short_sha(),
            ))
        });
        return Ok(PublishOutcome {
            meta: prev_meta.clone(),
            changed: false,
            snapshot_dir: snap_dir.display().to_string(),
        });
    }

    let next_ver = next_snapshot_ver(data_dir, prev.as_ref())?;
    let meta = SnapshotMeta {
        schema_version: SCHEMA_VERSION,
        store_id: store.manifest.store_id.clone(),
        practice_ver: next_ver,
        content_sha256,
        git_rev,
        published_at: Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Secs, true),
        file_count: files.len(),
        total_bytes,
    };
    let bundle = SnapshotBundle {
        meta: meta.clone(),
        files,
    };
    let installed = install_bundle_locked(data_dir, &bundle, true)?;
    Ok(PublishOutcome {
        meta,
        changed: true,
        snapshot_dir: installed.snapshot_dir.display().to_string(),
    })
}

/// Installs an immutable snapshot bundle into `<data_dir>/practice/snapshots/`
/// after verifying store identity, monotonic `practice_ver`, SHA-256 integrity,
/// and store validation, then swaps the `current` symlink atomically.
pub fn install_bundle(data_dir: impl AsRef<Path>, bundle: &SnapshotBundle) -> Result<PathBuf> {
    Ok(install_bundle_with_options(data_dir, bundle, false)?.snapshot_dir)
}

/// Like [`install_bundle`], returning whether the active snapshot changed and
/// allowing an explicit `store_id` switch only when `allow_store_switch` is
/// `true`.
pub fn install_bundle_with_options(
    data_dir: impl AsRef<Path>,
    bundle: &SnapshotBundle,
    allow_store_switch: bool,
) -> Result<InstallOutcome> {
    // Run stateless preflight checks before touching `<data_dir>/practice` or
    // acquiring `.lock`, so a rejected first sync leaves zero files behind.
    preflight_bundle(bundle)?;
    let data_dir = data_dir.as_ref();
    let _lock = PracticeLock::acquire(data_dir)?;
    install_bundle_locked(data_dir, bundle, allow_store_switch)
}

fn snapshot_dir_name(practice_ver: u64, short_sha: &str) -> String {
    if short_sha.is_empty() {
        format!("v{practice_ver}")
    } else {
        format!("v{practice_ver}-{short_sha}")
    }
}

fn preflight_bundle(bundle: &SnapshotBundle) -> Result<()> {
    if bundle.meta.schema_version != SCHEMA_VERSION {
        bail!(
            "unsupported bundle schema_version {} (expected {SCHEMA_VERSION})",
            bundle.meta.schema_version
        );
    }
    if !is_safe_ident(&bundle.meta.store_id) {
        bail!("invalid bundle store_id {:?}", bundle.meta.store_id);
    }
    if bundle.meta.practice_ver == 0 {
        bail!("bundle practice_ver must be >= 1");
    }
    let mut total_bytes = 0usize;
    for (rel, bytes) in &bundle.files {
        validate_bundle_rel_path(rel)?;
        if rel == "meta.json" {
            bail!("bundle must not contain top-level meta.json");
        }
        total_bytes = total_bytes.saturating_add(bytes.len());
        if total_bytes > MAX_SNAPSHOT_BYTES {
            bail!("bundle total file bytes ({total_bytes} B) exceed {MAX_SNAPSHOT_BYTES} B limit");
        }
    }
    let got_sha = compute_bundle_sha256(&bundle.files);
    if got_sha != bundle.meta.content_sha256 {
        bail!(
            "bundle content_sha256 mismatch: expected {}, computed {got_sha}",
            bundle.meta.content_sha256
        );
    }
    Ok(())
}

fn install_bundle_locked(
    data_dir: &Path,
    bundle: &SnapshotBundle,
    allow_store_switch: bool,
) -> Result<InstallOutcome> {
    preflight_bundle(bundle)?;

    if let Some(prev) = load_active_meta(data_dir) {
        if prev.store_id != bundle.meta.store_id {
            if !allow_store_switch {
                bail!(
                    "refusing practice store switch from {:?} (v{}) to {:?} (v{}): pass --switch-store to switch explicitly",
                    prev.store_id,
                    prev.practice_ver,
                    bundle.meta.store_id,
                    bundle.meta.practice_ver
                );
            }
        } else {
            if bundle.meta.practice_ver < prev.practice_ver {
                bail!(
                    "refusing non-monotonic practice downgrade: active v{}, incoming v{}",
                    prev.practice_ver,
                    bundle.meta.practice_ver
                );
            }
            if bundle.meta.practice_ver == prev.practice_ver {
                if bundle.meta.content_sha256 != prev.content_sha256 {
                    bail!(
                        "refusing conflicting practice bundle at v{}: active sha {}, incoming sha {}",
                        prev.practice_ver,
                        prev.short_sha(),
                        bundle.meta.short_sha()
                    );
                }
                let active_dir = fs::canonicalize(current_link(data_dir)).unwrap_or_else(|_| {
                    snapshots_dir(data_dir)
                        .join(snapshot_dir_name(prev.practice_ver, prev.short_sha()))
                });
                return Ok(InstallOutcome {
                    snapshot_dir: active_dir,
                    changed: false,
                });
            }
        }
    }

    let pdir = practice_dir(data_dir);
    let sdir = snapshots_dir(data_dir);
    fs::create_dir_all(&sdir).with_context(|| format!("creating {}", sdir.display()))?;
    let _ = fs::set_permissions(&pdir, fs::Permissions::from_mode(0o700));

    let dir_name = snapshot_dir_name(bundle.meta.practice_ver, bundle.meta.short_sha());
    let final_dir = sdir.join(&dir_name);
    if final_dir.exists() {
        let existing_bytes = fs::read(final_dir.join("meta.json"))
            .with_context(|| format!("reading existing snapshot {}", final_dir.display()))?;
        let existing: SnapshotMeta = serde_json::from_slice(&existing_bytes)
            .with_context(|| format!("parsing existing snapshot {}", final_dir.display()))?;
        if existing.store_id != bundle.meta.store_id
            || existing.practice_ver != bundle.meta.practice_ver
            || existing.content_sha256 != bundle.meta.content_sha256
        {
            bail!(
                "snapshot directory {} belongs to {} v{} ({}), cannot overwrite with {} v{} ({})",
                final_dir.display(),
                existing.store_id,
                existing.practice_ver,
                existing.short_sha(),
                bundle.meta.store_id,
                bundle.meta.practice_ver,
                bundle.meta.short_sha()
            );
        }
    } else {
        let tmp_dir = sdir.join(format!(".{dir_name}.tmp.{}", std::process::id()));
        if tmp_dir.exists() {
            let _ = fs::remove_dir_all(&tmp_dir);
        }
        let stage_res: Result<()> = (|| {
            fs::create_dir_all(&tmp_dir)?;
            for (rel, bytes) in &bundle.files {
                let dst = tmp_dir.join(rel);
                if let Some(parent) = dst.parent() {
                    fs::create_dir_all(parent)?;
                }
                fs::write(&dst, bytes).with_context(|| format!("writing {}", dst.display()))?;
            }
            let meta_bytes = serde_json::to_vec_pretty(&bundle.meta)?;
            fs::write(tmp_dir.join("meta.json"), meta_bytes)?;

            // Validate the staged store before activating so malformed or unsafe
            // remote bundles can never become active on a leaf.
            let st = PracticeStore::load(&tmp_dir)?;
            let errs: Vec<_> = st
                .validate()
                .into_iter()
                .filter(|i| i.severity == IssueSeverity::Error)
                .collect();
            if !errs.is_empty() {
                let detail: Vec<String> = errs
                    .iter()
                    .map(|e| format!("{}: {}", e.path, e.message))
                    .collect();
                bail!("incoming bundle failed validation: {}", detail.join("; "));
            }
            Ok(())
        })();
        if let Err(e) = stage_res {
            let _ = fs::remove_dir_all(&tmp_dir);
            return Err(e);
        }

        if let Err(e) = fs::rename(&tmp_dir, &final_dir) {
            let _ = fs::remove_dir_all(&tmp_dir);
            return Err(e).with_context(|| {
                format!(
                    "installing snapshot {} -> {}",
                    tmp_dir.display(),
                    final_dir.display()
                )
            });
        }
    }

    // Atomic symlink swap for `current` -> `snapshots/v<N>-<short_sha>`.
    let rel_target = PathBuf::from("snapshots").join(&dir_name);
    let tmp_link = pdir.join(format!(".current.tmp.{}", std::process::id()));
    let _ = fs::remove_file(&tmp_link);
    symlink(&rel_target, &tmp_link)
        .with_context(|| format!("creating temp symlink {}", tmp_link.display()))?;
    let link_dst = current_link(data_dir);
    fs::rename(&tmp_link, &link_dst)
        .with_context(|| format!("swapping symlink {}", link_dst.display()))?;

    Ok(InstallOutcome {
        snapshot_dir: final_dir,
        changed: true,
    })
}

/// Loads the complete [`SnapshotBundle`] from the active snapshot directory.
pub fn export_active_bundle(data_dir: impl AsRef<Path>) -> Result<Option<SnapshotBundle>> {
    let Some(active) = load_active(data_dir)? else {
        return Ok(None);
    };
    let mut files = collect_store_files(&active.snapshot_dir)?;
    files.remove("meta.json");
    Ok(Some(SnapshotBundle {
        meta: active.meta,
        files,
    }))
}

/// Deterministic SHA-256 over sorted `(rel_path, content)` entries.
pub fn compute_bundle_sha256(files: &BTreeMap<String, Vec<u8>>) -> String {
    let mut hasher = Sha256::new();
    for (rel, bytes) in files {
        hasher.update(rel.as_bytes());
        hasher.update([0u8]);
        hasher.update((bytes.len() as u64).to_le_bytes());
        hasher.update(bytes);
        hasher.update([0u8]);
    }
    let digest = hasher.finalize();
    let mut hex = String::with_capacity(64);
    for b in digest {
        use std::fmt::Write as _;
        let _ = write!(&mut hex, "{b:02x}");
    }
    hex
}

fn collect_store_files(root: &Path) -> Result<BTreeMap<String, Vec<u8>>> {
    let mut out = BTreeMap::new();
    let mut visited_dirs = BTreeSet::new();
    if let Ok(canon) = fs::canonicalize(root) {
        visited_dirs.insert(canon);
    }
    walk_store_files(root, root, &mut visited_dirs, &mut out)?;
    Ok(out)
}

fn walk_store_files(
    root: &Path,
    dir: &Path,
    visited_dirs: &mut BTreeSet<PathBuf>,
    out: &mut BTreeMap<String, Vec<u8>>,
) -> Result<()> {
    let mut entries: Vec<_> = fs::read_dir(dir)
        .with_context(|| format!("reading {}", dir.display()))?
        .filter_map(|e| e.ok())
        .collect();
    entries.sort_by_key(|e| e.file_name());

    let at_root = dir == root;
    for entry in entries {
        let name = entry.file_name();
        let name_str = name.to_string_lossy();
        if name_str == ".git"
            || name_str == ".DS_Store"
            || (at_root && name_str == "meta.json")
            || name_str.starts_with('.')
        {
            continue;
        }
        let path = entry.path();
        let Ok(meta) = fs::metadata(&path) else {
            continue;
        };
        if meta.is_dir() {
            if let Ok(canon) = fs::canonicalize(&path)
                && !visited_dirs.insert(canon)
            {
                continue;
            }
            walk_store_files(root, &path, visited_dirs, out)?;
        } else if meta.is_file() {
            let rel = path
                .strip_prefix(root)
                .unwrap_or(&path)
                .to_string_lossy()
                .replace('\\', "/");
            let bytes = fs::read(&path).with_context(|| format!("reading {}", path.display()))?;
            out.insert(rel, bytes);
        }
    }
    Ok(())
}

fn validate_bundle_rel_path(rel: &str) -> Result<()> {
    if rel.is_empty() || rel.starts_with('/') || rel.contains('\0') {
        bail!("invalid bundle path {rel:?}");
    }
    for comp in Path::new(rel).components() {
        match comp {
            Component::Normal(_) => {}
            _ => bail!("invalid bundle path component in {rel:?}"),
        }
    }
    Ok(())
}

fn next_snapshot_ver(data_dir: &Path, prev: Option<&SnapshotMeta>) -> Result<u64> {
    let mut max_ver = prev.map_or(0, |m| m.practice_ver);
    let sdir = snapshots_dir(data_dir);
    if let Ok(rd) = fs::read_dir(&sdir) {
        for entry in rd.flatten() {
            if let Some(name) = entry.file_name().to_str()
                && let Some(rest) = name.strip_prefix('v')
            {
                let num = rest.split('-').next().unwrap_or(rest);
                if let Ok(v) = num.parse::<u64>() {
                    max_ver = max_ver.max(v);
                }
            }
        }
    }
    Ok(max_ver + 1)
}

fn git_head_short(dir: &Path) -> Result<String> {
    let Some(src) = agent_source::GitSource::open_if_present(dir)
        .with_context(|| format!("opening git practice store at {}", dir.display()))?
    else {
        return Ok(String::new());
    };
    let Some(head_full) = src
        .head()
        .with_context(|| format!("reading HEAD revision of {}", dir.display()))?
    else {
        // Unborn HEAD (fresh `git init` with no commits yet).
        return Ok(String::new());
    };
    let mut short = src
        .short_revision(&head_full)
        .with_context(|| format!("abbreviating HEAD revision of {}", dir.display()))?
        .ok_or_else(|| {
            anyhow::anyhow!(
                "HEAD revision {head_full} could not be abbreviated in {}",
                dir.display()
            )
        })?;
    let status = src
        .status_porcelain()
        .with_context(|| format!("checking working-tree status of {}", dir.display()))?;
    if !status.is_empty() {
        short.push_str("-dirty");
    }
    Ok(short)
}

pub(crate) fn write_file_atomic(path: &Path, bytes: &[u8], mode: u32) -> Result<()> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent).with_context(|| format!("creating {}", parent.display()))?;
    }
    let fname = path.file_name().and_then(|s| s.to_str()).unwrap_or("tmp");
    let tmp = path.with_file_name(format!(".{fname}.tmp.{}", std::process::id()));
    fs::write(&tmp, bytes).with_context(|| format!("writing {}", tmp.display()))?;
    let _ = fs::set_permissions(&tmp, fs::Permissions::from_mode(mode));
    fs::rename(&tmp, path)
        .with_context(|| format!("replacing {} -> {}", tmp.display(), path.display()))
}
