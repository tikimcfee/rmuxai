//! Immutable, content-addressed, monotonically versioned practice snapshots
//! under `<data_dir>/practice/`.
//!
//! Layout:
//! - `<data_dir>/practice/config.json` — optional host configuration (`source`, `auto_apply`)
//! - `<data_dir>/practice/snapshots/v<N>/` — immutable copy of store files + `meta.json`
//! - `<data_dir>/practice/current` — atomic symlink to `snapshots/v<N>`

use std::collections::BTreeMap;
use std::fs;
use std::os::unix::fs::{PermissionsExt, symlink};
use std::path::{Component, Path, PathBuf};
use std::process::Command;

use anyhow::{Context, Result, bail};
use chrono::Utc;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::store::{IssueSeverity, PracticeStore};
use crate::{SCHEMA_VERSION, config_path, current_link, practice_dir, snapshots_dir};

/// Host-local practice configuration (`<data_dir>/practice/config.json`).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct HostPracticeConfig {
    /// Path to the authoritative git-backed Practice Store on the hub (empty on leaves).
    #[serde(default)]
    pub source: String,
    /// Whether synced updates automatically materialize harness configs (default false).
    #[serde(default)]
    pub auto_apply: bool,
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

/// Loads the active published or cached snapshot from `<data_dir>/practice/current`.
/// Returns `Ok(None)` when no practice snapshot has been published or synced yet.
pub fn load_active(data_dir: impl AsRef<Path>) -> Result<Option<ActivePractice>> {
    let link = current_link(&data_dir);
    let snap_dir = match fs::canonicalize(&link) {
        Ok(p) => p,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(e).with_context(|| format!("resolving {}", link.display())),
    };
    let meta_path = snap_dir.join("meta.json");
    let meta_bytes =
        fs::read(&meta_path).with_context(|| format!("reading {}", meta_path.display()))?;
    let meta: SnapshotMeta = serde_json::from_slice(&meta_bytes)
        .with_context(|| format!("parsing {}", meta_path.display()))?;
    let store = PracticeStore::load(&snap_dir)?;
    Ok(Some(ActivePractice {
        meta,
        store,
        snapshot_dir: snap_dir,
    }))
}

/// Reads only the active snapshot metadata (cheap hot path for `list`/`fleet`).
pub fn load_active_meta(data_dir: impl AsRef<Path>) -> Option<SnapshotMeta> {
    let snap_dir = fs::canonicalize(current_link(data_dir)).ok()?;
    let bytes = fs::read(snap_dir.join("meta.json")).ok()?;
    serde_json::from_slice(&bytes).ok()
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

    let files = collect_store_files(source_dir)?;
    let content_sha256 = compute_bundle_sha256(&files);
    let total_bytes: usize = files.values().map(Vec::len).sum();
    let git_rev = git_head_short(source_dir).unwrap_or_default();

    let prev = load_active_meta(data_dir);
    if !force
        && let Some(ref prev_meta) = prev
        && prev_meta.store_id == store.manifest.store_id
        && prev_meta.content_sha256 == content_sha256
    {
        let snap_dir = fs::canonicalize(current_link(data_dir)).unwrap_or_else(|_| {
            snapshots_dir(data_dir).join(format!("v{}", prev_meta.practice_ver))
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
    let snap_dir = install_bundle(data_dir, &bundle)?;
    Ok(PublishOutcome {
        meta,
        changed: true,
        snapshot_dir: snap_dir.display().to_string(),
    })
}

/// Installs an immutable snapshot bundle into `<data_dir>/practice/snapshots/v<N>/`
/// after verifying monotonic `practice_ver` and SHA-256 integrity, then swaps
/// the `current` symlink atomically.
pub fn install_bundle(data_dir: impl AsRef<Path>, bundle: &SnapshotBundle) -> Result<PathBuf> {
    let data_dir = data_dir.as_ref();
    if bundle.meta.schema_version != SCHEMA_VERSION {
        bail!(
            "unsupported bundle schema_version {} (expected {SCHEMA_VERSION})",
            bundle.meta.schema_version
        );
    }
    if bundle.meta.practice_ver == 0 {
        bail!("bundle practice_ver must be >= 1");
    }
    for rel in bundle.files.keys() {
        validate_bundle_rel_path(rel)?;
    }
    let got_sha = compute_bundle_sha256(&bundle.files);
    if got_sha != bundle.meta.content_sha256 {
        bail!(
            "bundle content_sha256 mismatch: expected {}, computed {got_sha}",
            bundle.meta.content_sha256
        );
    }

    if let Some(prev) = load_active_meta(data_dir)
        && prev.store_id == bundle.meta.store_id
        && bundle.meta.practice_ver < prev.practice_ver
    {
        bail!(
            "refusing non-monotonic practice downgrade: active v{}, incoming v{}",
            prev.practice_ver,
            bundle.meta.practice_ver
        );
    }

    let pdir = practice_dir(data_dir);
    let sdir = snapshots_dir(data_dir);
    fs::create_dir_all(&sdir).with_context(|| format!("creating {}", sdir.display()))?;
    let _ = fs::set_permissions(&pdir, fs::Permissions::from_mode(0o700));

    let final_dir = sdir.join(format!("v{}", bundle.meta.practice_ver));
    if !final_dir.exists() {
        let tmp_dir = sdir.join(format!(
            ".v{}.tmp.{}",
            bundle.meta.practice_ver,
            std::process::id()
        ));
        if tmp_dir.exists() {
            let _ = fs::remove_dir_all(&tmp_dir);
        }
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
        fs::rename(&tmp_dir, &final_dir).with_context(|| {
            format!(
                "installing snapshot {} -> {}",
                tmp_dir.display(),
                final_dir.display()
            )
        })?;
    }

    // Atomic symlink swap for `current` -> `snapshots/v<N>`.
    let rel_target = PathBuf::from("snapshots").join(format!("v{}", bundle.meta.practice_ver));
    let tmp_link = pdir.join(format!(".current.tmp.{}", std::process::id()));
    let _ = fs::remove_file(&tmp_link);
    symlink(&rel_target, &tmp_link)
        .with_context(|| format!("creating temp symlink {}", tmp_link.display()))?;
    let link_dst = current_link(data_dir);
    fs::rename(&tmp_link, &link_dst)
        .with_context(|| format!("swapping symlink {}", link_dst.display()))?;

    Ok(final_dir)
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
    walk_store_files(root, root, &mut out)?;
    Ok(out)
}

fn walk_store_files(root: &Path, dir: &Path, out: &mut BTreeMap<String, Vec<u8>>) -> Result<()> {
    let mut entries: Vec<_> = fs::read_dir(dir)
        .with_context(|| format!("reading {}", dir.display()))?
        .filter_map(|e| e.ok())
        .collect();
    entries.sort_by_key(|e| e.file_name());

    for entry in entries {
        let name = entry.file_name();
        let name_str = name.to_string_lossy();
        if name_str == ".git"
            || name_str == ".DS_Store"
            || name_str == "meta.json"
            || name_str.starts_with('.')
        {
            continue;
        }
        let path = entry.path();
        let meta = fs::symlink_metadata(&path)?;
        if meta.is_dir() {
            walk_store_files(root, &path, out)?;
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
                && let Some(num) = name.strip_prefix('v')
                && let Ok(v) = num.parse::<u64>()
            {
                max_ver = max_ver.max(v);
            }
        }
    }
    Ok(max_ver + 1)
}

fn git_head_short(dir: &Path) -> Option<String> {
    let out = Command::new("git")
        .args(["-C", &dir.to_string_lossy(), "rev-parse", "--short", "HEAD"])
        .output()
        .ok()?;
    if !out.status.success() {
        return None;
    }
    let s = String::from_utf8_lossy(&out.stdout).trim().to_string();
    (!s.is_empty()).then_some(s)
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
