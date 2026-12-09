//! Central practice store: schema, validation, monotonic snapshots,
//! multi-harness rendering, git-safe materialization, CLI version probing,
//! and unified `PreToolUse` shell guardrails (`stop-by-pid`).
//!
//! Single-authority model:
//! - Desired practice lives in one git-backed store directory and is published
//!   into immutable, content-addressed snapshots under `<data_dir>/practice/`.
//! - Harness files (`~/.claude/*`, `~/.gemini/config/plugins/*`, etc.) are
//!   deterministically rendered downstream views tracked by `applied.json`.
//! - All `PreToolUse` shell guardrails evaluate through [`guard`] for every
//!   hook-capable harness.

pub mod cli_ver;
pub mod frontmatter;
pub mod guard;
pub mod materialize;
pub mod render;
pub mod repo_id;
pub mod snapshot;
pub mod store;
pub mod view;

use std::path::{Path, PathBuf};

/// Current practice store & snapshot schema version.
pub const SCHEMA_VERSION: u32 = 1;

/// Default hard cap for rendered always-on rules per host (leaves safe
/// headroom below harnesses with a 24 KB per-file truncation cutoff).
pub const DEFAULT_MAX_ALWAYS_ON_BYTES: usize = 20_000;

/// Default hard cap for a repository's committed `AGENTS.md`.
pub const DEFAULT_MAX_REPO_AGENTS_MD_BYTES: usize = 20_000;

/// Root directory for practice state inside rmuxai's data directory.
pub fn practice_dir(data_dir: impl AsRef<Path>) -> PathBuf {
    data_dir.as_ref().join("practice")
}

/// Directory holding immutable published or cached snapshots (`v1`, `v2`, ...).
pub fn snapshots_dir(data_dir: impl AsRef<Path>) -> PathBuf {
    practice_dir(data_dir).join("snapshots")
}

/// Atomic symlink pointing to the active snapshot directory (`snapshots/vN`).
pub fn current_link(data_dir: impl AsRef<Path>) -> PathBuf {
    practice_dir(data_dir).join("current")
}

/// Host practice configuration (`{"source": "...", "auto_apply": false}`).
pub fn config_path(data_dir: impl AsRef<Path>) -> PathBuf {
    practice_dir(data_dir).join("config.json")
}

/// Manifest of files, symlinks, and git excludes currently managed on this host.
pub fn applied_manifest_path(data_dir: impl AsRef<Path>) -> PathBuf {
    practice_dir(data_dir).join("applied.json")
}

/// Directory for rendered standalone files (e.g. aider conventions).
pub fn rendered_dir(data_dir: impl AsRef<Path>) -> PathBuf {
    practice_dir(data_dir).join("rendered")
}

/// Directory storing pre-adoption backups created by `agent practice apply --adopt-existing`.
pub fn backups_dir(data_dir: impl AsRef<Path>) -> PathBuf {
    practice_dir(data_dir).join("backups")
}

/// Advisory lock file serializing concurrent `publish` / `install_bundle` calls.
pub fn lock_path(data_dir: impl AsRef<Path>) -> PathBuf {
    practice_dir(data_dir).join(".lock")
}

/// Returns true iff `s` is a safe single-segment identifier suitable for
/// filenames and store/rule/skill/role/profile/plugin names:
/// 1..=64 ASCII bytes, starting with `[A-Za-z0-9]`, containing only
/// `[A-Za-z0-9._-]`, and never containing `".."`.
pub fn is_safe_ident(s: &str) -> bool {
    !s.is_empty()
        && s.len() <= 64
        && s.as_bytes()[0].is_ascii_alphanumeric()
        && s.bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
        && !s.contains("..")
}

/// Validates that `rel` is a safe relative path confined strictly inside a store
/// root (no leading `/` or `~`, no `\`, no `\0`, and only `Component::Normal`).
pub fn validate_store_rel_path(label: &str, rel: &str) -> anyhow::Result<()> {
    if rel.is_empty()
        || rel.starts_with('/')
        || rel.starts_with('~')
        || rel.contains('\\')
        || rel.contains('\0')
    {
        anyhow::bail!("invalid {label} path {rel:?}: must be a relative path inside the store");
    }
    let mut count = 0usize;
    for comp in Path::new(rel).components() {
        match comp {
            std::path::Component::Normal(_) => count += 1,
            _ => {
                anyhow::bail!(
                    "invalid {label} path {rel:?}: path traversal and non-normal components are forbidden"
                );
            }
        }
    }
    if count == 0 {
        anyhow::bail!("invalid {label} path {rel:?}: path must not be empty");
    }
    Ok(())
}

/// Expands a leading `~` or `~/` against `home`.
pub fn expand_home(path: &str, home: &Path) -> PathBuf {
    if path == "~" {
        return home.to_path_buf();
    }
    if let Some(rest) = path.strip_prefix("~/") {
        return home.join(rest);
    }
    PathBuf::from(path)
}
