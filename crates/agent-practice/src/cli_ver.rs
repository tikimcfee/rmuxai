//! Fast, zero-timer installed CLI version probe for harness staleness checks.
//!
//! Avoids spawning `--version` subprocesses on every `agent list` / `agent fleet`
//! call:
//! 1. Resolves the harness binary on `PATH` and canonicalizes symlinks.
//! 2. When the canonical path encodes the version (e.g.
//!    `.../claude/versions/2.1.337`), extracts it in pure `stat` + `readlink`.
//! 3. Otherwise caches `<binary> --version` in `<data_dir>/practice/cli-versions.json`
//!    keyed by `(canonical_path, mtime_secs, byte_len)` so upgrades invalidate
//!    immediately on the next read without any background polling.

use std::collections::BTreeMap;
use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::UNIX_EPOCH;

use serde::{Deserialize, Serialize};

use crate::practice_dir;
use crate::snapshot::write_file_atomic;

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
struct CachedCliVersion {
    canonical_path: String,
    mtime_secs: u64,
    byte_len: u64,
    version: String,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
struct VersionCache {
    entries: BTreeMap<String, CachedCliVersion>,
}

/// Returns the installed CLI version string for `backend` (`"claude"`, `"agy"`,
/// `"aider"`), or `None` if not installed or not applicable (`"shell"`).
pub fn installed_version(backend: &str, data_dir: impl AsRef<Path>) -> Option<String> {
    let bin_name = match backend {
        "claude" => "claude",
        "agy" => "agy",
        "aider" => "aider",
        _ => return None,
    };
    let bin = find_on_path(bin_name)?;
    installed_version_for_binary(bin_name, &bin, data_dir.as_ref())
}

/// Probes `bin` directly using canonical path extraction + mtime-keyed cache.
pub fn installed_version_for_binary(key: &str, bin: &Path, data_dir: &Path) -> Option<String> {
    let canonical = fs::canonicalize(bin).unwrap_or_else(|_| bin.to_path_buf());
    let canonical_str = canonical.to_string_lossy().into_owned();

    // Fast path: versioned binary layouts like `.../versions/2.1.337`.
    if let Some(ver) = extract_version_from_path(&canonical) {
        return Some(ver);
    }

    let meta = fs::metadata(&canonical).ok()?;
    let mtime_secs = meta
        .modified()
        .ok()
        .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
        .map_or(0, |d| d.as_secs());
    let byte_len = meta.len();

    let cache_path = practice_dir(data_dir).join("cli-versions.json");
    let mut cache: VersionCache = fs::read(&cache_path)
        .ok()
        .and_then(|b| serde_json::from_slice(&b).ok())
        .unwrap_or_default();

    if let Some(entry) = cache.entries.get(key)
        && entry.canonical_path == canonical_str
        && entry.mtime_secs == mtime_secs
        && entry.byte_len == byte_len
        && !entry.version.is_empty()
    {
        return Some(entry.version.clone());
    }

    let version = probe_version_subprocess(&canonical)
        .unwrap_or_else(|| format!("mtime:{mtime_secs}:{byte_len}"));
    cache.entries.insert(
        key.to_string(),
        CachedCliVersion {
            canonical_path: canonical_str,
            mtime_secs,
            byte_len,
            version: version.clone(),
        },
    );
    if !data_dir.as_os_str().is_empty()
        && let Ok(bytes) = serde_json::to_vec_pretty(&cache)
    {
        let _ = write_file_atomic(&cache_path, &bytes, 0o600);
    }
    Some(version)
}

/// Extracts a semver-like version token when the parent directory is `versions`.
fn extract_version_from_path(canonical: &Path) -> Option<String> {
    let parent = canonical.parent()?.file_name()?.to_str()?;
    if parent != "versions" {
        return None;
    }
    let name = canonical.file_name()?.to_str()?;
    if name.chars().next()?.is_ascii_digit()
        && name.contains('.')
        && name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'-' | b'+'))
    {
        return Some(name.to_string());
    }
    None
}

fn probe_version_subprocess(bin: &Path) -> Option<String> {
    let out = Command::new(bin)
        .arg("--version")
        .stdin(std::process::Stdio::null())
        .output()
        .ok()?;
    if !out.status.success() {
        return None;
    }
    let text = String::from_utf8_lossy(&out.stdout);
    let line = text.lines().next()?.trim();
    parse_version_token(line)
}

/// Extracts the first version-like token from a `--version` line
/// (e.g. `"agy 1.5.26"` -> `"1.5.26"`, `"2.1.337 (Claude Code)"` -> `"2.1.337"`).
pub fn parse_version_token(line: &str) -> Option<String> {
    for tok in line.split_whitespace() {
        let stripped = tok.trim_start_matches('v').trim_end_matches([',', ')']);
        if stripped.chars().next().is_some_and(|c| c.is_ascii_digit())
            && stripped.contains('.')
            && stripped
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'-' | b'+'))
        {
            return Some(stripped.to_string());
        }
    }
    let trimmed = line.trim();
    (!trimmed.is_empty()).then(|| trimmed.to_string())
}

fn find_on_path(name: &str) -> Option<PathBuf> {
    let path_env = std::env::var_os("PATH")?;
    for dir in std::env::split_paths(&path_env) {
        if dir.as_os_str().is_empty() || !dir.is_absolute() {
            continue;
        }
        let cand = dir.join(name);
        if fs::metadata(&cand).is_ok_and(|m| m.is_file() && (m.permissions().mode() & 0o111 != 0)) {
            return Some(cand);
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn extracts_version_from_versions_dir() {
        assert_eq!(
            extract_version_from_path(Path::new("/home/user/.local/share/claude/versions/2.1.337")),
            Some("2.1.337".into())
        );
        assert_eq!(
            extract_version_from_path(Path::new("/usr/local/bin/claude")),
            None
        );
    }

    #[test]
    fn parses_version_lines() {
        assert_eq!(
            parse_version_token("2.1.337 (Claude Code)"),
            Some("2.1.337".into())
        );
        assert_eq!(
            parse_version_token("agy version v1.5.26"),
            Some("1.5.26".into())
        );
        assert_eq!(parse_version_token("aider 0.85.1"), Some("0.85.1".into()));
    }
}
