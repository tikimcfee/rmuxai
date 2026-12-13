//! Fast, bounded installed CLI version probe for harness staleness checks.
//!
//! Safety guarantees:
//! 1. Versioned layouts (`.../versions/2.1.337`) resolve via `readlink`/`stat`
//!    with zero subprocess execution.
//! 2. Shell scripts (`#!/bin/sh`, etc., such as test stand-ins) are never
//!    executed during version probing, so read paths (`agent list`, `fleet`)
//!    can never hang on interactive/stub wrappers.
//! 3. Native binary `--version` probes run with `Stdio::null()` stdin and a
//!    hard 1-second deadline (killing the child on timeout), and only
//!    successful probes are cached in `<data_dir>/practice/cli-versions.json`
//!    keyed by `(canonical_path, mtime_secs, byte_len)`.

use std::collections::BTreeMap;
use std::fs::{self, File};
use std::io::Read as _;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::mpsc;
use std::time::{Duration, Instant, UNIX_EPOCH};

use serde::{Deserialize, Serialize};

use crate::practice_dir;
use crate::snapshot::{PracticeLock, write_file_atomic};

const PROBE_TIMEOUT: Duration = Duration::from_secs(1);
const MAX_VERSION_STDOUT_BYTES: u64 = 4096;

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
/// `"aider"`), or `None` if not installed, not a native binary/versioned layout,
/// or not applicable (`"shell"`).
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

    // Never execute shell script wrappers (`#!/bin/sh`, test stand-ins, etc.)
    // during read-path version probes.
    if is_shell_script(&canonical) {
        return None;
    }

    let meta = fs::metadata(&canonical).ok()?;
    let mtime_secs = meta
        .modified()
        .ok()
        .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
        .map_or(0, |d| d.as_secs());
    let byte_len = meta.len();

    let use_cache = !data_dir.as_os_str().is_empty();
    let cache_path = practice_dir(data_dir).join("cli-versions.json");
    if use_cache {
        let cache = read_version_cache(&cache_path);
        if let Some(entry) = cache.entries.get(key)
            && entry.canonical_path == canonical_str
            && entry.mtime_secs == mtime_secs
            && entry.byte_len == byte_len
            && !entry.version.is_empty()
        {
            return Some(entry.version.clone());
        }
    }

    // Only cache successful probes so transient failures retry on next read.
    // Run the subprocess outside PracticeLock so a slow probe never blocks
    // concurrent practice operations.
    let version = probe_version_bounded(&canonical, PROBE_TIMEOUT)?;
    if use_cache {
        let entry = CachedCliVersion {
            canonical_path: canonical_str,
            mtime_secs,
            byte_len,
            version: version.clone(),
        };
        record_cached_version(data_dir, &cache_path, key, entry);
    }
    Some(version)
}

fn read_version_cache(cache_path: &Path) -> VersionCache {
    fs::read(cache_path)
        .ok()
        .and_then(|b| serde_json::from_slice(&b).ok())
        .unwrap_or_default()
}

fn record_cached_version(data_dir: &Path, cache_path: &Path, key: &str, entry: CachedCliVersion) {
    let Ok(_lock) = PracticeLock::acquire(data_dir) else {
        return;
    };
    let mut cache = read_version_cache(cache_path);
    cache.entries.insert(key.to_string(), entry);
    if let Ok(bytes) = serde_json::to_vec_pretty(&cache) {
        let _ = write_file_atomic(cache_path, &bytes, 0o600);
    }
}

fn is_shell_script(path: &Path) -> bool {
    let Ok(mut f) = File::open(path) else {
        return false;
    };
    let mut buf = [0u8; 64];
    let Ok(n) = f.read(&mut buf) else {
        return false;
    };
    if n < 2 || &buf[..2] != b"#!" {
        return false;
    }
    let line = String::from_utf8_lossy(&buf[..n]);
    let first = line.lines().next().unwrap_or("");
    // Allow python/node scripts (e.g. aider, npm claude); skip POSIX shell wrappers/stand-ins.
    !first.contains("python") && !first.contains("node")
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

fn probe_version_bounded(bin: &Path, timeout: Duration) -> Option<String> {
    let mut child = Command::new(bin)
        .arg("--version")
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .ok()?;

    // Drain stdout on a helper thread so the child cannot deadlock on a full
    // pipe while this thread waits on `Child` with a bounded deadline.
    let stdout = child.stdout.take()?;
    let (tx, rx) = mpsc::channel();
    std::thread::spawn(move || {
        let mut buf = Vec::new();
        let mut limited = stdout.take(MAX_VERSION_STDOUT_BYTES);
        let _ = limited.read_to_end(&mut buf);
        let _ = std::io::copy(&mut limited.into_inner(), &mut std::io::sink());
        let _ = tx.send(buf);
    });

    let deadline = Instant::now() + timeout;
    let status = loop {
        match child.try_wait() {
            Ok(Some(status)) => break Some(status),
            Ok(None) => {
                let Some(rem) = deadline.checked_duration_since(Instant::now()) else {
                    break None;
                };
                std::thread::sleep(rem.min(Duration::from_millis(5)));
            }
            Err(_) => break None,
        }
    };

    let Some(status) = status else {
        let _ = child.kill();
        let _ = child.wait();
        return None;
    };
    if !status.success() {
        return None;
    }

    let rem = deadline
        .checked_duration_since(Instant::now())
        .unwrap_or(Duration::from_millis(50))
        .max(Duration::from_millis(50));
    let out = rx.recv_timeout(rem).ok()?;
    let text = String::from_utf8_lossy(&out);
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

pub(crate) fn find_on_path(name: &str) -> Option<PathBuf> {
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

    #[test]
    fn skips_shell_script_standins() {
        let tmp = tempfile::TempDir::new().unwrap();
        let stub = tmp.path().join("claude");
        fs::write(&stub, "#!/bin/sh\nexec cat\n").unwrap();
        fs::set_permissions(&stub, fs::Permissions::from_mode(0o755)).unwrap();
        assert_eq!(
            installed_version_for_binary("claude", &stub, tmp.path()),
            None
        );
    }

    #[test]
    fn probe_version_bounded_succeeds_and_kills_on_timeout() {
        let tmp = tempfile::TempDir::new().unwrap();

        let fast = tmp.path().join("fast");
        fs::write(&fast, "#!/bin/sh\necho 'agy 1.5.28'\n").unwrap();
        fs::set_permissions(&fast, fs::Permissions::from_mode(0o755)).unwrap();
        assert_eq!(
            probe_version_bounded(&fast, Duration::from_secs(1)),
            Some("1.5.28".into())
        );

        let slow = tmp.path().join("slow");
        fs::write(&slow, "#!/bin/sh\nexec sleep 10\n").unwrap();
        fs::set_permissions(&slow, fs::Permissions::from_mode(0o755)).unwrap();
        let start = Instant::now();
        assert_eq!(
            probe_version_bounded(&slow, Duration::from_millis(80)),
            None
        );
        assert!(
            start.elapsed() < Duration::from_secs(2),
            "timeout probe took too long: {:?}",
            start.elapsed()
        );
    }

    #[test]
    fn record_cached_version_preserves_concurrent_keys() {
        let tmp = tempfile::TempDir::new().unwrap();
        let cache_path = practice_dir(tmp.path()).join("cli-versions.json");
        let keys: Vec<String> = (0..8).map(|i| format!("tool-{i}")).collect();
        std::thread::scope(|s| {
            for key in &keys {
                let data_dir = tmp.path().to_path_buf();
                let cp = cache_path.clone();
                let k = key.clone();
                s.spawn(move || {
                    record_cached_version(
                        &data_dir,
                        &cp,
                        &k,
                        CachedCliVersion {
                            canonical_path: format!("/usr/bin/{k}"),
                            mtime_secs: 123,
                            byte_len: 456,
                            version: format!("1.0.{k}"),
                        },
                    );
                });
            }
        });
        let cache = read_version_cache(&cache_path);
        for key in &keys {
            assert_eq!(
                cache.entries.get(key).map(|e| e.version.as_str()),
                Some(format!("1.0.{key}").as_str()),
                "missing key {key} after concurrent updates"
            );
        }
    }
}
