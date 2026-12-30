//! Standalone zero-DB streaming scanner for outgoing git commits and tracked working-tree files.
//!
//! Scans without any output size cap (`BufReader` streaming over child `git` stdout) so large
//! commits or lockfiles can never silently truncate and fail open.
//!
//! Exit code contract:
//! - `0`: clean (or skipped via `--skip-if-no-patterns` when the default patterns file is absent)
//! - `1`: one or more hits found
//! - `2`: usage, git, config, or regex error

use std::collections::{HashMap, HashSet};
use std::fs;
use std::io::{BufRead, BufReader, Read};
use std::path::{Path, PathBuf};
use std::process::{ChildStderr, Command, Stdio};
use std::thread;

use regex::{Regex, RegexBuilder, RegexSet, RegexSetBuilder};
use sha2::{Digest, Sha256};

/// Built-in scanner rules (case-insensitive).
const HOME_PATH_RX: &str = "/(home|users)/[A-Za-z0-9._-]+";
const EMAIL_RX: &str = r"[A-Za-z0-9._%+-]+@[A-Za-z0-9-]+(?:\.[A-Za-z0-9-]+)*\.[A-Za-z]{2,}";
const PRIVATE_KEY_RX: &str = r"-----BEGIN ([A-Z0-9 ]+)?PRIVATE KEY( BLOCK)?-----";

/// Repo-root allowlist filename pinning exact blob SHA-256 digests for `email` hits only.
const ALLOWLIST_FILE_NAME: &str = ".push-scan-allow";

/// Per-commit marker line emitted by `git log -p --format=push-scan-commit:%H`.
const COMMIT_HEADER_PREFIX: &str = "push-scan-commit:";

/// What to scan.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ScanMode {
    /// Scan commits in `<base>..<head>` (added lines per commit, commit messages, and
    /// added/renamed/copied file paths).
    Range { base: Option<String>, head: String },
    /// Scan current tracked working-tree files (`git ls-files -z`, skipping binary files).
    Tracked { excludes: Vec<String> },
}

/// Configuration for [`run_scan`].
#[derive(Clone, Debug)]
pub struct ScanConfig {
    pub repo: PathBuf,
    pub mode: ScanMode,
    /// Explicit `--patterns <file>` override.
    pub patterns_file: Option<PathBuf>,
    /// Run built-in rules only; do not require or load a private patterns file.
    pub builtin_only: bool,
    /// If true and neither `--patterns` nor `$PUSH_SCAN_PATTERNS` was set, skip cleanly
    /// when `~/.config/push-scan/patterns.txt` is absent.
    pub skip_if_no_patterns: bool,
    /// Never print matched text; print `<label> (<kind>)` instead of `<label>: <match>`.
    pub redact: bool,
}

/// Structured result of [`run_scan`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ScanOutcome {
    /// Clean scan (exit `0`) with human summary line.
    Clean(String),
    /// Skipped scan (exit `0`) because default patterns file was absent and
    /// `skip_if_no_patterns` was set.
    Skipped(String),
    /// One or more matches found (exit `1`), formatted and sanitized in discovery order.
    Hits(Vec<String>),
}

/// Setup/usage/git/regex failure (exit `2`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ScanError(pub String);

impl std::fmt::Display for ScanError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for ScanError {}

enum PatternResolution {
    Disabled,
    SkipDefault(PathBuf),
    File(PathBuf),
}

struct CompiledRules {
    home: Regex,
    email: Regex,
    private_key: Regex,
    private_set: Option<RegexSet>,
    private_each: Vec<Regex>,
}

impl CompiledRules {
    fn build(private_patterns_path: Option<&Path>) -> Result<Self, ScanError> {
        let home = RegexBuilder::new(HOME_PATH_RX)
            .case_insensitive(true)
            .build()
            .map_err(|e| ScanError(format!("built-in home regex failed: {e}")))?;
        let email = RegexBuilder::new(EMAIL_RX)
            .case_insensitive(true)
            .build()
            .map_err(|e| ScanError(format!("built-in email regex failed: {e}")))?;
        let private_key = RegexBuilder::new(PRIVATE_KEY_RX)
            .case_insensitive(true)
            .build()
            .map_err(|e| ScanError(format!("built-in private-key regex failed: {e}")))?;

        let (private_set, private_each) = match private_patterns_path {
            None => (None, Vec::new()),
            Some(path) => load_private_patterns(path)?,
        };

        Ok(Self {
            home,
            email,
            private_key,
            private_set,
            private_each,
        })
    }
}

fn load_private_patterns(path: &Path) -> Result<(Option<RegexSet>, Vec<Regex>), ScanError> {
    let raw = fs::read_to_string(path)
        .map_err(|e| ScanError(format!("cannot read {}: {e}", path.display())))?;
    let mut active: Vec<(usize, String)> = Vec::new();
    for (idx, line) in raw.lines().enumerate() {
        let trimmed_end = line
            .strip_suffix('\r')
            .unwrap_or(line)
            .trim_end_matches(|c: char| c.is_whitespace());
        let trimmed = trimmed_end.trim_start();
        if trimmed.is_empty() || trimmed.starts_with('#') {
            continue;
        }
        active.push((idx + 1, trimmed_end.to_string()));
    }
    if active.is_empty() {
        return Err(ScanError(format!(
            "private patterns file has no active patterns: {} (add patterns or pass --builtin-only)",
            path.display()
        )));
    }

    // Compile each pattern individually first so syntax errors report only the line number
    // and never echo raw private pattern text.
    let mut each = Vec::with_capacity(active.len());
    let mut strs = Vec::with_capacity(active.len());
    for (line_no, pat) in &active {
        let rx = RegexBuilder::new(pat)
            .case_insensitive(true)
            .build()
            .map_err(|_| {
                ScanError(format!(
                    "invalid regex at line {line_no} of {}",
                    path.display()
                ))
            })?;
        each.push(rx);
        strs.push(pat.as_str());
    }
    let set = RegexSetBuilder::new(&strs)
        .case_insensitive(true)
        .build()
        .map_err(|err| {
            let reason = match err {
                regex::Error::CompiledTooBig(_) => "compiled regex set too large",
                _ => "regex set compile error",
            };
            ScanError(format!(
                "invalid regex set in {} ({reason})",
                path.display()
            ))
        })?;
    Ok((Some(set), each))
}

fn resolve_patterns(cfg: &ScanConfig) -> Result<PatternResolution, ScanError> {
    if cfg.builtin_only {
        return Ok(PatternResolution::Disabled);
    }
    if let Some(ref explicit) = cfg.patterns_file {
        if !explicit.is_file() {
            return Err(ScanError(format!(
                "private patterns file not found: {} (create it, set PUSH_SCAN_PATTERNS, or pass --builtin-only)",
                explicit.display()
            )));
        }
        return Ok(PatternResolution::File(explicit.clone()));
    }
    if let Some(env_val) = std::env::var_os("PUSH_SCAN_PATTERNS").filter(|v| !v.is_empty()) {
        let path = PathBuf::from(env_val);
        if !path.is_file() {
            return Err(ScanError(format!(
                "private patterns file not found: {} (create it, set PUSH_SCAN_PATTERNS, or pass --builtin-only)",
                path.display()
            )));
        }
        return Ok(PatternResolution::File(path));
    }
    let Some(home) = std::env::var_os("HOME").filter(|v| !v.is_empty()) else {
        if cfg.skip_if_no_patterns {
            return Ok(PatternResolution::SkipDefault(PathBuf::from(
                "~/.config/push-scan/patterns.txt",
            )));
        }
        return Err(ScanError(
            "HOME is unset or empty so default ~/.config/push-scan/patterns.txt is unavailable (set PUSH_SCAN_PATTERNS, pass --patterns, or pass --builtin-only)".to_string(),
        ));
    };
    let default_path = PathBuf::from(home).join(".config/push-scan/patterns.txt");
    if !default_path.is_file() {
        if cfg.skip_if_no_patterns {
            return Ok(PatternResolution::SkipDefault(default_path));
        }
        return Err(ScanError(format!(
            "private patterns file not found: {} (create it, set PUSH_SCAN_PATTERNS, or pass --builtin-only)",
            default_path.display()
        )));
    }
    Ok(PatternResolution::File(default_path))
}

/// Cryptographically pinned per-path allowlist loaded from `.push-scan-allow`.
///
/// Only `email` hits may ever be pinned; private keys, non-generic home paths, and private
/// regex patterns are never suppressed.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
struct Allowlist {
    email_digests_by_path: HashMap<String, HashSet<[u8; 32]>>,
}

impl Allowlist {
    fn has_email_entries_for(&self, relative_path: &str) -> bool {
        self.email_digests_by_path.contains_key(relative_path)
    }

    fn allows_email_digest(&self, relative_path: &str, digest: &[u8; 32]) -> bool {
        self.email_digests_by_path
            .get(relative_path)
            .is_some_and(|digests| digests.contains(digest))
    }

    fn parse(contents: &str, source_label: &str) -> Result<Self, ScanError> {
        let mut email_digests_by_path: HashMap<String, HashSet<[u8; 32]>> = HashMap::new();
        for (zero_based_index, raw_line) in contents.lines().enumerate() {
            let line_number = zero_based_index + 1;
            let stripped = raw_line.strip_suffix('\r').unwrap_or(raw_line);
            let trimmed = stripped.trim();
            if trimmed.is_empty() || trimmed.starts_with('#') {
                continue;
            }
            let (sha256_token, after_sha256) = split_first_ascii_whitespace(trimmed)
                .ok_or_else(|| {
                    ScanError(format!(
                        "{source_label}:{line_number}: expected '<64-hex-sha256> email <repo-relative-path>'"
                    ))
                })?;
            let after_sha256 = after_sha256.trim_start_matches([' ', '\t']);
            let (rule_kind_token, after_kind) = split_first_ascii_whitespace(after_sha256)
                .ok_or_else(|| {
                    ScanError(format!(
                        "{source_label}:{line_number}: expected '<64-hex-sha256> email <repo-relative-path>'"
                    ))
                })?;
            let relative_path = after_kind.trim_start_matches([' ', '\t']);

            let digest = parse_sha256_hex(sha256_token).ok_or_else(|| {
                ScanError(format!(
                    "{source_label}:{line_number}: invalid sha256 digest (expected 64 hex characters)"
                ))
            })?;
            if rule_kind_token != "email" {
                return Err(ScanError(format!(
                    "{source_label}:{line_number}: unsupported allowlist rule kind '{rule_kind_token}' (only 'email' is allowed)"
                )));
            }
            validate_allowlist_relative_path(relative_path, source_label, line_number)?;

            email_digests_by_path
                .entry(relative_path.to_owned())
                .or_default()
                .insert(digest);
        }
        Ok(Self {
            email_digests_by_path,
        })
    }
}

fn split_first_ascii_whitespace(input: &str) -> Option<(&str, &str)> {
    let split_index = input.find([' ', '\t'])?;
    Some((&input[..split_index], &input[split_index..]))
}

fn parse_sha256_hex(hex: &str) -> Option<[u8; 32]> {
    if hex.len() != 64 {
        return None;
    }
    let bytes = hex.as_bytes();
    let mut digest = [0u8; 32];
    for index in 0..32 {
        let high = decode_hex_nibble(bytes[index * 2])?;
        let low = decode_hex_nibble(bytes[index * 2 + 1])?;
        digest[index] = (high << 4) | low;
    }
    Some(digest)
}

fn decode_hex_nibble(byte: u8) -> Option<u8> {
    match byte {
        b'0'..=b'9' => Some(byte - b'0'),
        b'a'..=b'f' => Some(byte - b'a' + 10),
        b'A'..=b'F' => Some(byte - b'A' + 10),
        _ => None,
    }
}

fn validate_allowlist_relative_path(
    relative_path: &str,
    source_label: &str,
    line_number: usize,
) -> Result<(), ScanError> {
    if relative_path.is_empty()
        || relative_path.starts_with('/')
        || relative_path.starts_with('\\')
        || relative_path.ends_with('/')
        || relative_path.contains('\\')
        || relative_path
            .bytes()
            .any(|byte| byte == 0 || byte < 0x20 || byte == 0x7F)
    {
        return Err(ScanError(format!(
            "{source_label}:{line_number}: invalid repo-relative path '{relative_path}'"
        )));
    }
    for segment in relative_path.split('/') {
        if segment.is_empty() || segment == "." || segment == ".." {
            return Err(ScanError(format!(
                "{source_label}:{line_number}: invalid repo-relative path '{relative_path}'"
            )));
        }
    }
    Ok(())
}

/// Returns `true` when `trailing` continues a matched email domain token with consecutive dots
/// before another domain label character (as in `P@pV0.SqDDrS..Sr` inside binary font tables).
/// Trailing sentence periods (`<local>@<domain>.com.`) and prose ellipses
/// (`<local>@<domain>.com...`) return `false` so real emails still fire.
fn has_consecutive_dot_domain_continuation(trailing: &str) -> bool {
    let domain_tail_length = trailing
        .bytes()
        .take_while(|byte| byte.is_ascii_alphanumeric() || *byte == b'.' || *byte == b'-')
        .count();
    let trimmed_tail = trailing[..domain_tail_length].trim_end_matches('.');
    trimmed_tail.contains("..")
}

/// Context controlling whether an `email address` match may be checked against `.push-scan-allow`.
enum EmailAllowlistContext<'a> {
    /// Never suppress email hits (used for commit messages, file paths, and symlinks).
    NeverAllow,
    /// Verify exact blob SHA-256 of `<commit_sha>:<relative_path>` in `Range` mode.
    RangeBlob {
        repo: &'a Path,
        commit_sha: &'a str,
        relative_path: &'a str,
        allowlist: &'a Allowlist,
        digest_cache: &'a mut HashMap<(String, String), Option<[u8; 32]>>,
    },
    /// Verify exact file SHA-256 of `file_bytes` in `Tracked` mode.
    TrackedFile {
        relative_path: &'a str,
        file_bytes: &'a [u8],
        allowlist: &'a Allowlist,
        cached_digest: &'a mut Option<[u8; 32]>,
    },
}

impl EmailAllowlistContext<'_> {
    fn allows_email(&mut self) -> Result<bool, ScanError> {
        match self {
            Self::NeverAllow => Ok(false),
            Self::RangeBlob {
                repo,
                commit_sha,
                relative_path,
                allowlist,
                digest_cache,
            } => {
                if commit_sha.is_empty() || !allowlist.has_email_entries_for(relative_path) {
                    return Ok(false);
                }
                let cache_key = ((*commit_sha).to_owned(), (*relative_path).to_owned());
                let digest = if let Some(cached) = digest_cache.get(&cache_key) {
                    *cached
                } else {
                    let computed = compute_git_blob_sha256(repo, commit_sha, relative_path)?;
                    digest_cache.insert(cache_key, computed);
                    computed
                };
                Ok(digest
                    .as_ref()
                    .is_some_and(|value| allowlist.allows_email_digest(relative_path, value)))
            }
            Self::TrackedFile {
                relative_path,
                file_bytes,
                allowlist,
                cached_digest,
            } => {
                if !allowlist.has_email_entries_for(relative_path) {
                    return Ok(false);
                }
                let digest = cached_digest.get_or_insert_with(|| Sha256::digest(file_bytes).into());
                Ok(allowlist.allows_email_digest(relative_path, digest))
            }
        }
    }
}

/// Strips ASCII control characters (except LF; tabs become spaces) for safe diagnostic display.
pub fn sanitize_display(s: &str) -> String {
    let mut clean = String::with_capacity(s.len());
    for ch in s.chars() {
        match ch {
            '\t' => clean.push(' '),
            '\x00'..='\x08' | '\x0B'..='\x1F' | '\x7F' => {}
            c => clean.push(c),
        }
    }
    clean
}

struct HitSink {
    redact: bool,
    seen: HashSet<String>,
    hits: Vec<String>,
}

impl HitSink {
    fn new(redact: bool) -> Self {
        Self {
            redact,
            seen: HashSet::new(),
            hits: Vec::new(),
        }
    }

    fn record(&mut self, label: &str, kind: &str, matched: &str) {
        let lbl = sanitize_display(label);
        let entry = if self.redact {
            format!("{lbl} ({kind})")
        } else {
            let m = sanitize_display(matched);
            format!("{lbl}: {m}")
        };
        if self.seen.insert(entry.clone()) {
            self.hits.push(entry);
        }
    }

    fn scan_line(
        &mut self,
        label: &str,
        text: &str,
        rules: &CompiledRules,
        email_allowlist: &mut EmailAllowlistContext<'_>,
    ) -> Result<(), ScanError> {
        for m in rules.home.find_iter(text) {
            if !m.as_str().eq_ignore_ascii_case("/home/user") {
                self.record(label, "non-generic home path", m.as_str());
            }
        }
        for matched in rules.email.find_iter(text) {
            let lower = matched.as_str().to_ascii_lowercase();
            if lower.starts_with("noreply@") {
                continue;
            }
            if has_consecutive_dot_domain_continuation(&text[matched.end()..]) {
                continue;
            }
            if email_allowlist.allows_email()? {
                continue;
            }
            self.record(label, "email address", matched.as_str());
        }
        for m in rules.private_key.find_iter(text) {
            self.record(label, "private key", m.as_str());
        }
        if let Some(ref set) = rules.private_set
            && set.is_match(text)
        {
            if self.redact {
                self.record(label, "private pattern", "");
            } else {
                for idx in set.matches(text) {
                    for m in rules.private_each[idx].find_iter(text) {
                        self.record(label, "private pattern", m.as_str());
                    }
                }
            }
        }
        Ok(())
    }
}

fn git_capture(repo: &Path, args: &[&str]) -> Result<String, ScanError> {
    let out = Command::new("git")
        .arg("-C")
        .arg(repo)
        .args(args)
        .output()
        .map_err(|e| ScanError(format!("failed to run git {}: {e}", args.join(" "))))?;
    if !out.status.success() {
        let err = String::from_utf8_lossy(&out.stderr);
        return Err(ScanError(format!(
            "git {} failed: {}",
            args.join(" "),
            err.trim()
        )));
    }
    Ok(String::from_utf8_lossy(&out.stdout).trim().to_string())
}

fn ensure_git_work_tree(repo: &Path) -> Result<(), ScanError> {
    let ok = Command::new("git")
        .arg("-C")
        .arg(repo)
        .args(["rev-parse", "--is-inside-work-tree"])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .map(|s| s.success())
        .unwrap_or(false);
    if !ok {
        return Err(ScanError("must be run inside a git repository".to_string()));
    }
    Ok(())
}

fn resolve_base_ref(repo: &Path, explicit: Option<&str>) -> Result<(String, String), ScanError> {
    let base = match explicit {
        Some(b) => b.to_string(),
        None => {
            if let Ok(upstream) = git_capture(
                repo,
                &[
                    "rev-parse",
                    "--abbrev-ref",
                    "--symbolic-full-name",
                    "@{upstream}",
                ],
            ) && !upstream.is_empty()
            {
                upstream
            } else if git_capture(
                repo,
                &["rev-parse", "--verify", "--quiet", "origin/main^{commit}"],
            )
            .is_ok()
            {
                "origin/main".to_string()
            } else {
                return Err(ScanError(
                    "no upstream configured and origin/main not found; pass --base <ref>"
                        .to_string(),
                ));
            }
        }
    };
    if base.starts_with('-') {
        return Err(ScanError(format!("invalid base ref: '{base}'")));
    }
    let spec = format!("{base}^{{commit}}");
    let sha = git_capture(repo, &["rev-parse", "--verify", "--quiet", &spec])
        .map_err(|_| ScanError(format!("base ref '{base}' does not resolve to a commit")))?;
    Ok((base, sha))
}

fn resolve_head_ref(repo: &Path, head: &str) -> Result<String, ScanError> {
    if head.starts_with('-') {
        return Err(ScanError(format!("invalid head ref: '{head}'")));
    }
    let spec = format!("{head}^{{commit}}");
    git_capture(repo, &["rev-parse", "--verify", "--quiet", &spec])
        .map_err(|_| ScanError(format!("head ref '{head}' does not resolve to a commit")))
}

/// Parses a `+++ <path>` unified diff header into the normalized relative path.
fn parse_plus_plus_plus_path(rest: &str) -> String {
    // Git appends a trailing tab to `+++ b/<path>` headers when `<path>` contains spaces.
    let rest = rest.strip_suffix('\t').unwrap_or(rest);
    if rest == "/dev/null" {
        return "/dev/null".to_string();
    }
    if let Some(inner) = rest.strip_prefix("\"b/").and_then(|s| s.strip_suffix('"')) {
        return inner.to_string();
    }
    if let Some(inner) = rest.strip_prefix("b/") {
        return inner.to_string();
    }
    if !rest.is_empty() {
        return rest.to_string();
    }
    "?".to_string()
}

/// Parses a `@@ -old[,cnt] +new[,cnt] @@` hunk header -> `(rem_del, lineno, rem_add)`.
fn parse_hunk_header(line: &str) -> Option<(usize, usize, usize)> {
    let rest = line.strip_prefix("@@ -")?;
    let end = rest.find(" @@")?;
    let body = &rest[..end];
    let (old_part, new_part) = body.split_once(' ')?;
    let new_part = new_part.strip_prefix('+')?;
    let rem_del = match old_part.split_once(',') {
        Some((_, cnt)) => cnt.parse::<usize>().ok()?,
        None => {
            let _ = old_part.parse::<usize>().ok()?;
            1
        }
    };
    let (lineno, rem_add) = match new_part.split_once(',') {
        Some((start, cnt)) => (start.parse::<usize>().ok()?, cnt.parse::<usize>().ok()?),
        None => (new_part.parse::<usize>().ok()?, 1),
    };
    Some((rem_del, lineno, rem_add))
}

/// Drains a child's `stderr` on a background thread so >64 KiB of stderr output can never
/// deadlock a streaming `stdout` reader. Keeps up to 64 KiB for diagnostics and discards the rest.
fn spawn_stderr_drain(mut stderr: ChildStderr) -> thread::JoinHandle<String> {
    const MAX_CAPTURE: usize = 64 * 1024;
    thread::spawn(move || {
        let mut captured = Vec::new();
        let mut buf = [0u8; 8192];
        loop {
            match stderr.read(&mut buf) {
                Ok(0) | Err(_) => break,
                Ok(n) => {
                    if captured.len() < MAX_CAPTURE {
                        let take = n.min(MAX_CAPTURE - captured.len());
                        captured.extend_from_slice(&buf[..take]);
                    }
                }
            }
        }
        String::from_utf8_lossy(&captured).trim().to_string()
    })
}

/// Represents a single entry from `git ls-tree -z --full-tree <commit> -- <path>`.
struct TreeEntry {
    mode: String,
    object_type: String,
    object_id: String,
}

fn lookup_git_tree_entry(
    repo: &Path,
    commit_sha: &str,
    relative_path: &str,
) -> Result<Option<TreeEntry>, ScanError> {
    let output = Command::new("git")
        .arg("-C")
        .arg(repo)
        .args([
            "ls-tree",
            "-z",
            "--full-tree",
            commit_sha,
            "--",
            relative_path,
        ])
        .output()
        .map_err(|err| ScanError(format!("failed to run git ls-tree: {err}")))?;
    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        return Err(ScanError(format!("git ls-tree failed: {}", stderr.trim())));
    }
    if output.stdout.is_empty() {
        return Ok(None);
    }
    let record = output
        .stdout
        .split(|&byte| byte == 0)
        .next()
        .unwrap_or_default();
    let tab_index = record
        .iter()
        .position(|&byte| byte == b'\t')
        .ok_or_else(|| ScanError("malformed git ls-tree output".to_string()))?;
    let header = std::str::from_utf8(&record[..tab_index])
        .map_err(|_| ScanError("non-UTF-8 git ls-tree header".to_string()))?;
    let entry_path = String::from_utf8_lossy(&record[tab_index + 1..]);
    if entry_path != relative_path {
        return Ok(None);
    }
    let mut parts = header.split_ascii_whitespace();
    let mode = parts
        .next()
        .ok_or_else(|| ScanError("missing mode in git ls-tree output".to_string()))?
        .to_owned();
    let object_type = parts
        .next()
        .ok_or_else(|| ScanError("missing object type in git ls-tree output".to_string()))?
        .to_owned();
    let object_id = parts
        .next()
        .ok_or_else(|| ScanError("missing object id in git ls-tree output".to_string()))?
        .to_owned();
    Ok(Some(TreeEntry {
        mode,
        object_type,
        object_id,
    }))
}

fn is_regular_file_mode(mode: &str) -> bool {
    mode == "100644" || mode == "100755"
}

fn compute_git_blob_sha256(
    repo: &Path,
    commit_sha: &str,
    relative_path: &str,
) -> Result<Option<[u8; 32]>, ScanError> {
    let Some(entry) = lookup_git_tree_entry(repo, commit_sha, relative_path)? else {
        return Ok(None);
    };
    if entry.object_type != "blob" || !is_regular_file_mode(&entry.mode) {
        return Ok(None);
    }
    let mut child = Command::new("git")
        .arg("-C")
        .arg(repo)
        .args(["cat-file", "blob", &entry.object_id])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .map_err(|err| ScanError(format!("failed to spawn git cat-file blob: {err}")))?;
    let mut stdout = child
        .stdout
        .take()
        .ok_or_else(|| ScanError("git cat-file blob stdout missing".to_string()))?;
    let stderr_handle = child.stderr.take().map(spawn_stderr_drain);

    let mut hasher = Sha256::new();
    let mut buffer = [0u8; 16 * 1024];
    loop {
        let bytes_read = stdout
            .read(&mut buffer)
            .map_err(|err| ScanError(format!("reading git cat-file blob: {err}")))?;
        if bytes_read == 0 {
            break;
        }
        hasher.update(&buffer[..bytes_read]);
    }

    let status = child
        .wait()
        .map_err(|err| ScanError(format!("waiting for git cat-file blob: {err}")))?;
    let stderr = stderr_handle
        .and_then(|handle| handle.join().ok())
        .unwrap_or_default();
    if !status.success() {
        return Err(ScanError(format!("git cat-file blob failed: {stderr}")));
    }
    Ok(Some(hasher.finalize().into()))
}

fn load_range_allowlist(repo: &Path, head_sha: &str) -> Result<Allowlist, ScanError> {
    let Some(entry) = lookup_git_tree_entry(repo, head_sha, ALLOWLIST_FILE_NAME)? else {
        return Ok(Allowlist::default());
    };
    if entry.object_type != "blob" || !is_regular_file_mode(&entry.mode) {
        return Err(ScanError(format!(
            "{ALLOWLIST_FILE_NAME} must be a regular file (found {} {})",
            entry.mode, entry.object_type
        )));
    }
    let output = Command::new("git")
        .arg("-C")
        .arg(repo)
        .args(["cat-file", "blob", &entry.object_id])
        .output()
        .map_err(|err| ScanError(format!("failed to read {ALLOWLIST_FILE_NAME}: {err}")))?;
    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        return Err(ScanError(format!(
            "git cat-file blob {ALLOWLIST_FILE_NAME} failed: {}",
            stderr.trim()
        )));
    }
    let contents = String::from_utf8(output.stdout)
        .map_err(|_| ScanError(format!("{ALLOWLIST_FILE_NAME} must be valid UTF-8")))?;
    Allowlist::parse(&contents, ALLOWLIST_FILE_NAME)
}

fn load_tracked_allowlist(repo: &Path) -> Result<Allowlist, ScanError> {
    let allowlist_path = repo.join(ALLOWLIST_FILE_NAME);
    let metadata = match fs::symlink_metadata(&allowlist_path) {
        Ok(file_metadata) => file_metadata,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
            return Ok(Allowlist::default());
        }
        Err(err) => {
            return Err(ScanError(format!(
                "cannot stat {}: {err}",
                allowlist_path.display()
            )));
        }
    };
    if metadata.file_type().is_symlink() || !metadata.file_type().is_file() {
        return Err(ScanError(format!(
            "{ALLOWLIST_FILE_NAME} must be a regular file"
        )));
    }
    let contents = fs::read_to_string(&allowlist_path)
        .map_err(|err| ScanError(format!("cannot read {}: {err}", allowlist_path.display())))?;
    Allowlist::parse(&contents, ALLOWLIST_FILE_NAME)
}

fn parse_commit_marker(line: &str) -> Option<&str> {
    let commit_sha = line.strip_prefix(COMMIT_HEADER_PREFIX)?;
    let valid_length = commit_sha.len() == 40 || commit_sha.len() == 64;
    (valid_length && commit_sha.bytes().all(|byte| byte.is_ascii_hexdigit())).then_some(commit_sha)
}

fn stream_added_lines(
    repo: &Path,
    range: &str,
    rules: &CompiledRules,
    allowlist: &Allowlist,
    sink: &mut HitSink,
) -> Result<(), ScanError> {
    let mut child = Command::new("git")
        .arg("-C")
        .arg(repo)
        .args([
            "-c",
            "core.quotePath=false",
            "log",
            "--root",
            "--no-renames",
            "-p",
            "-m",
            "--no-textconv",
            "--text",
            "--no-color",
            "--no-ext-diff",
            "--format=push-scan-commit:%H",
            "-U0",
            "--src-prefix=a/",
            "--dst-prefix=b/",
            range,
            "--",
        ])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .map_err(|e| ScanError(format!("failed to spawn git log -p: {e}")))?;

    let stdout = child
        .stdout
        .take()
        .ok_or_else(|| ScanError("git log -p stdout missing".to_string()))?;
    let stderr_handle = child.stderr.take().map(spawn_stderr_drain);
    let mut reader = BufReader::new(stdout);
    let mut raw = Vec::new();

    let mut current_commit_sha = String::new();
    let mut current_file = "?".to_string();
    let mut in_hunk = false;
    let mut remaining_deletions: usize = 0;
    let mut remaining_additions: usize = 0;
    let mut line_number: usize = 0;
    let mut blob_digest_cache: HashMap<(String, String), Option<[u8; 32]>> = HashMap::new();

    loop {
        raw.clear();
        let bytes_read = reader
            .read_until(b'\n', &mut raw)
            .map_err(|e| ScanError(format!("reading git log -p stream: {e}")))?;
        if bytes_read == 0 {
            break;
        }
        if raw.last() == Some(&b'\n') {
            raw.pop();
        }
        // Replace NUL bytes with spaces so binary files containing embedded NULs are scanned as text.
        for byte in &mut raw {
            if *byte == 0 {
                *byte = b' ';
            }
        }
        let line = String::from_utf8_lossy(&raw);

        if in_hunk {
            match line.as_bytes().first().copied() {
                Some(b'+') => {
                    let display_file = if current_file.is_empty() {
                        "?"
                    } else {
                        &current_file
                    };
                    let label = format!("{display_file}:{line_number}");
                    let mut email_context = EmailAllowlistContext::RangeBlob {
                        repo,
                        commit_sha: &current_commit_sha,
                        relative_path: display_file,
                        allowlist,
                        digest_cache: &mut blob_digest_cache,
                    };
                    sink.scan_line(&label, &line[1..], rules, &mut email_context)?;
                    line_number += 1;
                    remaining_additions = remaining_additions.saturating_sub(1);
                    if remaining_additions == 0 && remaining_deletions == 0 {
                        in_hunk = false;
                    }
                    continue;
                }
                Some(b'-') => {
                    remaining_deletions = remaining_deletions.saturating_sub(1);
                    if remaining_additions == 0 && remaining_deletions == 0 {
                        in_hunk = false;
                    }
                    continue;
                }
                Some(b'\\') => {
                    continue;
                }
                Some(b' ') => {
                    line_number += 1;
                    remaining_deletions = remaining_deletions.saturating_sub(1);
                    remaining_additions = remaining_additions.saturating_sub(1);
                    if remaining_additions == 0 && remaining_deletions == 0 {
                        in_hunk = false;
                    }
                    continue;
                }
                _ => {
                    in_hunk = false;
                }
            }
        }

        if let Some(commit_sha) = parse_commit_marker(&line) {
            current_commit_sha.clear();
            current_commit_sha.push_str(commit_sha);
            current_file.clear();
            current_file.push('?');
            in_hunk = false;
            remaining_deletions = 0;
            remaining_additions = 0;
        } else if line.starts_with("diff --git ") {
            current_file.clear();
            current_file.push('?');
            in_hunk = false;
            remaining_deletions = 0;
            remaining_additions = 0;
        } else if let Some(rest) = line.strip_prefix("+++ ") {
            current_file = parse_plus_plus_plus_path(rest);
        } else if let Some((deletions, start_line, additions)) = parse_hunk_header(&line) {
            remaining_deletions = deletions;
            line_number = start_line;
            remaining_additions = additions;
            in_hunk = remaining_deletions > 0 || remaining_additions > 0;
        }
    }

    let status = child
        .wait()
        .map_err(|e| ScanError(format!("waiting for git log -p: {e}")))?;
    let stderr = stderr_handle
        .and_then(|h| h.join().ok())
        .unwrap_or_default();
    if !status.success() {
        return Err(ScanError(format!("git log -p failed: {stderr}")));
    }
    Ok(())
}

fn stream_added_paths(
    repo: &Path,
    range: &str,
    rules: &CompiledRules,
    sink: &mut HitSink,
) -> Result<(), ScanError> {
    let mut child = Command::new("git")
        .arg("-C")
        .arg(repo)
        .args([
            "-c",
            "core.quotePath=false",
            "log",
            "--root",
            "--no-renames",
            "-m",
            "--name-status",
            "--diff-filter=A",
            "-z",
            "--format=",
            range,
            "--",
        ])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .map_err(|e| ScanError(format!("failed to spawn git log --name-status: {e}")))?;

    let stdout = child
        .stdout
        .take()
        .ok_or_else(|| ScanError("git log --name-status stdout missing".to_string()))?;
    let stderr_handle = child.stderr.take().map(spawn_stderr_drain);
    let mut reader = BufReader::new(stdout);
    let mut status_buf = Vec::new();
    let mut path_buf = Vec::new();

    loop {
        status_buf.clear();
        let n = reader
            .read_until(b'\0', &mut status_buf)
            .map_err(|e| ScanError(format!("reading git --name-status stream: {e}")))?;
        if n == 0 {
            break;
        }
        if status_buf.last() == Some(&0) {
            status_buf.pop();
        }
        let status = String::from_utf8_lossy(&status_buf);
        let trimmed = status.trim_start_matches(['\n', '\r']);
        if trimmed.starts_with('A') {
            path_buf.clear();
            let pn = reader
                .read_until(b'\0', &mut path_buf)
                .map_err(|e| ScanError(format!("reading git path token: {e}")))?;
            if pn == 0 {
                break;
            }
            if path_buf.last() == Some(&0) {
                path_buf.pop();
            }
            let path = String::from_utf8_lossy(&path_buf);
            let label = format!("{path}:0");
            sink.scan_line(&label, &path, rules, &mut EmailAllowlistContext::NeverAllow)?;
        }
    }

    let status = child
        .wait()
        .map_err(|e| ScanError(format!("waiting for git log --name-status: {e}")))?;
    let stderr = stderr_handle
        .and_then(|h| h.join().ok())
        .unwrap_or_default();
    if !status.success() {
        return Err(ScanError(format!("git log --name-status failed: {stderr}")));
    }
    Ok(())
}

fn stream_commit_messages(
    repo: &Path,
    range: &str,
    rules: &CompiledRules,
    sink: &mut HitSink,
) -> Result<(), ScanError> {
    // Emit `%h\0%B` with `-z` separating commits by `\0` (author/committer headers intentionally
    // excluded).
    let mut child = Command::new("git")
        .arg("-C")
        .arg(repo)
        .args(["log", "-z", "--format=%h%x00%B", range, "--"])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .map_err(|e| ScanError(format!("failed to spawn git log messages: {e}")))?;

    let stdout = child
        .stdout
        .take()
        .ok_or_else(|| ScanError("git log messages stdout missing".to_string()))?;
    let stderr_handle = child.stderr.take().map(spawn_stderr_drain);
    let mut reader = BufReader::new(stdout);
    let mut sha_buf = Vec::new();
    let mut body_buf = Vec::new();

    loop {
        sha_buf.clear();
        let n = reader
            .read_until(b'\0', &mut sha_buf)
            .map_err(|e| ScanError(format!("reading commit sha: {e}")))?;
        if n == 0 {
            break;
        }
        if sha_buf.last() == Some(&0) {
            sha_buf.pop();
        }
        let short_sha = String::from_utf8_lossy(&sha_buf).trim().to_string();
        if short_sha.is_empty() {
            continue;
        }
        body_buf.clear();
        let bn = reader
            .read_until(b'\0', &mut body_buf)
            .map_err(|e| ScanError(format!("reading commit message: {e}")))?;
        if bn > 0 && body_buf.last() == Some(&0) {
            body_buf.pop();
        }
        let body = String::from_utf8_lossy(&body_buf);
        let label = format!("commit {short_sha}");
        for line in body.lines() {
            sink.scan_line(&label, line, rules, &mut EmailAllowlistContext::NeverAllow)?;
        }
    }

    let status = child
        .wait()
        .map_err(|e| ScanError(format!("waiting for git log messages: {e}")))?;
    let stderr = stderr_handle
        .and_then(|h| h.join().ok())
        .unwrap_or_default();
    if !status.success() {
        return Err(ScanError(format!("git log messages failed: {stderr}")));
    }
    Ok(())
}

fn is_excluded_tracked(rel: &str, excludes: &[String]) -> bool {
    excludes.iter().any(|ex| {
        if ex.ends_with('/') {
            rel.starts_with(ex.as_str())
        } else {
            rel == ex.as_str()
        }
    })
}

enum TrackedEntry {
    File(String),
    Symlink(String),
}

fn scan_tracked(
    repo: &Path,
    excludes: &[String],
    rules: &CompiledRules,
    allowlist: &Allowlist,
    sink: &mut HitSink,
) -> Result<usize, ScanError> {
    let mut child = Command::new("git")
        .arg("-C")
        .arg(repo)
        .args(["ls-files", "-z"])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .map_err(|e| ScanError(format!("failed to spawn git ls-files: {e}")))?;

    let stdout = child
        .stdout
        .take()
        .ok_or_else(|| ScanError("git ls-files stdout missing".to_string()))?;
    let stderr_handle = child.stderr.take().map(spawn_stderr_drain);
    let mut reader = BufReader::new(stdout);
    let mut tok = Vec::new();
    let mut files = Vec::new();

    loop {
        tok.clear();
        let n = reader
            .read_until(b'\0', &mut tok)
            .map_err(|e| ScanError(format!("reading git ls-files: {e}")))?;
        if n == 0 {
            break;
        }
        if tok.last() == Some(&0) {
            tok.pop();
        }
        if tok.is_empty() {
            continue;
        }
        let rel = String::from_utf8_lossy(&tok).into_owned();
        if is_excluded_tracked(&rel, excludes) {
            continue;
        }
        match fs::symlink_metadata(repo.join(&rel)) {
            Ok(meta) if meta.file_type().is_symlink() => files.push(TrackedEntry::Symlink(rel)),
            Ok(meta) if meta.file_type().is_file() => files.push(TrackedEntry::File(rel)),
            Ok(_) => {}
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => return Err(ScanError(format!("cannot stat {rel}: {e}"))),
        }
    }

    let status = child
        .wait()
        .map_err(|e| ScanError(format!("waiting for git ls-files: {e}")))?;
    let stderr = stderr_handle
        .and_then(|h| h.join().ok())
        .unwrap_or_default();
    if !status.success() {
        return Err(ScanError(format!("git ls-files failed: {stderr}")));
    }

    if files.is_empty() {
        return Err(ScanError(format!(
            "scanned 0 tracked files under {}",
            repo.display()
        )));
    }

    for entry in &files {
        match entry {
            TrackedEntry::File(rel) => {
                let bytes = match fs::read(repo.join(rel)) {
                    Ok(b) => b,
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
                    Err(e) => return Err(ScanError(format!("cannot read {rel}: {e}"))),
                };
                // Skip binary files (NUL byte present), matching `grep -I`.
                if bytes.contains(&0) {
                    continue;
                }
                let trimmed = bytes.strip_suffix(b"\n").unwrap_or(&bytes);
                let mut cached_digest: Option<[u8; 32]> = None;
                for (idx, raw_line) in trimmed.split(|&b| b == b'\n').enumerate() {
                    let line = raw_line.strip_suffix(b"\r").unwrap_or(raw_line);
                    let text = String::from_utf8_lossy(line);
                    let label = format!("{rel}:{}", idx + 1);
                    let mut email_context = EmailAllowlistContext::TrackedFile {
                        relative_path: rel,
                        file_bytes: &bytes,
                        allowlist,
                        cached_digest: &mut cached_digest,
                    };
                    sink.scan_line(&label, &text, rules, &mut email_context)?;
                }
            }
            TrackedEntry::Symlink(rel) => {
                let target = match fs::read_link(repo.join(rel)) {
                    Ok(t) => t,
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
                    Err(e) => return Err(ScanError(format!("cannot readlink {rel}: {e}"))),
                };
                let target_s = target.to_string_lossy();
                let label = format!("{rel}:1");
                sink.scan_line(
                    &label,
                    &target_s,
                    rules,
                    &mut EmailAllowlistContext::NeverAllow,
                )?;
            }
        }
    }

    Ok(files.len())
}

/// Runs the push or tracked-tree scan with full streaming and strict exit-code semantics.
pub fn run_scan(cfg: &ScanConfig) -> Result<ScanOutcome, ScanError> {
    ensure_git_work_tree(&cfg.repo)?;

    let patterns_path = match resolve_patterns(cfg)? {
        PatternResolution::Disabled => None,
        PatternResolution::SkipDefault(p) => {
            return Ok(ScanOutcome::Skipped(format!(
                "push-scan: skipped (no patterns file at {}; set PUSH_SCAN_PATTERNS to enable)",
                p.display()
            )));
        }
        PatternResolution::File(p) => Some(p),
    };

    let rules = CompiledRules::build(patterns_path.as_deref())?;
    let mut sink = HitSink::new(cfg.redact);

    match &cfg.mode {
        ScanMode::Range { base, head } => {
            let (base_display, base_sha) = resolve_base_ref(&cfg.repo, base.as_deref())?;
            let head_sha = resolve_head_ref(&cfg.repo, head)?;
            let allowlist = load_range_allowlist(&cfg.repo, &head_sha)?;
            let range = format!("{base_sha}..{head_sha}");
            stream_added_lines(&cfg.repo, &range, &rules, &allowlist, &mut sink)?;
            stream_added_paths(&cfg.repo, &range, &rules, &mut sink)?;
            stream_commit_messages(&cfg.repo, &range, &rules, &mut sink)?;
            if sink.hits.is_empty() {
                Ok(ScanOutcome::Clean(format!(
                    "push-scan: clean ({base_display}..{head})"
                )))
            } else {
                Ok(ScanOutcome::Hits(sink.hits))
            }
        }
        ScanMode::Tracked { excludes } => {
            let allowlist = load_tracked_allowlist(&cfg.repo)?;
            let scanned = scan_tracked(&cfg.repo, excludes, &rules, &allowlist, &mut sink)?;
            if sink.hits.is_empty() {
                Ok(ScanOutcome::Clean(format!(
                    "push-scan: clean ({scanned} tracked files scanned)"
                )))
            } else {
                Ok(ScanOutcome::Hits(sink.hits))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn email_rule_rejects_consecutive_dot_domains_and_keeps_real_emails() {
        let rules = CompiledRules::build(None).expect("compile built-in rules");

        let collect = |line: &str| {
            let mut sink = HitSink::new(false);
            sink.scan_line(
                "sample:1",
                line,
                &rules,
                &mut EmailAllowlistContext::NeverAllow,
            )
            .expect("scan_line");
            sink.hits
        };

        // Binary font-table consecutive-dot gibberish must not match.
        assert!(collect("cP@pV0.SqDDrS..Sr").is_empty());
        assert!(collect("22@pV0.SqDDrS..Sr").is_empty());
        assert!(collect("alice@example..com").is_empty());
        assert!(collect("alice@.example.com").is_empty());

        // Real emails (including trailing sentence punctuation and ellipses) still match.
        let standard_email = concat!("alice", "@example.com");
        assert_eq!(
            collect(&format!("contact {standard_email} now")),
            vec![format!("sample:1: {standard_email}")]
        );
        assert_eq!(
            collect(&format!("contact {standard_email}.")),
            vec![format!("sample:1: {standard_email}")]
        );
        assert_eq!(
            collect(&format!("contact {standard_email}...")),
            vec![format!("sample:1: {standard_email}")]
        );
        let subdomain_email = concat!("dev.ops+1", "@mail.sub.example.co.uk");
        assert_eq!(
            collect(subdomain_email),
            vec![format!("sample:1: {subdomain_email}")]
        );
        // noreply@ remains ignored.
        assert!(collect("Co-Authored-By: Bot <noreply@example.com>").is_empty());
    }

    #[test]
    fn allowlist_parser_validates_digests_rule_kinds_and_relative_paths() {
        let digest_hex = "a1b2c3d4".repeat(8);
        let upper_digest_hex = digest_hex.to_ascii_uppercase();
        let parsed = Allowlist::parse(
            &format!(
                "# Comment line\n\n{digest_hex} email assets/fonts/Sample.ttf\r\n{upper_digest_hex} email assets/with spaces/font.ttf\n"
            ),
            ".push-scan-allow",
        )
        .expect("valid allowlist");
        let expected_digest = parse_sha256_hex(&digest_hex).expect("hex decode");
        assert!(parsed.allows_email_digest("assets/fonts/Sample.ttf", &expected_digest));
        assert!(parsed.allows_email_digest("assets/with spaces/font.ttf", &expected_digest));
        assert!(!parsed.allows_email_digest("other/path.ttf", &expected_digest));

        // Fail closed on malformed entries.
        let invalid_cases = [
            "short_hex email assets/a.ttf".to_string(),
            format!("{} email assets/a.ttf", "z".repeat(64)),
            format!("{digest_hex} private_key assets/a.ttf"),
            format!("{digest_hex} home_path assets/a.ttf"),
            format!("{digest_hex} private_pattern assets/a.ttf"),
            format!("{digest_hex} all assets/a.ttf"),
            format!("{digest_hex} email /etc/passwd"),
            format!("{digest_hex} email ../escape.ttf"),
            format!("{digest_hex} email assets/../escape.ttf"),
            format!("{digest_hex} email ./dot.ttf"),
            format!("{digest_hex} email assets//double.ttf"),
            format!("{digest_hex} email assets/dir/"),
            format!("{digest_hex} email"),
        ];
        for invalid_entry in &invalid_cases {
            assert!(
                Allowlist::parse(invalid_entry, ".push-scan-allow").is_err(),
                "expected allowlist parse failure for: {invalid_entry}"
            );
        }
    }

    #[test]
    fn parse_plus_plus_plus_path_strips_trailing_tab_on_spaced_paths() {
        assert_eq!(
            parse_plus_plus_plus_path("b/assets/with spaces/font.ttf\t"),
            "assets/with spaces/font.ttf"
        );
        assert_eq!(
            parse_plus_plus_plus_path("\"b/assets/with spaces/\"quote\".ttf\"\t"),
            "assets/with spaces/\"quote\".ttf"
        );
        assert_eq!(parse_plus_plus_plus_path("b/plain.txt"), "plain.txt");
        assert_eq!(parse_plus_plus_plus_path("/dev/null"), "/dev/null");
    }
}
