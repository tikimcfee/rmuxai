//! Standalone zero-DB streaming scanner for outgoing git commits and tracked working-tree files.
//!
//! Scans without any output size cap (`BufReader` streaming over child `git` stdout) so large
//! commits or lockfiles can never silently truncate and fail open.
//!
//! Exit code contract:
//! - `0`: clean (or skipped via `--skip-if-no-patterns` when the default patterns file is absent)
//! - `1`: one or more hits found
//! - `2`: usage, git, config, or regex error

use std::collections::HashSet;
use std::fs;
use std::io::{BufRead, BufReader, Read};
use std::path::{Path, PathBuf};
use std::process::{ChildStderr, Command, Stdio};
use std::thread;

use regex::{Regex, RegexBuilder, RegexSet, RegexSetBuilder};

/// Built-in scanner rules (case-insensitive).
const HOME_PATH_RX: &str = "/(home|users)/[A-Za-z0-9._-]+";
const EMAIL_RX: &str = r"[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}";
const PRIVATE_KEY_RX: &str = r"-----BEGIN ([A-Z0-9 ]+)?PRIVATE KEY( BLOCK)?-----";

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

/// Strips ASCII control characters (except LF; tabs become spaces) matching `push-scan.sh`.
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

    fn scan_line(&mut self, label: &str, text: &str, rules: &CompiledRules) {
        for m in rules.home.find_iter(text) {
            if !m.as_str().eq_ignore_ascii_case("/home/user") {
                self.record(label, "non-generic home path", m.as_str());
            }
        }
        for m in rules.email.find_iter(text) {
            let lower = m.as_str().to_ascii_lowercase();
            if !lower.starts_with("noreply@") {
                self.record(label, "email address", m.as_str());
            }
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

fn stream_added_lines(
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
            "-p",
            "-m",
            "--no-textconv",
            "--text",
            "--no-color",
            "--no-ext-diff",
            "--format=",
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

    let mut file = "?".to_string();
    let mut in_hunk = false;
    let mut rem_del: usize = 0;
    let mut rem_add: usize = 0;
    let mut lineno: usize = 0;

    loop {
        raw.clear();
        let n = reader
            .read_until(b'\n', &mut raw)
            .map_err(|e| ScanError(format!("reading git log -p stream: {e}")))?;
        if n == 0 {
            break;
        }
        if raw.last() == Some(&b'\n') {
            raw.pop();
        }
        // Replace NUL bytes with spaces (exact parity with `tr '\000' ' '` in push-scan.sh)
        // so binary files containing embedded NULs are scanned as text.
        for b in &mut raw {
            if *b == 0 {
                *b = b' ';
            }
        }
        let line = String::from_utf8_lossy(&raw);

        if in_hunk {
            match line.as_bytes().first().copied() {
                Some(b'+') => {
                    let f = if file.is_empty() { "?" } else { &file };
                    let label = format!("{f}:{lineno}");
                    sink.scan_line(&label, &line[1..], rules);
                    lineno += 1;
                    rem_add = rem_add.saturating_sub(1);
                    if rem_add == 0 && rem_del == 0 {
                        in_hunk = false;
                    }
                    continue;
                }
                Some(b'-') => {
                    rem_del = rem_del.saturating_sub(1);
                    if rem_add == 0 && rem_del == 0 {
                        in_hunk = false;
                    }
                    continue;
                }
                Some(b'\\') => {
                    continue;
                }
                Some(b' ') => {
                    lineno += 1;
                    rem_del = rem_del.saturating_sub(1);
                    rem_add = rem_add.saturating_sub(1);
                    if rem_add == 0 && rem_del == 0 {
                        in_hunk = false;
                    }
                    continue;
                }
                _ => {
                    in_hunk = false;
                }
            }
        }

        if line.starts_with("diff --git ") {
            file.clear();
            file.push('?');
            in_hunk = false;
            rem_del = 0;
            rem_add = 0;
        } else if let Some(rest) = line.strip_prefix("+++ ") {
            file = parse_plus_plus_plus_path(rest);
        } else if let Some((d, l, a)) = parse_hunk_header(&line) {
            rem_del = d;
            lineno = l;
            rem_add = a;
            in_hunk = rem_del > 0 || rem_add > 0;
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
            sink.scan_line(&label, &path, rules);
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
            sink.scan_line(&label, line, rules);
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
                for (idx, raw_line) in trimmed.split(|&b| b == b'\n').enumerate() {
                    let line = raw_line.strip_suffix(b"\r").unwrap_or(raw_line);
                    let text = String::from_utf8_lossy(line);
                    let label = format!("{rel}:{}", idx + 1);
                    sink.scan_line(&label, &text, rules);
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
                sink.scan_line(&label, &target_s, rules);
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
            let range = format!("{base_sha}..{head_sha}");
            stream_added_lines(&cfg.repo, &range, &rules, &mut sink)?;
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
            let scanned = scan_tracked(&cfg.repo, excludes, &rules, &mut sink)?;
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
