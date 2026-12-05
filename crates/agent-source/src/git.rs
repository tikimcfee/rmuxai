//! Git backend for [`crate::Source`].
//!
//! Every subprocess invocation passes through [`base_git_cmd`], enforcing one
//! uniform safety boundary:
//! - strips every `GIT_*` environment variable from the caller's environment;
//! - sets `GIT_OPTIONAL_LOCKS=0` and `GIT_TERMINAL_PROMPT=0`;
//! - sets `-c core.fsmonitor=false` and `-c core.quotePath=false` on read-only
//!   calls;
//! - passes `--end-of-options` before every user-supplied revision;
//! - validates line names with `git check-ref-format --branch`;
//! - never runs network operations except [`GitSource::refresh`], which
//!   requires a [`crate::PersonOnly`] capability.
//!
//! Filter-capable commands (clearly documented on each method):
//! - [`GitSource::worktree_state`] and [`GitSource::status_porcelain`] call
//!   `git status --porcelain`, which can invoke locally configured clean
//!   filters (`filter.<name>.clean` in local `.git/config`, not tracked repo
//!   content).
//! - [`GitSource::hash_file_with_filters`] calls `git hash-object -- <rel>`,
//!   which applies locally configured filters (line endings / LFS) to match
//!   index blob keys. Use [`GitSource::hash_paths_no_filters`] whenever raw
//!   unfiltered hashing is required.

use std::collections::{BTreeSet, HashMap, HashSet};
use std::io::{Read as _, Write as _};
use std::path::{Path, PathBuf};
use std::process::{Command, Output, Stdio};
use std::time::{Duration, Instant};

use anyhow::{Context as _, Result, bail};

use crate::{
    BackendKind, PersonOnly, PublishedLine, ResolvedRevision, RevisionSummary, Source, SourceFile,
    WorktreeState,
};

/// Validates that `s` is a canonical 40-hex git revision ID and normalizes it
/// to lowercase.
pub fn check_revision_id(s: &str, label: &str) -> Result<String> {
    let trimmed = s.trim();
    if trimmed.len() != 40 || !trimmed.bytes().all(|b| b.is_ascii_hexdigit()) {
        bail!("invalid {label} {trimmed:?}: expected canonical 40-hex revision id");
    }
    Ok(trimmed.to_ascii_lowercase())
}

/// Normalizes a remote URL so `git@host:a/b.git` and `https://host/a/b` both
/// read `host/a/b`.
pub fn normalize_remote(url: &str) -> String {
    let mut u = url.trim().to_string();
    for p in ["https://", "http://", "ssh://", "git://", "git+ssh://"] {
        if let Some(r) = u.strip_prefix(p) {
            u = r.to_string();
        }
    }
    if let Some((_, r)) = u.split_once('@') {
        u = r.to_string();
    }
    // host:port/path or scp form host:path. Only an all-digit first segment is
    // a port (`git@host:1password/cli` keeps its org).
    if let Some((h, p)) = u.split_once(':')
        && !h.contains('/')
        && !p.starts_with("//")
    {
        let p = match p.split_once('/') {
            Some((port, rest)) if !port.is_empty() && port.chars().all(|c| c.is_ascii_digit()) => {
                rest
            }
            _ => p,
        };
        u = format!("{h}/{p}");
    }
    u.trim_end_matches('/')
        .trim_end_matches(".git")
        .to_lowercase()
}

/// Builds a `git -C <dir>` command with every `GIT_*` environment variable
/// removed from the inherited environment, `GIT_OPTIONAL_LOCKS=0`,
/// `GIT_TERMINAL_PROMPT=0`, and null stdin.
fn base_git_cmd(dir: &Path) -> Command {
    let mut cmd = Command::new("git");
    for (k, _) in std::env::vars_os() {
        if k.to_string_lossy().starts_with("GIT_") {
            cmd.env_remove(k);
        }
    }
    cmd.arg("-C")
        .arg(dir)
        .env("GIT_OPTIONAL_LOCKS", "0")
        .env("GIT_TERMINAL_PROMPT", "0")
        .stdin(Stdio::null());
    cmd
}

/// Runs `cmd` to completion, optionally enforcing a wall-clock `timeout`.
fn run_output(mut cmd: Command, timeout: Option<Duration>, label: &str) -> Result<Output> {
    let Some(limit) = timeout else {
        return cmd.output().with_context(|| format!("running {label}"));
    };
    let mut child = cmd
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .with_context(|| format!("spawning {label}"))?;
    let mut stdout = child
        .stdout
        .take()
        .with_context(|| format!("capturing stdout for {label}"))?;
    let mut stderr = child
        .stderr
        .take()
        .with_context(|| format!("capturing stderr for {label}"))?;
    let out_reader = std::thread::spawn(move || {
        let mut buf = Vec::new();
        let _ = stdout.read_to_end(&mut buf);
        buf
    });
    let err_reader = std::thread::spawn(move || {
        let mut buf = Vec::new();
        let _ = stderr.read_to_end(&mut buf);
        buf
    });
    let deadline = Instant::now() + limit;
    let status = loop {
        match child.try_wait() {
            Ok(Some(s)) => break s,
            Ok(None) if Instant::now() < deadline => {
                std::thread::sleep(Duration::from_millis(5));
            }
            Ok(None) => {
                let _ = child.kill();
                let _ = child.wait();
                let _ = out_reader.join();
                let _ = err_reader.join();
                bail!("{label} timed out after {:?}", limit);
            }
            Err(e) => {
                let _ = child.kill();
                let _ = child.wait();
                let _ = out_reader.join();
                let _ = err_reader.join();
                return Err(e).with_context(|| format!("waiting for {label}"));
            }
        }
    };
    let stdout = out_reader.join().unwrap_or_default();
    let stderr = err_reader.join().unwrap_or_default();
    Ok(Output {
        status,
        stdout,
        stderr,
    })
}

fn readonly_cmd(dir: &Path, args: &[&str]) -> Command {
    let mut cmd = base_git_cmd(dir);
    cmd.args(["-c", "core.quotePath=false", "-c", "core.fsmonitor=false"])
        .args(args);
    cmd
}

fn run_readonly(dir: &Path, args: &[&str], timeout: Option<Duration>) -> Result<String> {
    let label = format!("git {}", args.join(" "));
    let out = run_output(readonly_cmd(dir, args), timeout, &label)?;
    if !out.status.success() {
        bail!(
            "{label} in {}: {}",
            dir.display(),
            String::from_utf8_lossy(&out.stderr).trim()
        );
    }
    Ok(String::from_utf8_lossy(&out.stdout).into_owned())
}

fn z_split(s: &str) -> impl Iterator<Item = &str> {
    s.split('\0').filter(|x| !x.is_empty())
}

fn parse_renames(s: &str) -> Vec<(String, String)> {
    let mut out = Vec::new();
    let mut it = z_split(s);
    while let Some(status) = it.next() {
        if status.starts_with('R') {
            let (Some(a), Some(b)) = (it.next(), it.next()) else {
                break;
            };
            out.push((a.to_string(), b.to_string()));
        } else if status.starts_with('C') {
            it.next();
            it.next();
        } else {
            it.next();
        }
    }
    out
}

/// Git-backed implementation of [`Source`].
#[derive(Debug, Clone)]
pub struct GitSource {
    root: PathBuf,
    timeout: Option<Duration>,
}

impl GitSource {
    /// Opens the git work tree containing `dir`, verifying `dir` exists and
    /// resolving its top-level work-tree root.
    pub fn open(dir: &Path) -> Result<Self> {
        if !dir.exists() {
            bail!(
                "source directory {:?} does not exist (pass a valid local source directory)",
                dir.display().to_string()
            );
        }
        let top = run_readonly(dir, &["rev-parse", "--show-toplevel"], None).map_err(|_| {
            anyhow::anyhow!(
                "{:?} is not inside a supported source work tree (pass a local checkout directory)",
                dir.display().to_string()
            )
        })?;
        let trimmed = top.trim();
        if trimmed.is_empty() {
            bail!(
                "{:?} is not inside a supported source work tree",
                dir.display().to_string()
            );
        }
        Ok(Self {
            root: PathBuf::from(trimmed),
            timeout: None,
        })
    }

    /// Configures a per-command wall-clock timeout for subsequent calls.
    pub fn with_timeout(mut self, timeout: Duration) -> Self {
        self.timeout = Some(timeout);
        self
    }

    /// Whether `dir` is itself the top of a work tree (not a subdirectory of
    /// another source).
    pub fn is_toplevel(dir: &Path) -> bool {
        let Ok(top) = run_readonly(dir, &["rev-parse", "--show-toplevel"], None) else {
            return false;
        };
        std::fs::canonicalize(top.trim()).ok().as_deref()
            == std::fs::canonicalize(dir).ok().as_deref()
    }

    /// When `dir` is a linked work tree, returns the main work tree's directory.
    pub fn worktree_of(dir: &Path) -> Option<PathBuf> {
        if !Self::is_toplevel(dir) {
            return None;
        }
        let common = run_readonly(
            dir,
            &["rev-parse", "--path-format=absolute", "--git-common-dir"],
            None,
        )
        .ok()?;
        let common = std::fs::canonicalize(common.trim()).ok()?;
        let canon_dir = std::fs::canonicalize(dir).unwrap_or_else(|_| dir.to_path_buf());
        if common == canon_dir.join(".git") {
            return None;
        }
        let main = if common.file_name().is_some_and(|n| n == ".git") {
            common.parent()?.to_path_buf()
        } else {
            common
        };
        if main == canon_dir { None } else { Some(main) }
    }

    fn readonly(&self, args: &[&str]) -> Result<String> {
        run_readonly(&self.root, args, self.timeout)
    }

    fn ref_exists(&self, ref_name: &str) -> bool {
        self.readonly(&["rev-parse", "--verify", "-q", "--end-of-options", ref_name])
            .is_ok()
    }

    fn fallback_origin_default(&self) -> Result<String> {
        for candidate in ["refs/remotes/origin/main", "refs/remotes/origin/master"] {
            if self.ref_exists(candidate) {
                return Ok(candidate.to_string());
            }
        }
        bail!(
            "cannot resolve published default line in {:?} (checked refs/remotes/origin/HEAD, refs/remotes/origin/main, refs/remotes/origin/master)",
            self.root.display().to_string()
        )
    }

    // --- Shared helpers for index (t14) and dream tooling (t15) ---

    /// Canonical `HEAD` revision ID, or `None` when unborn.
    pub fn head(&self) -> Option<String> {
        self.readonly(&["rev-parse", "--verify", "-q", "HEAD^{commit}"])
            .ok()
            .and_then(|s| check_revision_id(&s, "HEAD revision").ok())
    }

    /// First-parent root revision: source identity when no remote is set.
    pub fn root_revision(&self) -> Option<String> {
        self.readonly(&["rev-list", "--first-parent", "--max-parents=0", "HEAD"])
            .ok()
            .and_then(|s| s.lines().last().map(|l| l.trim().to_string()))
            .filter(|s| !s.is_empty())
    }

    /// Current checked-out line name (`None` when detached).
    pub fn current_line(&self) -> Option<String> {
        self.readonly(&["symbolic-ref", "--short", "-q", "HEAD"])
            .ok()
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
    }

    /// Paths that differ from `HEAD` in the index or working tree (deletions
    /// included). Empty without a `HEAD`.
    pub fn changed_vs_head(&self) -> Vec<String> {
        self.readonly(&["diff", "--name-only", "--no-renames", "-z", "HEAD"])
            .map(|s| z_split(&s).map(str::to_string).collect())
            .unwrap_or_default()
    }

    /// Renames between `HEAD` and the index or working tree.
    pub fn worktree_renames(&self) -> Vec<(String, String)> {
        self.readonly(&["diff", "-M", "--name-status", "-z", "HEAD"])
            .map(|s| parse_renames(&s))
            .unwrap_or_default()
    }

    /// Renames between two revisions: `(old, new)` paths.
    pub fn renames_between(&self, from: &str, to: &str) -> Result<Vec<(String, String)>> {
        let from = check_revision_id(from, "from revision")?;
        let to = check_revision_id(to, "to revision")?;
        let out = self.readonly(&[
            "diff",
            "-M",
            "--name-status",
            "-z",
            "--end-of-options",
            &from,
            &to,
            "--",
        ])?;
        Ok(parse_renames(&out))
    }

    /// Lists every tracked file (with its index object key) and every untracked
    /// non-ignored file, marking modified/dirty files.
    pub fn list_files(&self) -> Result<Vec<SourceFile>> {
        let mut files: Vec<SourceFile> = Vec::new();
        let staged = self.readonly(&["ls-files", "-s", "--cached", "-z"])?;
        let mut seen = HashSet::new();
        for rec in z_split(&staged) {
            let Some((meta, rel)) = rec.split_once('\t') else {
                continue;
            };
            let mut parts = meta.split(' ');
            let mode = parts.next().unwrap_or("").to_string();
            let blob = parts.next().unwrap_or("").to_string();
            if !seen.insert(rel.to_string()) {
                continue;
            }
            files.push(SourceFile {
                rel: rel.to_string(),
                mode,
                key: blob,
                untracked: false,
                modified: false,
                dirty: false,
            });
        }
        let deleted: HashSet<String> = z_split(&self.readonly(&["ls-files", "-z", "-d"])?)
            .map(str::to_string)
            .collect();
        files.retain(|f| !deleted.contains(&f.rel));
        let modified: HashSet<String> = z_split(&self.readonly(&["ls-files", "-z", "-m"])?)
            .map(str::to_string)
            .collect();
        let others = self.readonly(&["ls-files", "-z", "--others", "--exclude-standard"])?;
        for rel in z_split(&others) {
            if rel.ends_with('/') {
                continue;
            }
            files.push(SourceFile {
                rel: rel.to_string(),
                mode: "100644".into(),
                key: String::new(),
                untracked: true,
                modified: true,
                dirty: true,
            });
        }
        let changed: HashSet<String> = self.changed_vs_head().into_iter().collect();
        for f in &mut files {
            if modified.contains(&f.rel) {
                f.modified = true;
            }
            if f.modified || changed.contains(&f.rel) {
                f.dirty = true;
            }
        }
        Ok(files)
    }

    /// `HEAD`'s tree object IDs by directory (`""` is the top).
    pub fn tree_ids(&self) -> HashMap<String, String> {
        let mut out = HashMap::new();
        if let Ok(top) = self.readonly(&["rev-parse", "HEAD^{tree}"]) {
            let top = top.trim();
            if !top.is_empty() {
                out.insert(String::new(), top.to_string());
            }
        }
        let Ok(s) = self.readonly(&["ls-tree", "-r", "-t", "-z", "HEAD"]) else {
            return out;
        };
        for rec in z_split(&s) {
            let Some((meta, rel)) = rec.split_once('\t') else {
                continue;
            };
            let mut parts = meta.split(' ');
            let _mode = parts.next();
            if parts.next() == Some("tree")
                && let Some(id) = parts.next()
            {
                out.insert(rel.to_string(), id.to_string());
            }
        }
        out
    }

    /// How many revisions `to` is ahead of `from` (`0` when unknown).
    pub fn revisions_between(&self, from: &str, to: &str) -> usize {
        if from.trim().is_empty()
            || to.trim().is_empty()
            || from.trim().starts_with('-')
            || to.trim().starts_with('-')
        {
            return 0;
        }
        let range = format!("{}..{}", from.trim(), to.trim());
        self.readonly(&["rev-list", "--count", "--end-of-options", &range, "--"])
            .ok()
            .and_then(|s| s.trim().parse().ok())
            .unwrap_or(0)
    }

    /// Files touched by each of the last `limit` non-merge revisions.
    pub fn recent_touched_files(&self, limit: usize) -> Vec<Vec<String>> {
        let limit_str = limit.to_string();
        let Ok(s) = self.readonly(&[
            "log",
            "--no-merges",
            "--name-only",
            "--format=%x01",
            "-n",
            &limit_str,
        ]) else {
            return Vec::new();
        };
        s.split('\x01')
            .map(|c| {
                c.lines()
                    .map(str::trim)
                    .filter(|l| !l.is_empty())
                    .map(str::to_string)
                    .collect::<Vec<_>>()
            })
            .filter(|c: &Vec<String>| !c.is_empty())
            .collect()
    }

    /// Recent non-merge revisions across all lines since an RFC 3339 timestamp
    /// (used by dream digests).
    pub fn recent_revisions_since(
        &self,
        since_rfc3339: &str,
        limit: usize,
    ) -> Vec<RevisionSummary> {
        let since_arg = format!("--since={}", since_rfc3339.trim());
        let limit_str = limit.to_string();
        let Ok(s) = self.readonly(&[
            "log",
            "--branches",
            "--no-merges",
            &since_arg,
            "-n",
            &limit_str,
            "--format=%H%x09%s",
        ]) else {
            return Vec::new();
        };
        s.lines()
            .filter_map(|l| l.split_once('\t'))
            .map(|(id, subject)| RevisionSummary {
                id: id.to_string(),
                subject: subject.to_string(),
            })
            .collect()
    }

    /// Newest revision ID touching each relative path in `rel_paths` within the
    /// last `limit` revisions (used by dream staleness checks).
    pub fn last_revisions_for_paths(
        &self,
        rel_paths: &[String],
        limit: usize,
    ) -> HashMap<String, String> {
        let mut last = HashMap::new();
        if rel_paths.is_empty() {
            return last;
        }
        let limit_str = limit.to_string();
        let mut args = vec![
            "log",
            "-n",
            limit_str.as_str(),
            "--format=%x00%H",
            "--name-only",
            "--",
        ];
        args.extend(rel_paths.iter().map(String::as_str));
        let Ok(log) = self.readonly(&args) else {
            return last;
        };
        let mut rev = String::new();
        for line in log.lines() {
            if let Some(h) = line.strip_prefix('\0') {
                rev = h.to_string();
            } else if !line.is_empty() && !rev.is_empty() {
                last.entry(line.to_string()).or_insert_with(|| rev.clone());
            }
        }
        last
    }

    /// Unfiltered object hashing (`git hash-object --no-filters --stdin-paths`)
    /// over relative paths the caller already verified are safe regular files.
    /// Does NOT run clean filters.
    pub fn hash_paths_no_filters(&self, paths: &[String]) -> Vec<String> {
        let mut keys = Vec::with_capacity(paths.len());
        while keys.len() < paths.len() {
            let rest = &paths[keys.len()..];
            let got = self.hash_objects_batch(rest).unwrap_or_default();
            let n = got.len();
            keys.extend(got);
            if n < rest.len() {
                keys.push(String::new());
            }
        }
        keys
    }

    fn hash_objects_batch(&self, paths: &[String]) -> Result<Vec<String>> {
        let mut cmd = base_git_cmd(&self.root);
        cmd.args([
            "-c",
            "core.quotePath=false",
            "-c",
            "core.fsmonitor=false",
            "hash-object",
            "--no-filters",
            "--stdin-paths",
        ])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
        let mut child = cmd.spawn().context("spawning git hash-object")?;
        let mut stdin = child.stdin.take().context("git hash-object stdin")?;
        let input: String = paths.iter().map(|p| format!("{p}\n")).collect();
        let writer = std::thread::spawn(move || {
            let _ = stdin.write_all(input.as_bytes());
        });
        let out = child.wait_with_output()?;
        let _ = writer.join();
        let s = String::from_utf8_lossy(&out.stdout);
        Ok(s.lines().map(str::to_string).collect())
    }

    /// Object hash of one relative file with git's configured filters applied
    /// (line endings, LFS), matching index keys (used by `agent-index` remote
    /// and freshness checks).
    ///
    /// **Filter note:** invokes `git hash-object -- <rel>`, which can execute
    /// locally configured clean filters (`filter.<name>.clean` in local
    /// `.git/config`).
    pub fn hash_file_with_filters(&self, rel_path: &Path) -> Option<String> {
        let mut cmd = base_git_cmd(&self.root);
        cmd.args([
            "-c",
            "core.quotePath=false",
            "-c",
            "core.fsmonitor=false",
            "hash-object",
            "--",
        ])
        .arg(rel_path);
        let out = run_output(cmd, self.timeout, "git hash-object").ok()?;
        out.status
            .success()
            .then(|| String::from_utf8_lossy(&out.stdout).trim().to_string())
    }

    /// Returns the subset of `paths` ignored by git (`git check-ignore --stdin -z`).
    /// Tracked files are never reported as ignored.
    pub fn check_ignored_batch(&self, paths: &[PathBuf]) -> BTreeSet<PathBuf> {
        let mut out = BTreeSet::new();
        if paths.is_empty() {
            return out;
        }
        let mut cmd = base_git_cmd(&self.root);
        cmd.args([
            "-c",
            "core.quotePath=false",
            "-c",
            "core.fsmonitor=false",
            "check-ignore",
            "--stdin",
            "-z",
        ])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null());
        let Ok(mut child) = cmd.spawn() else {
            return out;
        };
        if let Some(mut stdin) = child.stdin.take() {
            let mut buf = Vec::new();
            for p in paths {
                buf.extend_from_slice(p.as_os_str().as_encoded_bytes());
                buf.push(0);
            }
            let _ = stdin.write_all(&buf);
        }
        let Ok(o) = child.wait_with_output() else {
            return out;
        };
        for p in o.stdout.split(|b| *b == 0).filter(|p| !p.is_empty()) {
            out.insert(PathBuf::from(String::from_utf8_lossy(p).into_owned()));
        }
        out
    }

    /// Raw `git status --porcelain=v1` output (used by dream host-state
    /// snapshots).
    ///
    /// **Filter note:** `git status` can invoke locally configured clean
    /// filters (`filter.<name>.clean` in local `.git/config`).
    pub fn status_porcelain(&self) -> Result<String> {
        self.readonly(&["status", "--porcelain=v1"])
    }

    /// Raw `git worktree list --porcelain` output (used by dream host-state
    /// snapshots).
    pub fn list_worktrees_porcelain(&self) -> Result<String> {
        self.readonly(&["worktree", "list", "--porcelain"])
    }

    /// Raw `git stash list` output (used by dream host-state snapshots).
    pub fn list_stashes(&self) -> Result<String> {
        self.readonly(&["stash", "list"])
    }

    /// Formatted `git for-each-ref` output over `patterns`.
    pub fn list_refs(&self, format: &str, patterns: &[&str]) -> Result<String> {
        let fmt_arg = format!("--format={format}");
        let mut args = vec!["for-each-ref", fmt_arg.as_str()];
        args.extend_from_slice(patterns);
        self.readonly(&args)
    }

    /// Runs `git grep` with the supplied read-only arguments. Returns
    /// `Ok(Some(stdout))` on match (exit 0), `Ok(None)` on no matches (exit 1),
    /// and `Err` on other exit codes or timeout.
    pub fn grep_revision(&self, grep_args: &[&str]) -> Result<Option<String>> {
        let mut args = Vec::with_capacity(grep_args.len() + 1);
        args.push("grep");
        args.extend_from_slice(grep_args);
        let label = format!("git {}", args.join(" "));
        let out = run_output(readonly_cmd(&self.root, &args), self.timeout, &label)?;
        match out.status.code() {
            Some(0) => Ok(Some(String::from_utf8_lossy(&out.stdout).into_owned())),
            Some(1) => Ok(None),
            _ => bail!(
                "{label} in {}: {}",
                self.root.display(),
                String::from_utf8_lossy(&out.stderr).trim()
            ),
        }
    }
}

impl Source for GitSource {
    fn backend(&self) -> BackendKind {
        BackendKind::Git
    }

    fn root(&self) -> &Path {
        &self.root
    }

    fn remote_url(&self) -> String {
        self.readonly(&["config", "--get", "remote.origin.url"])
            .ok()
            .map(|u| normalize_remote(&u))
            .unwrap_or_default()
    }

    fn resolve_revision(&self, rev: &str) -> Result<ResolvedRevision> {
        let raw = rev.trim();
        if raw.is_empty() {
            bail!("revision cannot be empty");
        }
        if raw.starts_with('-') {
            bail!("invalid revision {raw:?}: revision cannot start with '-'");
        }
        let spec = format!("{raw}^{{commit}}");
        let raw_id = self
            .readonly(&["rev-parse", "--verify", "--end-of-options", &spec])
            .map_err(|e| {
                anyhow::anyhow!(
                    "revision {raw:?} not found in {:?}: {e}",
                    self.root.display().to_string()
                )
            })?;
        let id = check_revision_id(&raw_id, "revision")?;
        let subject = self
            .readonly(&["log", "-1", "--format=%s", "--end-of-options", &id, "--"])
            .context("reading revision subject")?
            .trim()
            .to_string();
        Ok(ResolvedRevision { id, subject })
    }

    fn validate_line(&self, line: &str) -> Result<()> {
        if line.is_empty() || line.starts_with('-') {
            bail!("invalid line name {line:?}");
        }
        let mut cmd = base_git_cmd(&self.root);
        cmd.args([
            "-c",
            "core.fsmonitor=false",
            "check-ref-format",
            "--branch",
            line,
        ]);
        let out = run_output(cmd, self.timeout, "git check-ref-format --branch")?;
        if !out.status.success() {
            bail!(
                "invalid line name {line:?}: {}",
                String::from_utf8_lossy(&out.stderr).trim()
            );
        }
        Ok(())
    }

    fn line_exists(&self, line: &str) -> bool {
        if self.validate_line(line).is_err() {
            return false;
        }
        let local_ref = format!("refs/heads/{line}");
        let remote_ref = format!("refs/remotes/origin/{line}");
        self.ref_exists(&local_ref) || self.ref_exists(&remote_ref)
    }

    fn revision_on_line(&self, revision: &str, line: &str) -> Result<bool> {
        let rev_id = check_revision_id(revision, "revision")?;
        self.validate_line(line)?;
        let local_ref = format!("refs/heads/{line}");
        let remote_ref = format!("refs/remotes/origin/{line}");
        let has_local = self.ref_exists(&local_ref);
        let has_remote = self.ref_exists(&remote_ref);
        if !has_local && !has_remote {
            bail!(
                "line {line:?} not found in {:?} (neither {local_ref} nor {remote_ref} exists)",
                self.root.display().to_string()
            );
        }
        let on_local = has_local && self.contains(&rev_id, &local_ref)?;
        let on_remote = !on_local && has_remote && self.contains(&rev_id, &remote_ref)?;
        Ok(on_local || on_remote)
    }

    fn is_published(&self, revision: &str) -> Result<bool> {
        let rev_id = check_revision_id(revision, "revision")?;
        // No network traffic: inspect local remote-tracking refs under origin/*.
        let rbranches = self
            .readonly(&[
                "branch",
                "-r",
                "--contains",
                &rev_id,
                "--format=%(refname:short)",
            ])
            .unwrap_or_default();
        Ok(rbranches.lines().any(|line| {
            let l = line.trim();
            l.starts_with("origin/") && l != "origin/HEAD"
        }))
    }

    fn published_default_line(&self) -> Result<PublishedLine> {
        let full_ref = if let Ok(sym) = self.readonly(&["symbolic-ref", "refs/remotes/origin/HEAD"])
        {
            let trimmed = sym.trim();
            if !trimmed.is_empty() && self.ref_exists(trimmed) {
                trimmed.to_string()
            } else {
                self.fallback_origin_default()?
            }
        } else {
            self.fallback_origin_default()?
        };

        let tip_spec = format!("{full_ref}^{{commit}}");
        let raw_tip = self
            .readonly(&["rev-parse", "--verify", "--end-of-options", &tip_spec])
            .with_context(|| format!("resolving tip of {full_ref}"))?;
        let tip = check_revision_id(&raw_tip, "published default tip")?;

        let name = full_ref
            .strip_prefix("refs/remotes/")
            .unwrap_or(&full_ref)
            .to_string();
        Ok(PublishedLine { name, tip })
    }

    fn contains(&self, ancestor: &str, descendant: &str) -> Result<bool> {
        let anc = ancestor.trim();
        let desc = descendant.trim();
        if anc.is_empty() || anc.starts_with('-') {
            bail!("invalid ancestor revision {anc:?}");
        }
        if desc.is_empty() || desc.starts_with('-') {
            bail!("invalid descendant revision {desc:?}");
        }
        let out = run_output(
            readonly_cmd(
                &self.root,
                &["merge-base", "--is-ancestor", "--end-of-options", anc, desc],
            ),
            self.timeout,
            "git merge-base --is-ancestor",
        )?;
        match out.status.code() {
            Some(0) => Ok(true),
            Some(1) => Ok(false),
            _ => bail!(
                "git merge-base --is-ancestor {anc} {desc} in {}: {}",
                self.root.display(),
                String::from_utf8_lossy(&out.stderr).trim()
            ),
        }
    }

    /// Samples `HEAD` revision, `git status --porcelain --untracked-files=normal`,
    /// and `git ls-files -v -z` (for `skip-worktree` `S` and `assume-unchanged`
    /// lowercase tags).
    ///
    /// **Filter note:** `git status` can invoke locally configured clean
    /// filters (`filter.<name>.clean` in local `.git/config`, not tracked repo
    /// content). Never runs network operations.
    fn worktree_state(&self) -> Result<WorktreeState> {
        let raw_id = self
            .readonly(&["rev-parse", "--verify", "HEAD^{commit}"])
            .with_context(|| {
                format!(
                    "reading HEAD revision in {:?}",
                    self.root.display().to_string()
                )
            })?;
        let revision = check_revision_id(&raw_id, "HEAD revision")?;
        let status = self
            .readonly(&["status", "--porcelain", "--untracked-files=normal"])
            .with_context(|| {
                format!(
                    "checking local changes in {:?}",
                    self.root.display().to_string()
                )
            })?;
        let mut has_local_changes = status.lines().any(|l| !l.is_empty());
        if !has_local_changes {
            let ls = self.readonly(&["ls-files", "-v", "-z"]).with_context(|| {
                format!(
                    "checking work-tree index flags in {:?}",
                    self.root.display().to_string()
                )
            })?;
            has_local_changes = ls.split('\0').any(|entry| {
                entry
                    .as_bytes()
                    .first()
                    .is_some_and(|&b| b == b'S' || b.is_ascii_lowercase())
            });
        }
        Ok(WorktreeState {
            revision,
            has_local_changes,
        })
    }

    fn refresh(&self, _person: &PersonOnly) -> Result<()> {
        let mut cmd = base_git_cmd(&self.root);
        cmd.args([
            "-c",
            "core.quotePath=false",
            "-c",
            "core.fsmonitor=false",
            "fetch",
            "origin",
        ]);
        let out = run_output(cmd, self.timeout, "git fetch origin")?;
        if !out.status.success() {
            bail!(
                "git fetch origin in {}: {}",
                self.root.display(),
                String::from_utf8_lossy(&out.stderr).trim()
            );
        }
        Ok(())
    }

    fn has_revision(&self, rev: &str) -> bool {
        let raw = rev.trim();
        if raw.is_empty() || raw.starts_with('-') {
            return false;
        }
        let spec = format!("{raw}^{{commit}}");
        let out = run_output(
            readonly_cmd(&self.root, &["cat-file", "-e", "--end-of-options", &spec]),
            self.timeout,
            "git cat-file -e",
        );
        out.is_ok_and(|o| o.status.success())
    }

    fn is_ignored(&self, path: &Path) -> bool {
        let mut cmd = base_git_cmd(&self.root);
        cmd.args([
            "-c",
            "core.quotePath=false",
            "-c",
            "core.fsmonitor=false",
            "check-ignore",
            "-q",
            "--no-index",
            "--",
        ])
        .arg(path)
        .stdout(Stdio::null())
        .stderr(Stdio::null());
        cmd.status().is_ok_and(|s| s.success())
    }
}
