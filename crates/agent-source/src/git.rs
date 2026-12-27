//! Git backend for [`crate::Source`].
//!
//! Every subprocess invocation passes through [`base_git_cmd`], enforcing one
//! uniform safety boundary:
//! - strips every `GIT_*` environment variable from the caller's environment;
//! - sets `GIT_OPTIONAL_LOCKS=0`, `GIT_TERMINAL_PROMPT=0`,
//!   `GIT_NO_REPLACE_OBJECTS=1` (replace refs can't forge ancestry; the
//!   deprecated `.git/info/grafts` file is outside what we can switch off),
//!   and `--no-pager`;
//! - reads set `GIT_NO_LAZY_FETCH=1` (writes too): only refresh reaches the
//!   network. A partial clone gets exact-only rename detection, and isn't
//!   opened with a git older than [`MIN_GIT_NO_LAZY_FETCH`];
//! - a failure is never a "no": every call whose answer can be "none" says
//!   so only when git does (an exit code that means none, checked on its
//!   own), and returns `Err` for a timeout or any other failure;
//! - sets `-c core.fsmonitor=false`, `-c core.quotePath=false`,
//!   `-c log.showSignature=false`, and `-c diff.external=` on read-only calls,
//!   plus `--no-ext-diff` / `--no-textconv` on `diff` and `--no-textconv` on
//!   `grep`;
//! - passes `--end-of-options` before every user-supplied revision;
//! - validates line names with `git check-ref-format --branch`;
//! - enforces named wall-clock deadlines ([`LOCAL_OP_TIMEOUT`] /
//!   [`REFRESH_TIMEOUT`]) with a waiter thread + `recv_timeout` (no polling)
//!   and kills the child's process group on timeout;
//! - never runs network operations except [`GitSource::refresh`], which
//!   requires a [`crate::PersonOnly`] capability.
//!
//! Configured-program hook sweep:
//! - `gpg.program` / `gpg.<format>.program` (`log` / `show` / `stash list`):
//!   neutralised by `-c log.showSignature=false`.
//! - `diff.external` and `diff.<driver>.textconv`: neutralised by
//!   `-c diff.external=`, `--no-ext-diff`, and `--no-textconv`.
//! - `core.pager` / `pager.*`: neutralised by `--no-pager` (plus non-TTY
//!   piped stdout).
//! - `core.fsmonitor`: neutralised by `-c core.fsmonitor=false`.
//! - `core.hooksPath`: no read runs a hook; the writes ([`GitWriter`]) run
//!   the repo's own hooks on purpose (see `write.rs`).
//! - `core.sshCommand` / `credential.helper`: only reachable through
//!   [`GitSource::refresh`], gated by [`crate::PersonOnly`]. A configured
//!   `core.sshCommand` runs there on purpose (refresh is person-only);
//!   without one, ssh runs with `BatchMode=yes`.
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
use std::io::{Read, Write as _};
use std::path::{Path, PathBuf};
use std::process::{Command, Output, Stdio};
use std::time::Duration;

use anyhow::{Context as _, Result, bail};

use crate::{
    BackendKind, CommitMessage, CommitMessages, PersonOnly, PublishedLine, RangeCommits,
    ResolvedRevision, RevisionSummary, Source, SourceFile, WorktreeState,
};

/// `%b` without its trailer block: the trailing lines git printed as the
/// commit's trailers (`raw_trailers`, folded as written) and the blank lines
/// before them, trimmed.
fn body_without_trailers(body: &str, raw_trailers: &str) -> String {
    let trailer_lines: HashSet<&str> = raw_trailers
        .lines()
        .map(str::trim_end)
        .filter(|l| !l.is_empty())
        .collect();
    let mut lines: Vec<&str> = body.lines().collect();
    if !trailer_lines.is_empty() {
        while let Some(last) = lines.last() {
            let l = last.trim_end();
            if l.is_empty() || trailer_lines.contains(l) {
                lines.pop();
            } else {
                break;
            }
        }
    }
    lines.join("\n").trim().to_string()
}

/// `Key: value` lines of `%(trailers:only,unfold)`, in order.
fn parse_trailers(unfolded: &str) -> Vec<(String, String)> {
    unfolded
        .lines()
        .filter_map(|l| l.split_once(':'))
        .map(|(k, v)| (k.trim().to_string(), v.trim().to_string()))
        .filter(|(k, _)| !k.is_empty())
        .collect()
}

mod linked;
mod write;
pub use linked::claimed_main_checkout;
pub use write::{GitWriter, PlumbingCommitOutcome, PlumbingFileUpdate, WRITE_OP_TIMEOUT};

/// One blob entry in a git tree (`git ls-tree -r -z`), carrying both its file
/// mode (e.g. `"100644"`, `"100755"`, `"120000"`) and object ID.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BlobEntry {
    pub mode: String,
    pub oid: String,
}

/// Default wall-clock deadline for local read-only git probes (`open`,
/// `rev-parse`, ancestry, status, batch hash/ignore, etc.).
pub const LOCAL_OP_TIMEOUT: Duration = Duration::from_secs(15);

/// Default wall-clock deadline for explicit person-only network refreshes
/// (`git fetch origin`).
pub const REFRESH_TIMEOUT: Duration = Duration::from_secs(60);

/// The most of one stream a listing keeps (dream surveys and greps over
/// trees people work in): git's further output is read and dropped.
pub const LISTING_CAP: usize = 2 * 1024 * 1024;

/// Typed timeout marker so batch fallbacks stop immediately on a deadline
/// instead of retrying timed-out commands.
#[derive(Debug)]
struct GitTimeoutError(String);

impl std::fmt::Display for GitTimeoutError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for GitTimeoutError {}

/// Whether `err` (from any call here) is a command that ran out of its time,
/// as opposed to one git refused: a caller with a budget says so.
pub fn is_timeout_err(err: &anyhow::Error) -> bool {
    err.chain()
        .any(|e| e.downcast_ref::<GitTimeoutError>().is_some())
}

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

/// Builds a `git --no-pager -C <dir>` command with every `GIT_*` environment
/// variable removed from the inherited environment, `GIT_OPTIONAL_LOCKS=0`,
/// `GIT_TERMINAL_PROMPT=0`, `GIT_NO_REPLACE_OBJECTS=1`, and null stdin.
fn base_git_cmd(dir: &Path) -> Command {
    let mut cmd = Command::new("git");
    for (k, _) in std::env::vars_os() {
        if k.to_string_lossy().starts_with("GIT_") {
            cmd.env_remove(k);
        }
    }
    // Replace refs (`git replace`, `--graft`) can rewrite what a commit's
    // parents are, and so forge ancestry in a containment check: they are
    // ignored. `.git/info/grafts` (deprecated) is outside what an
    // environment variable can switch off.
    cmd.arg("--no-pager")
        .arg("-C")
        .arg(dir)
        .env("GIT_OPTIONAL_LOCKS", "0")
        .env("GIT_TERMINAL_PROMPT", "0")
        .env("GIT_NO_REPLACE_OBJECTS", "1")
        .stdin(Stdio::null());
    cmd
}

/// Kills the child's entire process group (`pgid == pid` because the child was
/// spawned with `process_group(0)` on Unix).
fn kill_process_group(pid: u32) {
    #[cfg(unix)]
    {
        if let Ok(pgid) = libc::pid_t::try_from(pid)
            && pgid > 0
        {
            // SAFETY: sending SIGKILL to a process group we spawned in its own
            // group via CommandExt::process_group(0).
            unsafe {
                let _ = libc::killpg(pgid, libc::SIGKILL);
            }
        }
    }
    #[cfg(not(unix))]
    {
        let _ = pid;
    }
}

/// Runs `cmd` to completion with a mandatory wall-clock `timeout` and optional
/// piped `stdin_bytes`.
///
/// Spawns git in its own process group (`process_group(0)` on Unix) and waits
/// via a dedicated waiter thread + `mpsc::Receiver::recv_timeout` (no polling).
/// The one deadline covers git's exit and the end of its output: a
/// descendant that outlives git and holds a pipe open is a timeout too. On
/// timeout it kills the entire process group with `SIGKILL` and returns
/// without joining any thread; after a normal exit it kills the group as
/// well, to clear what git left behind.
fn run_output_with_stdin(
    cmd: Command,
    stdin_bytes: Option<Vec<u8>>,
    timeout: Duration,
    label: &str,
) -> Result<Output> {
    run_output_capped(cmd, stdin_bytes, timeout, label, usize::MAX)
}

/// Reads `r` to its end, keeping at most `cap` bytes (the rest is read and
/// dropped, so the child never blocks on a full pipe). When it drops any,
/// what it keeps ends at its last whole line, so no parser sees half a
/// record (or half a character).
pub(crate) fn drain_capped(mut r: impl Read, cap: usize) -> Vec<u8> {
    let mut out = Vec::new();
    let mut dropped = false;
    let mut buf = [0u8; 8192];
    loop {
        match r.read(&mut buf) {
            Ok(0) | Err(_) => break,
            Ok(n) => {
                let take = n.min(cap.saturating_sub(out.len()));
                dropped |= take < n;
                out.extend_from_slice(&buf[..take]);
            }
        }
    }
    if dropped {
        let keep = out.iter().rposition(|b| *b == b'\n').map_or(0, |i| i + 1);
        out.truncate(keep);
    }
    out
}

/// [`run_output_with_stdin`], keeping at most `cap` bytes of each of stdout
/// and stderr.
fn run_output_capped(
    mut cmd: Command,
    stdin_bytes: Option<Vec<u8>>,
    timeout: Duration,
    label: &str,
    cap: usize,
) -> Result<Output> {
    #[cfg(unix)]
    {
        use std::os::unix::process::CommandExt as _;
        cmd.process_group(0);
    }
    if stdin_bytes.is_some() {
        cmd.stdin(Stdio::piped());
    } else {
        cmd.stdin(Stdio::null());
    }
    let mut child = cmd
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .with_context(|| format!("spawning {label}"))?;
    let pid = child.id();
    let stdin = child.stdin.take();
    let stdout = child
        .stdout
        .take()
        .with_context(|| format!("capturing stdout for {label}"))?;
    let stderr = child
        .stderr
        .take()
        .with_context(|| format!("capturing stderr for {label}"))?;

    let deadline = std::time::Instant::now() + timeout;
    let timed_out = || {
        kill_process_group(pid);
        anyhow::Error::new(GitTimeoutError(format!(
            "{label} timed out after {timeout:?}"
        )))
    };
    // The writer is never joined: a descendant holding stdin unread would
    // block it, and git's exit (or the kill) ends what it waits on.
    if let (Some(mut s), Some(bytes)) = (stdin, stdin_bytes) {
        std::thread::spawn(move || {
            let _ = s.write_all(&bytes);
        });
    }
    // Each reader sends its stream when it reaches the end: the caller waits
    // for both within the same deadline, so a descendant that outlives git
    // and holds a pipe open can't hold the caller past it.
    let (stream_tx, stream_rx) = std::sync::mpsc::channel::<(bool, Vec<u8>)>();
    let err_tx = stream_tx.clone();
    std::thread::spawn(move || {
        let _ = stream_tx.send((true, drain_capped(stdout, cap)));
    });
    std::thread::spawn(move || {
        let _ = err_tx.send((false, drain_capped(stderr, cap)));
    });

    let (tx, rx) = std::sync::mpsc::sync_channel(1);
    std::thread::spawn(move || {
        let res = child.wait();
        let _ = tx.send(res);
    });

    let status = match rx.recv_timeout(timeout) {
        Ok(Ok(status)) => status,
        Ok(Err(e)) => {
            kill_process_group(pid);
            return Err(e).with_context(|| format!("waiting for {label}"));
        }
        Err(std::sync::mpsc::RecvTimeoutError::Timeout) => return Err(timed_out()),
        Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => {
            kill_process_group(pid);
            bail!("waiter thread exited unexpectedly while running {label}");
        }
    };
    let (mut stdout, mut stderr) = (None, None);
    while stdout.is_none() || stderr.is_none() {
        let left = deadline.saturating_duration_since(std::time::Instant::now());
        match stream_rx.recv_timeout(left) {
            Ok((true, b)) => stdout = Some(b),
            Ok((false, b)) => stderr = Some(b),
            Err(std::sync::mpsc::RecvTimeoutError::Timeout) => return Err(timed_out()),
            Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => {
                kill_process_group(pid);
                bail!("reader thread exited unexpectedly while running {label}");
            }
        }
    }
    // git is done: clear any descendant it left behind in its group.
    kill_process_group(pid);
    Ok(Output {
        status,
        stdout: stdout.unwrap_or_default(),
        stderr: stderr.unwrap_or_default(),
    })
}

fn run_output(cmd: Command, timeout: Duration, label: &str) -> Result<Output> {
    run_output_with_stdin(cmd, None, timeout, label)
}

/// Runs two read-only git commands piped directly (`producer | consumer`)
/// under one shared wall-clock `timeout` with zero RAM buffering of the
/// intermediate stream. Both processes run in their own process groups and are
/// killed with `SIGKILL` on timeout or after normal exit. A non-zero exit from
/// either process, a timeout, or output exceeding `stdout_cap` is always `Err`.
#[allow(clippy::too_many_arguments)]
fn run_piped_git(
    dir: &Path,
    mut producer_cmd: Command,
    producer_stdin: Option<Vec<u8>>,
    producer_label: &str,
    mut consumer_cmd: Command,
    consumer_label: &str,
    timeout: Duration,
    stdout_cap: usize,
) -> Result<Vec<u8>> {
    #[cfg(unix)]
    {
        use std::os::unix::process::CommandExt as _;
        producer_cmd.process_group(0);
        consumer_cmd.process_group(0);
    }
    if producer_stdin.is_some() {
        producer_cmd.stdin(Stdio::piped());
    } else {
        producer_cmd.stdin(Stdio::null());
    }
    producer_cmd.stdout(Stdio::piped()).stderr(Stdio::piped());
    let mut producer = producer_cmd
        .spawn()
        .with_context(|| format!("spawning {producer_label}"))?;
    drop(producer_cmd);
    let producer_pid = producer.id();
    let p_stdin = producer.stdin.take();
    let p_stdout = producer
        .stdout
        .take()
        .with_context(|| format!("capturing stdout for {producer_label}"))?;
    let p_stderr = producer
        .stderr
        .take()
        .with_context(|| format!("capturing stderr for {producer_label}"))?;

    consumer_cmd
        .stdin(Stdio::from(p_stdout))
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    let mut consumer = match consumer_cmd.spawn() {
        Ok(c) => c,
        Err(e) => {
            drop(consumer_cmd);
            kill_process_group(producer_pid);
            let _ = producer.wait();
            return Err(e).with_context(|| format!("spawning {consumer_label}"));
        }
    };
    // Close our parent copy of the producer->consumer pipe read end right away
    // so an early consumer exit delivers SIGPIPE/EPIPE to the producer instead
    // of blocking the producer until timeout.
    drop(consumer_cmd);
    let consumer_pid = consumer.id();
    let c_stdout = consumer
        .stdout
        .take()
        .with_context(|| format!("capturing stdout for {consumer_label}"))?;
    let c_stderr = consumer
        .stderr
        .take()
        .with_context(|| format!("capturing stderr for {consumer_label}"))?;

    let deadline = std::time::Instant::now() + timeout;
    let kill_both = || {
        kill_process_group(producer_pid);
        kill_process_group(consumer_pid);
    };
    let timed_out = || {
        kill_both();
        anyhow::Error::new(GitTimeoutError(format!(
            "{producer_label} | {consumer_label} timed out after {timeout:?}"
        )))
    };

    if let (Some(mut s), Some(bytes)) = (p_stdin, producer_stdin) {
        std::thread::spawn(move || {
            let _ = s.write_all(&bytes);
        });
    }

    #[derive(Clone, Copy)]
    enum StreamKind {
        ConsumerStdout,
        ProducerStderr,
        ConsumerStderr,
    }
    const STDERR_CAP: usize = 64 * 1024;
    let (stream_tx, stream_rx) = std::sync::mpsc::channel::<(StreamKind, Vec<u8>, bool)>();
    let drain_with_flag = |mut r: Box<dyn Read + Send>, cap: usize| -> (Vec<u8>, bool) {
        let mut out = Vec::new();
        let mut dropped = false;
        let mut buf = [0u8; 8192];
        loop {
            match r.read(&mut buf) {
                Ok(0) | Err(_) => break,
                Ok(n) => {
                    let take = n.min(cap.saturating_sub(out.len()));
                    dropped |= take < n;
                    out.extend_from_slice(&buf[..take]);
                }
            }
        }
        (out, dropped)
    };
    {
        let tx = stream_tx.clone();
        std::thread::spawn(move || {
            let (b, dropped) = drain_with_flag(Box::new(c_stdout), stdout_cap);
            let _ = tx.send((StreamKind::ConsumerStdout, b, dropped));
        });
    }
    {
        let tx = stream_tx.clone();
        std::thread::spawn(move || {
            let (b, dropped) = drain_with_flag(Box::new(p_stderr), STDERR_CAP);
            let _ = tx.send((StreamKind::ProducerStderr, b, dropped));
        });
    }
    {
        let tx = stream_tx;
        std::thread::spawn(move || {
            let (b, dropped) = drain_with_flag(Box::new(c_stderr), STDERR_CAP);
            let _ = tx.send((StreamKind::ConsumerStderr, b, dropped));
        });
    }

    #[derive(Clone, Copy)]
    enum ProcKind {
        Producer,
        Consumer,
    }
    let (wait_tx, wait_rx) =
        std::sync::mpsc::channel::<(ProcKind, std::io::Result<std::process::ExitStatus>)>();
    {
        let tx = wait_tx.clone();
        std::thread::spawn(move || {
            let _ = tx.send((ProcKind::Producer, producer.wait()));
        });
    }
    {
        let tx = wait_tx;
        std::thread::spawn(move || {
            let _ = tx.send((ProcKind::Consumer, consumer.wait()));
        });
    }

    let (mut p_status, mut c_status) = (None, None);
    while p_status.is_none() || c_status.is_none() {
        let left = deadline.saturating_duration_since(std::time::Instant::now());
        match wait_rx.recv_timeout(left) {
            Ok((ProcKind::Producer, Ok(st))) => p_status = Some(st),
            Ok((ProcKind::Consumer, Ok(st))) => c_status = Some(st),
            Ok((kind, Err(e))) => {
                kill_both();
                let lbl = match kind {
                    ProcKind::Producer => producer_label,
                    ProcKind::Consumer => consumer_label,
                };
                return Err(e).with_context(|| format!("waiting for {lbl}"));
            }
            Err(std::sync::mpsc::RecvTimeoutError::Timeout) => return Err(timed_out()),
            Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => {
                kill_both();
                bail!(
                    "waiter thread exited unexpectedly while running {producer_label} | {consumer_label}"
                );
            }
        }
    }

    let (mut c_out, mut c_out_truncated) = (None, false);
    let mut p_err = None;
    let mut c_err = None;
    while c_out.is_none() || p_err.is_none() || c_err.is_none() {
        let left = deadline.saturating_duration_since(std::time::Instant::now());
        match stream_rx.recv_timeout(left) {
            Ok((StreamKind::ConsumerStdout, b, dropped)) => {
                c_out = Some(b);
                c_out_truncated = dropped;
            }
            Ok((StreamKind::ProducerStderr, b, _)) => p_err = Some(b),
            Ok((StreamKind::ConsumerStderr, b, _)) => c_err = Some(b),
            Err(std::sync::mpsc::RecvTimeoutError::Timeout) => return Err(timed_out()),
            Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => {
                kill_both();
                bail!(
                    "reader thread exited unexpectedly while running {producer_label} | {consumer_label}"
                );
            }
        }
    }

    kill_both();
    let p_status = p_status.expect("producer status collected");
    let c_status = c_status.expect("consumer status collected");
    let p_err = p_err.unwrap_or_default();
    let c_err = c_err.unwrap_or_default();
    let c_out = c_out.unwrap_or_default();

    // If the consumer failed and the producer either succeeded or died from
    // SIGPIPE / broken pipe (caused by the consumer exiting early), report the
    // consumer's error instead of masking it with the producer's broken pipe.
    #[cfg(unix)]
    let producer_broken_pipe = {
        use std::os::unix::process::ExitStatusExt as _;
        p_status.signal() == Some(libc::SIGPIPE)
            || p_status.code() == Some(128 + libc::SIGPIPE)
            || String::from_utf8_lossy(&p_err).contains("Broken pipe")
    };
    #[cfg(not(unix))]
    let producer_broken_pipe = String::from_utf8_lossy(&p_err).contains("Broken pipe");

    if !c_status.success() && (p_status.success() || producer_broken_pipe) {
        return Err(read_failed(
            consumer_label,
            dir,
            &Output {
                status: c_status,
                stdout: Vec::new(),
                stderr: c_err,
            },
        ));
    }
    if !p_status.success() {
        return Err(read_failed(
            producer_label,
            dir,
            &Output {
                status: p_status,
                stdout: Vec::new(),
                stderr: p_err,
            },
        ));
    }
    if !c_status.success() {
        return Err(read_failed(
            consumer_label,
            dir,
            &Output {
                status: c_status,
                stdout: Vec::new(),
                stderr: c_err,
            },
        ));
    }
    if c_out_truncated {
        bail!(
            "{producer_label} | {consumer_label} output exceeded {stdout_cap} bytes in {}",
            dir.display()
        );
    }
    Ok(c_out)
}

/// The oldest git that honours `GIT_NO_LAZY_FETCH`: git's 2.45.0 release
/// notes add `git --no-lazy-fetch`, which git(1) defines as "equivalent to
/// setting the GIT_NO_LAZY_FETCH environment variable to 1". An older git
/// ignores the variable silently, so a partial clone isn't read with one.
pub const MIN_GIT_NO_LAZY_FETCH: (u32, u32, u32) = (2, 45, 0);

/// Parses `git --version` output (`git version 2.54.0 (Apple Git-154)`):
/// the leading dotted numbers of the version word only (`2.45.0.windows.1`
/// is 2.45.0; `2.45` is 2.45.0), never digits from what follows it.
pub(crate) fn parse_git_version(s: &str) -> Option<(u32, u32, u32)> {
    let word = s
        .trim()
        .strip_prefix("git version ")?
        .split_whitespace()
        .next()?;
    let mut parts = word
        .split('.')
        .map_while(|p| (!p.is_empty() && p.bytes().all(|b| b.is_ascii_digit())).then_some(p))
        .map(|p| p.parse::<u32>().ok());
    Some((
        parts.next()??,
        parts.next()??,
        parts.next().flatten().unwrap_or(0),
    ))
}

/// `Err` when git `v` is older than [`MIN_GIT_NO_LAZY_FETCH`], so would
/// ignore `GIT_NO_LAZY_FETCH` and fetch.
pub(crate) fn honours_no_lazy_fetch(v: (u32, u32, u32)) -> Result<()> {
    if v < MIN_GIT_NO_LAZY_FETCH {
        let (a, b, c) = MIN_GIT_NO_LAZY_FETCH;
        bail!(
            "git here is {}.{}.{}, older than {a}.{b}.{c}, the first to honour GIT_NO_LAZY_FETCH (upgrade git)",
            v.0,
            v.1,
            v.2
        );
    }
    Ok(())
}

/// This process's git version, kept once it is known: a failure (a
/// timeout, git missing) isn't kept, so the next caller asks again, within
/// its own `timeout`.
fn git_version(timeout: Duration) -> Result<(u32, u32, u32)> {
    static VERSION: std::sync::OnceLock<(u32, u32, u32)> = std::sync::OnceLock::new();
    if let Some(v) = VERSION.get() {
        return Ok(*v);
    }
    let mut cmd = base_git_cmd(Path::new("/"));
    cmd.arg("--version");
    let out = run_output(cmd, timeout, "git --version")?;
    let s = String::from_utf8_lossy(&out.stdout);
    if !out.status.success() {
        bail!(
            "git --version: {}",
            String::from_utf8_lossy(&out.stderr).trim()
        );
    }
    let v =
        parse_git_version(&s).with_context(|| format!("can't read git's version from {s:?}"))?;
    Ok(*VERSION.get_or_init(|| v))
}

/// What git (C-locale messages) says when a read needs an object a partial
/// clone lacks and won't fetch it: a blob it would have fetched (git 2.56+
/// exits 128 with "from promisor remote"; Apple Git 2.54.0 `git grep` prints
/// `error: '<rev>:<path>': unable to read <oid>` on stderr and exits 1 or 0),
/// a tree it can't read, and the warning it gives when lazy fetching is off.
/// git's words are the only signal it gives; `LC_MESSAGES=C` makes the match
/// as exact as it can be.
const MISSING_OBJECT_MESSAGES: &[&str] = &[
    "from promisor remote",
    "unable to read tree",
    "lazy fetching disabled",
];

fn stderr_reports_missing_object(stderr: &str) -> bool {
    MISSING_OBJECT_MESSAGES.iter().any(|m| stderr.contains(m))
        || stderr
            .lines()
            .any(|l| l.starts_with("error: ") && l.contains("': unable to read "))
}

/// A read failed on an object the repository doesn't hold (a partial
/// clone's, which reads never fetch): told from any other failure by
/// [`MISSING_OBJECT_MESSAGES`].
#[derive(Debug)]
struct MissingObject(String);

impl std::fmt::Display for MissingObject {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for MissingObject {}

/// Whether `err` is a read that failed only because the repository lacks an
/// object it would have had to fetch (a partial clone's blob or tree). A
/// timeout or any other failure is not. For the index, which can do without
/// a partial clone's old history; the task layer treats it as any error and
/// refuses.
pub fn is_missing_object_err(err: &anyhow::Error) -> bool {
    !is_timeout_err(err)
        && err
            .chain()
            .any(|e| e.downcast_ref::<MissingObject>().is_some())
}

/// The error for a read that exited non-zero: [`MissingObject`] when git
/// said an object it lacks would have to be fetched, a plain one otherwise.
fn read_failed(label: &str, dir: &Path, out: &Output) -> anyhow::Error {
    let stderr = String::from_utf8_lossy(&out.stderr);
    let msg = format!("{label} in {}: {}", dir.display(), stderr.trim());
    let missing = out.status.code() == Some(128) && stderr_reports_missing_object(&stderr);
    if missing {
        anyhow::Error::new(MissingObject(msg))
    } else {
        anyhow::anyhow!(msg)
    }
}

/// Parses `git grep` output. Under `GIT_NO_LAZY_FETCH=1`, newer git exits 128
/// with "from promisor remote", while Apple Git 2.54.0 logs
/// `error: '<rev>:<path>': unable to read <oid>` on stderr and exits 1 (no
/// match) or 0 (matches in other files); both surface as [`MissingObject`] so
/// a partial clone never silently reads as "no matches" or partial results.
pub(crate) fn parse_grep_output(label: &str, dir: &Path, out: &Output) -> Result<Option<String>> {
    let stderr = String::from_utf8_lossy(&out.stderr);
    match out.status.code() {
        Some(0) | Some(1) if stderr_reports_missing_object(&stderr) => {
            let msg = format!("{label} in {}: {}", dir.display(), stderr.trim());
            Err(anyhow::Error::new(MissingObject(msg)))
        }
        Some(0) => Ok(Some(String::from_utf8_lossy(&out.stdout).into_owned())),
        Some(1) => Ok(None),
        _ => Err(read_failed(label, dir, out)),
    }
}

fn readonly_cmd(dir: &Path, args: &[&str]) -> Command {
    let mut cmd = base_git_cmd(dir);
    // A read never reaches the network: a partial clone's missing object is
    // an error here, never fetched (only refresh, person-only, fetches).
    // git's messages in C, so a missing object is told by its words.
    cmd.env("GIT_NO_LAZY_FETCH", "1")
        .env_remove("LC_ALL")
        .env("LC_MESSAGES", "C");
    cmd.args([
        "-c",
        "core.quotePath=false",
        "-c",
        "core.fsmonitor=false",
        "-c",
        "log.showSignature=false",
        "-c",
        "diff.external=",
        // Never let user color.ui=always / color.diff=always inject ANSI
        // escapes into plumbing output (notably `git patch-id --stable`).
        "-c",
        "color.ui=false",
        "-c",
        "color.diff=false",
        // A configured log.follow reads blobs to follow a lone path.
        "-c",
        "log.follow=false",
    ])
    .args(args);
    cmd
}

fn run_readonly(dir: &Path, args: &[&str], timeout: Duration) -> Result<String> {
    let label = format!("git {}", args.join(" "));
    let out = run_output(readonly_cmd(dir, args), timeout, &label)?;
    if !out.status.success() {
        return Err(read_failed(&label, dir, &out));
    }
    Ok(String::from_utf8_lossy(&out.stdout).into_owned())
}

/// Whether a `git log` pretty format has a signature placeholder (`%G...`,
/// with or without a `+`, `-` or space modifier after the `%`), which runs
/// `gpg.program`. `%%` is a literal percent.
pub(crate) fn asks_signature(format: &str) -> bool {
    let b = format.as_bytes();
    let mut i = 0;
    while i < b.len() {
        if b[i] != b'%' {
            i += 1;
            continue;
        }
        if b.get(i + 1) == Some(&b'%') {
            i += 2;
            continue;
        }
        let mut j = i + 1;
        if matches!(b.get(j), Some(b'+' | b'-' | b' ')) {
            j += 1;
        }
        if b.get(j) == Some(&b'G') {
            return true;
        }
        i = j;
    }
    false
}

/// Whether `line` is a plain branch name, checked by its characters (no
/// spawn): nothing git would read as a range, an expression or a pattern
/// (`..`, `~`, `^`, `:`, `?`, `*`, `[`, `\`, `@{`), no space or control
/// character, and no leading `-` or `/`.
fn plain_line_name(line: &str) -> bool {
    !line.is_empty()
        && !line.starts_with(['-', '/'])
        && !line.contains("..")
        && !line.contains("@{")
        && !line
            .chars()
            .any(|c| c.is_whitespace() || c.is_control() || "~^:?*[\\".contains(c))
}

/// Whether `r` names one revision, for a side of `from..to`: a dot at the
/// join would make `...` (both sides' revisions), and `..` inside one a
/// range of its own.
fn one_revision(r: &str) -> bool {
    !r.is_empty() && !r.starts_with(['-', '.']) && !r.ends_with('.') && !r.contains("..")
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

/// Walks `canon`'s ancestors (stopping at filesystem boundaries, matching git's
/// default discovery) to detect an enclosing `.git` repository marker without
/// spawning git. A stray non-repository `.git/` directory lacking `HEAD` is
/// skipped (matching git's own discovery, which continues walking upward),
/// whereas a `.git` file/symlink, a `.git/` directory with `HEAD`, or any
/// non-`NotFound` I/O error (such as an unreadable `.git/` directory) triggers
/// `Ok(true)` / `Err` so broken repositories are never mistaken for plain
/// directories.
fn has_enclosing_git_marker(canon: &Path) -> Result<bool> {
    #[cfg(unix)]
    let start_dev = {
        use std::os::unix::fs::MetadataExt as _;
        std::fs::metadata(canon)
            .with_context(|| format!("stat {:?}", canon.display().to_string()))?
            .dev()
    };
    for anc in canon.ancestors() {
        #[cfg(unix)]
        if anc != canon {
            use std::os::unix::fs::MetadataExt as _;
            let dev = std::fs::metadata(anc)
                .with_context(|| format!("stat {:?}", anc.display().to_string()))?
                .dev();
            if dev != start_dev {
                break;
            }
        }
        let dot_git = anc.join(".git");
        match std::fs::symlink_metadata(&dot_git) {
            Ok(meta) if meta.is_dir() => match std::fs::symlink_metadata(dot_git.join("HEAD")) {
                Ok(_) => return Ok(true),
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
                Err(e) => {
                    return Err(anyhow::Error::new(e)).with_context(|| {
                        format!("checking {:?} for HEAD", dot_git.display().to_string())
                    });
                }
            },
            Ok(_) => return Ok(true),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
            Err(e) => {
                return Err(anyhow::Error::new(e))
                    .with_context(|| format!("checking {:?} for .git", anc.display().to_string()));
            }
        }
    }
    Ok(false)
}

/// Structured commit metadata returned by [`GitSource::commits_between`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CommitDetail {
    pub sha: String,
    pub author: String,
    pub at: String,
    pub subject: String,
}

/// Where a line stands against its upstream ([`GitSource::upstream`]).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Upstream {
    /// As git names it: `origin/main`, or `main` for a local line.
    pub name: String,
    /// Revisions the line has that the upstream lacks.
    pub ahead: usize,
    /// Revisions the upstream has that the line lacks.
    pub behind: usize,
    /// The upstream's ref is missing (deleted, or never fetched).
    pub gone: bool,
}

/// Git-backed implementation of [`Source`].
#[derive(Debug, Clone)]
pub struct GitSource {
    root: PathBuf,
    timeout: Duration,
    refresh_timeout: Duration,
    /// A partial clone (a promisor remote): reads find exact renames only.
    partial: bool,
}

impl GitSource {
    /// Opens the git work tree containing `dir`, verifying `dir` exists and
    /// resolving its top-level work-tree root (bounded by [`LOCAL_OP_TIMEOUT`]).
    pub fn open(dir: &Path) -> Result<Self> {
        Self::open_with_timeout(dir, LOCAL_OP_TIMEOUT)
    }

    /// Opens the git work tree containing `dir` when one is present, or returns
    /// `Ok(None)` when `dir` is not inside any git work tree (including bare
    /// repositories, which have no work tree, or plain directories below a
    /// stray empty `.git/` directory lacking `HEAD`).
    ///
    /// "Not inside a repository" is decided without spawning git by walking
    /// `dir`'s canonical ancestors (stopping at filesystem boundaries, as git
    /// does) for a `.git` work-tree marker. When a marker exists — or checking
    /// for one fails — git is opened and any failure (corrupt config, broken
    /// `gitdir:` pointer, unreadable metadata, path inside `.git/`, timeout) is
    /// surfaced as `Err`, never mistaken for "not a repository".
    pub fn open_if_present(dir: &Path) -> Result<Option<Self>> {
        Self::open_if_present_with_timeout(dir, LOCAL_OP_TIMEOUT)
    }

    /// [`GitSource::open_if_present`], with an explicit per-command timeout.
    pub fn open_if_present_with_timeout(dir: &Path, timeout: Duration) -> Result<Option<Self>> {
        if !dir.exists() {
            bail!(
                "source directory {:?} does not exist (pass a valid local source directory)",
                dir.display().to_string()
            );
        }
        let canon = std::fs::canonicalize(dir)
            .with_context(|| format!("resolving {:?}", dir.display().to_string()))?;
        if !canon.is_dir() {
            bail!(
                "source path {:?} is not a directory",
                dir.display().to_string()
            );
        }
        if !has_enclosing_git_marker(&canon)? {
            return Ok(None);
        }
        Self::open_with_timeout(&canon, timeout).map(Some)
    }

    /// [`GitSource::open`], with `timeout` for the open itself and every
    /// later local call (a caller on a budget: a dream's survey); a refresh
    /// keeps [`REFRESH_TIMEOUT`]. A timeout is an error [`is_timeout_err`]
    /// knows.
    pub fn open_with_timeout(dir: &Path, timeout: Duration) -> Result<Self> {
        if !dir.exists() {
            bail!(
                "source directory {:?} does not exist (pass a valid local source directory)",
                dir.display().to_string()
            );
        }
        // git's own reason stays in the chain (a broken config, a timeout),
        // so a failure never reads as only "not a work tree".
        let top = run_readonly(dir, &["rev-parse", "--show-toplevel"], timeout).map_err(|e| {
            if is_timeout_err(&e) {
                return e;
            }
            e.context(format!(
                "{:?} is not inside a supported source work tree (pass a local checkout directory)",
                dir.display().to_string()
            ))
        })?;
        let trimmed = top.trim();
        if trimmed.is_empty() {
            bail!(
                "{:?} is not inside a supported source work tree",
                dir.display().to_string()
            );
        }
        let mut src = Self {
            root: PathBuf::from(trimmed),
            timeout,
            refresh_timeout: REFRESH_TIMEOUT,
            partial: false,
        };
        src.partial = src.detect_partial()?;
        // A git too old to honour GIT_NO_LAZY_FETCH may fetch: not for a
        // partial clone, nor for a repo with submodules (git status runs
        // git in each, and one may be partial). A file check, no spawn: the
        // version is asked only then. The trade-off: on a git older than
        // 2.45.0 every repo with a .gitmodules is refused, full clones too
        // (every host here runs 2.45.0 or newer).
        let submodules = src.root.join(".gitmodules").exists();
        if src.partial || submodules {
            honours_no_lazy_fetch(git_version(timeout)?).with_context(|| {
                format!(
                    "{:?} is {}: reading it could fetch from the network, so it isn't read",
                    src.root.display().to_string(),
                    if src.partial {
                        "a partial clone"
                    } else {
                        "a repo with submodules (any may be a partial clone)"
                    }
                )
            })?;
        }
        Ok(src)
    }

    /// Whether this repository is a partial clone: it has a promisor remote
    /// (`remote.<name>.promisor` true, as git sets it for `clone --filter`),
    /// or a repo-local, non-empty `extensions.partialClone`. Read as git
    /// reads config: the last value of each key wins across system, global
    /// and local files; a key with no value is true, an empty one false.
    /// `--show-scope` needs git 2.26 or newer (an older git fails here,
    /// never reads as "not partial"). A value is true as a bool word or a
    /// non-zero decimal; git's hex and suffixed ints (`0x1`, `1k`) read false.
    fn detect_partial(&self) -> Result<bool> {
        // 1: no such keys. --null: "scope\0key\nvalue\0", or "scope\0key\0"
        // for a key with no value, whatever the remote's name holds.
        let Some(found) = self.readonly_maybe(&[
            "config",
            "--show-scope",
            "--null",
            "--get-regexp",
            r"^(extensions\.partialclone|remote\..*\.promisor)$",
        ])?
        else {
            return Ok(false);
        };
        let mut last: HashMap<String, (String, Option<String>)> = HashMap::new();
        let mut tokens = found.split('\0');
        while let (Some(scope), Some(entry)) = (tokens.next(), tokens.next()) {
            let (key, value) = match entry.split_once('\n') {
                Some((k, v)) => (k, Some(v.to_string())),
                None => (entry, None),
            };
            last.insert(key.to_string(), (scope.to_string(), value));
        }
        let truthy = |v: &Option<String>| match v.as_deref().map(str::trim) {
            None => true,
            Some(v) => {
                let v = v.to_ascii_lowercase();
                matches!(v.as_str(), "true" | "yes" | "on")
                    || v.parse::<i64>().is_ok_and(|n| n != 0)
            }
        };
        Ok(last.iter().any(|(key, (scope, value))| {
            if key.eq_ignore_ascii_case("extensions.partialclone") {
                matches!(scope.as_str(), "local" | "worktree")
                    && value.as_deref().is_some_and(|v| !v.trim().is_empty())
            } else {
                truthy(value)
            }
        }))
    }

    /// Whether this repository is a partial clone (see [`GitSource::open`]):
    /// its rename detection finds exact renames only, which need no blobs.
    pub fn is_partial(&self) -> bool {
        self.partial
    }

    /// Configures a per-command wall-clock timeout for subsequent calls on this
    /// handle (overriding both [`LOCAL_OP_TIMEOUT`] and [`REFRESH_TIMEOUT`]).
    pub fn with_timeout(mut self, timeout: Duration) -> Self {
        self.timeout = timeout;
        self.refresh_timeout = timeout;
        self
    }

    /// Whether `dir` is itself the top of a work tree (not a subdirectory of
    /// another source). "No" is decided without git: `dir/.git` doesn't exist
    /// (a top always has one). When it exists, any git failure (a broken
    /// config, an unreadable `.git`, a timeout) is `Err`, never "no", so a
    /// checkout git can't read is never taken for a plain directory. Bounded
    /// by [`LOCAL_OP_TIMEOUT`].
    pub fn is_toplevel(dir: &Path) -> Result<bool> {
        match std::fs::symlink_metadata(dir.join(".git")) {
            Ok(_) => {}
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(false),
            Err(e) => {
                return Err(anyhow::Error::new(e))
                    .with_context(|| format!("checking {:?} for .git", dir.display().to_string()));
            }
        }
        let top = run_readonly(dir, &["rev-parse", "--show-toplevel"], LOCAL_OP_TIMEOUT)?;
        let top = std::fs::canonicalize(top.trim())
            .with_context(|| format!("resolving git's top {:?}", top.trim()))?;
        let dir = std::fs::canonicalize(dir)
            .with_context(|| format!("resolving {:?}", dir.display().to_string()))?;
        Ok(top == dir)
    }

    /// When `dir` is a linked work tree, the main work tree's directory;
    /// `Err` when git timed out or failed. Bounded by [`LOCAL_OP_TIMEOUT`].
    pub fn worktree_of(dir: &Path) -> Result<Option<PathBuf>> {
        if !Self::is_toplevel(dir)? {
            return Ok(None);
        }
        let common = run_readonly(
            dir,
            &["rev-parse", "--path-format=absolute", "--git-common-dir"],
            LOCAL_OP_TIMEOUT,
        )?;
        let common = std::fs::canonicalize(common.trim())?;
        let canon_dir = std::fs::canonicalize(dir)?;
        if common == canon_dir.join(".git") {
            return Ok(None);
        }
        let main = if common.file_name().is_some_and(|n| n == ".git") {
            match common.parent() {
                Some(p) => p.to_path_buf(),
                None => return Ok(None),
            }
        } else {
            common
        };
        Ok((main != canon_dir).then_some(main))
    }

    fn readonly(&self, args: &[&str]) -> Result<String> {
        run_readonly(&self.root, args, self.timeout)
    }

    /// [`Self::readonly`] for a listing a person's tree can make huge (status
    /// of a tree full of untracked files, a grep of a common word): at most
    /// [`LISTING_CAP`] bytes of it are kept, the rest read and dropped, and
    /// what is kept ends at a whole line.
    fn listing(&self, args: &[&str]) -> Result<String> {
        let (label, out) = self.run_capped(args)?;
        if !out.status.success() {
            return Err(read_failed(&label, &self.root, &out));
        }
        Ok(String::from_utf8_lossy(&out.stdout).into_owned())
    }

    /// A read whose exit 1 is an answer, not a failure (`symbolic-ref -q` on
    /// a detached head, `rev-parse --verify -q` on a missing ref):
    /// `Ok(Some(stdout))` on exit 0, `Ok(None)` on exit 1, `Err`
    /// on any other exit or a timeout. Keeps at most [`LISTING_CAP`] bytes.
    fn readonly_maybe(&self, args: &[&str]) -> Result<Option<String>> {
        let (label, out) = self.run_capped(args)?;
        match out.status.code() {
            Some(0) => Ok(Some(String::from_utf8_lossy(&out.stdout).into_owned())),
            Some(1) => Ok(None),
            _ => Err(read_failed(&label, &self.root, &out)),
        }
    }

    /// One read-only git call keeping at most [`LISTING_CAP`] of each
    /// stream, and its label for messages.
    fn run_capped(&self, args: &[&str]) -> Result<(String, Output)> {
        let label = format!("git {}", args.join(" "));
        let out = run_output_capped(
            readonly_cmd(&self.root, args),
            None,
            self.timeout,
            &label,
            LISTING_CAP,
        )?;
        Ok((label, out))
    }

    /// Whether a ref exists: `Err` when git timed out or failed, never read as
    /// "no such ref".
    fn ref_exists(&self, ref_name: &str) -> Result<bool> {
        // 1: --verify -q found no such ref.
        Ok(self
            .readonly_maybe(&["rev-parse", "--verify", "-q", "--end-of-options", ref_name])?
            .is_some())
    }

    fn fallback_origin_default(&self) -> Result<String> {
        for candidate in ["refs/remotes/origin/main", "refs/remotes/origin/master"] {
            if self.ref_exists(candidate)? {
                return Ok(candidate.to_string());
            }
        }
        bail!(
            "cannot resolve published default line in {:?} (checked refs/remotes/origin/HEAD, refs/remotes/origin/main, refs/remotes/origin/master)",
            self.root.display().to_string()
        )
    }

    // --- Shared helpers for index (t14) and dream tooling (t15) ---
    //
    // The index's helpers return `Err` when git times out or fails, never an
    // empty answer, so a caller can't mistake "couldn't ask" for "nothing".

    /// Canonical `HEAD` revision ID, or `None` when unborn (HEAD names a
    /// line with no commit yet). A HEAD that names a missing object, or a
    /// detached HEAD git can't resolve, is `Err`: corrupt, not unborn.
    pub fn head(&self) -> Result<Option<String>> {
        // 1: --verify -q found no commit: unborn, or corrupt.
        if let Some(s) = self.readonly_maybe(&["rev-parse", "--verify", "-q", "HEAD^{commit}"])? {
            return check_revision_id(&s, "HEAD revision").map(Some);
        }
        // Unborn only when HEAD names a line whose ref doesn't exist.
        let Some(line) = self.readonly_maybe(&["symbolic-ref", "-q", "HEAD"])? else {
            bail!(
                "HEAD in {:?} is detached at a revision git can't read",
                self.root.display().to_string()
            );
        };
        let line = line.trim();
        // show-ref --verify -q: 1 for no such ref; a ref naming a missing
        // object fails otherwise.
        if self
            .readonly_maybe(&["show-ref", "--verify", "-q", "--end-of-options", line])?
            .is_some()
        {
            bail!(
                "HEAD in {:?} names {line}, whose revision git can't read",
                self.root.display().to_string()
            );
        }
        Ok(None)
    }

    /// Committer timestamp of `HEAD` as Unix seconds, or `Ok(None)` when
    /// unborn (no commits yet). Any failure, timeout, corrupt `HEAD`, or
    /// unparsable timestamp is `Err`, never `None`.
    pub fn head_timestamp(&self) -> Result<Option<i64>> {
        let Some(rev) = self.head()? else {
            return Ok(None);
        };
        let out = self.readonly(&["log", "-1", "--format=%ct", "--end-of-options", &rev, "--"])?;
        let raw = out.trim();
        let secs: i64 = raw.parse().with_context(|| {
            format!(
                "parsing HEAD timestamp {raw:?} in {:?}",
                self.root.display().to_string()
            )
        })?;
        Ok(Some(secs))
    }

    /// Committer timestamp (Unix seconds) of the latest commit reachable from
    /// `HEAD` that touched `rel_path` (relative to the repository root), or
    /// `Ok(None)` when the repository is unborn or no commit has touched
    /// `rel_path`.
    ///
    /// Empty or `.` `rel_path` delegates to [`Self::head_timestamp`]. Rejects
    /// absolute paths and `..` traversal components. Any failure, timeout,
    /// corrupt `HEAD`, or unparsable timestamp is `Err`, never `None`.
    pub fn head_timestamp_for_path(&self, rel_path: &Path) -> Result<Option<i64>> {
        let mut parts: Vec<&str> = Vec::new();
        for comp in rel_path.components() {
            match comp {
                std::path::Component::CurDir => {}
                std::path::Component::Normal(seg) => {
                    let s = seg.to_str().ok_or_else(|| {
                        anyhow::anyhow!(
                            "non-UTF-8 relative path {:?} in {:?}",
                            rel_path,
                            self.root.display().to_string()
                        )
                    })?;
                    parts.push(s);
                }
                std::path::Component::ParentDir
                | std::path::Component::RootDir
                | std::path::Component::Prefix(_) => {
                    bail!(
                        "path {:?} must be relative within repository {:?}",
                        rel_path,
                        self.root.display().to_string()
                    );
                }
            }
        }
        if parts.is_empty() {
            return self.head_timestamp();
        }
        let Some(rev) = self.head()? else {
            return Ok(None);
        };
        let joined = parts.join("/");
        let pathspec = format!(":(literal){joined}");
        let out = self.readonly(&[
            "log",
            "-1",
            "--format=%ct",
            "--end-of-options",
            &rev,
            "--",
            &pathspec,
        ])?;
        let raw = out.trim();
        if raw.is_empty() {
            return Ok(None);
        }
        let secs: i64 = raw.parse().with_context(|| {
            format!(
                "parsing HEAD timestamp {raw:?} for {joined:?} in {:?}",
                self.root.display().to_string()
            )
        })?;
        Ok(Some(secs))
    }

    /// First-parent root revision: source identity when no remote is set.
    /// `None` when unborn.
    pub fn root_revision(&self) -> Result<Option<String>> {
        if self.head()?.is_none() {
            return Ok(None);
        }
        let out = self.readonly(&[
            "rev-list",
            "--first-parent",
            "--max-parents=0",
            "HEAD",
            "--",
        ])?;
        Ok(out
            .lines()
            .last()
            .map(|l| l.trim().to_string())
            .filter(|s| !s.is_empty()))
    }

    /// Current checked-out line name: `Ok(None)` when detached, `Err` when
    /// git failed or ran out of time.
    pub fn current_line(&self) -> Result<Option<String>> {
        Ok(self
            .readonly_maybe(&["symbolic-ref", "--short", "-q", "HEAD"])?
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty()))
    }

    /// The repository's shared git directory, absolute (for a linked work
    /// tree, the main checkout's `.git`).
    pub fn common_dir(&self) -> Result<PathBuf> {
        let s = self.readonly(&["rev-parse", "--path-format=absolute", "--git-common-dir"])?;
        Ok(PathBuf::from(s.trim()))
    }

    /// This checkout's git directory, absolute (`.git` for a main checkout, or
    /// `.git/worktrees/<name>` for a linked work tree).
    pub fn git_dir(&self) -> Result<PathBuf> {
        let s = self.readonly(&["rev-parse", "--path-format=absolute", "--git-dir"])?;
        Ok(PathBuf::from(s.trim()))
    }

    /// Effective git `user.name` and `user.email` configured for this repo,
    /// returning `None` for whichever key is unset.
    pub fn user_identity(&self) -> Result<(Option<String>, Option<String>)> {
        let name = self
            .readonly_maybe(&["config", "--get", "user.name"])?
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty());
        let email = self
            .readonly_maybe(&["config", "--get", "user.email"])?
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty());
        Ok((name, email))
    }

    /// The main checkout of the repository `dir` is in, without opening it:
    /// the directory holding its shared `.git` (the checkout itself, or for
    /// a linked work tree the one it was made from; `dir` may be anywhere
    /// inside). `Ok(None)` for a repository whose git directory isn't a
    /// checkout's `.git` (a bare one, a submodule's). One git call.
    pub fn main_checkout_of(dir: &Path, timeout: Duration) -> Result<Option<PathBuf>> {
        let s = run_readonly(
            dir,
            &["rev-parse", "--path-format=absolute", "--git-common-dir"],
            timeout,
        )?;
        let common = PathBuf::from(s.trim());
        if common.file_name().is_none_or(|n| n != ".git") {
            return Ok(None);
        }
        Ok(common.parent().map(Path::to_path_buf))
    }

    /// The line origin's HEAD names (`main` for `origin/main`), from local
    /// tracking state in one call: `Ok(None)` when origin has no HEAD.
    pub fn origin_head_line(&self) -> Result<Option<String>> {
        Ok(self
            .readonly_maybe(&[
                "symbolic-ref",
                "--quiet",
                "--short",
                "refs/remotes/origin/HEAD",
            ])?
            .map(|s| s.trim().to_string())
            .map(|s| s.strip_prefix("origin/").map(str::to_string).unwrap_or(s))
            .filter(|s| !s.is_empty()))
    }

    /// The revision local line `line` is at (a full id): `Ok(None)` when
    /// there is no such line.
    pub fn line_tip(&self, line: &str) -> Result<Option<String>> {
        let line = line.trim();
        if !plain_line_name(line) {
            bail!("invalid line {line:?}");
        }
        let spec = format!("refs/heads/{line}^{{commit}}");
        self.readonly_maybe(&["rev-parse", "--verify", "-q", "--end-of-options", &spec])?
            .map(|s| check_revision_id(&s, "line tip"))
            .transpose()
    }

    /// Whether the index holds changes against `HEAD` (what a commit would
    /// record); with no `HEAD` yet, whether anything is staged at all.
    pub fn has_staged_changes(&self) -> Result<bool> {
        if self.head()?.is_none() {
            return Ok(!self.readonly(&["ls-files", "-z", "--cached"])?.is_empty());
        }
        let out = run_output(
            readonly_cmd(
                &self.root,
                &[
                    "diff",
                    "--cached",
                    "--quiet",
                    "--no-ext-diff",
                    "--no-textconv",
                ],
            ),
            self.timeout,
            "git diff --cached --quiet",
        )?;
        match out.status.code() {
            Some(0) => Ok(false),
            Some(1) => Ok(true),
            _ => bail!(
                "git diff --cached --quiet in {}: {}",
                self.root.display(),
                String::from_utf8_lossy(&out.stderr).trim()
            ),
        }
    }

    /// Where git keeps `name` for this work tree (`rev-parse --git-path`):
    /// a linked work tree's own state lives apart from its main checkout's.
    pub fn git_path(&self, name: &str) -> Result<PathBuf> {
        let s = self.readonly(&["rev-parse", "--path-format=absolute", "--git-path", name])?;
        Ok(PathBuf::from(s.trim()))
    }

    /// `rev`'s abbreviated revision id: `Ok(None)` when it names no
    /// revision (an unborn `HEAD`, a missing line).
    pub fn short_revision(&self, rev: &str) -> Result<Option<String>> {
        let rev = rev.trim();
        if rev.is_empty() || rev.starts_with('-') {
            bail!("invalid revision {rev:?}");
        }
        Ok(self
            .readonly_maybe(&[
                "rev-parse",
                "--short",
                "--verify",
                "-q",
                "--end-of-options",
                rev,
            ])?
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty()))
    }

    /// How many revisions on local line `line` no published (remote-tracking)
    /// ref holds: what pushing it would publish.
    pub fn unpublished_count(&self, line: &str) -> Result<usize> {
        let line = line.trim();
        if !plain_line_name(line) {
            bail!("invalid line {line:?}");
        }
        let full = format!("refs/heads/{line}");
        // --not flips what follows: the remotes negative, then back for the
        // line, which goes after --end-of-options.
        let s = self.readonly(&[
            "rev-list",
            "--count",
            "--not",
            "--remotes",
            "--not",
            "--end-of-options",
            &full,
            "--",
        ])?;
        s.trim()
            .parse()
            .with_context(|| format!("counting unpublished revisions on {line}"))
    }

    /// Every path the index tracks, in its order.
    pub fn tracked_paths(&self) -> Result<Vec<String>> {
        Ok(z_split(&self.readonly(&["ls-files", "-z"])?)
            .map(str::to_string)
            .collect())
    }

    /// Paths that differ from `HEAD` in the index or working tree (deletions
    /// included). Empty without a `HEAD`.
    pub fn changed_vs_head(&self) -> Result<Vec<String>> {
        if self.head()?.is_none() {
            return Ok(Vec::new());
        }
        let out = self.readonly(&[
            "diff",
            "--no-ext-diff",
            "--no-textconv",
            "--name-only",
            "--no-renames",
            "-z",
            "HEAD",
            "--",
        ])?;
        Ok(z_split(&out).map(str::to_string).collect())
    }

    /// Resolves a tag, branch, or revision expression to its full 40-hex
    /// commit SHA (`rev-parse --verify -q <rev>^{commit}`), or `Ok(None)` if
    /// no such commit exists.
    pub fn resolve_commit(&self, rev: &str) -> Result<Option<String>> {
        let rev = rev.trim();
        if rev.is_empty() || rev.starts_with('-') {
            bail!("invalid revision {rev:?}");
        }
        let spec = format!("{rev}^{{commit}}");
        Ok(self
            .readonly_maybe(&["rev-parse", "--verify", "-q", "--end-of-options", &spec])?
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty()))
    }

    /// Tracked paths under `paths` (or all paths if `paths` is empty) whose
    /// tree entry differs between `from` and `to`.
    pub fn diff_names_between(&self, from: &str, to: &str, paths: &[&str]) -> Result<Vec<String>> {
        let from = check_revision_id(from, "from revision")?;
        let to = check_revision_id(to, "to revision")?;
        let mut args: Vec<&str> = vec![
            "diff",
            "--no-ext-diff",
            "--no-textconv",
            "--name-only",
            "--no-renames",
            "-z",
            "--end-of-options",
            &from,
            &to,
            "--",
        ];
        args.extend_from_slice(paths);
        let out = self.readonly(&args)?;
        Ok(z_split(&out).map(str::to_string).collect())
    }

    /// Commits reachable from `include` and not from `exclude` (`exclude..include`),
    /// newest first, capped at `limit`.
    pub fn commits_between(
        &self,
        exclude: &str,
        include: &str,
        limit: usize,
    ) -> Result<Vec<CommitDetail>> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        let exclude = check_revision_id(exclude, "exclude revision")?;
        let include = check_revision_id(include, "include revision")?;
        let range = format!("{exclude}..{include}");
        let limit_s = limit.to_string();
        let out = self.readonly(&[
            "log",
            "-n",
            &limit_s,
            "--format=%H%x1f%an%x1f%aI%x1f%s",
            "--end-of-options",
            &range,
            "--",
        ])?;
        let mut commits = Vec::new();
        for line in out.lines() {
            if line.is_empty() {
                continue;
            }
            let mut parts = line.splitn(4, '\x1f');
            let Some(sha) = parts.next() else {
                continue;
            };
            let author = parts.next().unwrap_or_default();
            let at = parts.next().unwrap_or_default();
            let subject = parts.next().unwrap_or_default();
            commits.push(CommitDetail {
                sha: sha.to_string(),
                author: author.to_string(),
                at: at.to_string(),
                subject: subject.to_string(),
            });
        }
        Ok(commits)
    }

    /// Returns any paths among `rel_paths` that have staged, unstaged, or
    /// untracked changes in this work tree (empty when all named paths are clean).
    pub fn dirty_paths(&self, rel_paths: &[&str]) -> Result<Vec<String>> {
        if rel_paths.is_empty() {
            return Ok(Vec::new());
        }
        let mut args: Vec<&str> = vec!["status", "--porcelain=v1", "-z", "--"];
        args.extend_from_slice(rel_paths);
        let out = self.readonly(&args)?;
        let mut dirty = Vec::new();
        let mut iter = z_split(&out);
        while let Some(entry) = iter.next() {
            if entry.len() < 4 {
                continue;
            }
            let status = &entry[..2];
            let path = &entry[3..];
            if status.contains('R') || status.contains('C') {
                let _ = iter.next();
            }
            dirty.push(path.to_string());
        }
        Ok(dirty)
    }

    /// Rename detection for this repository: on a partial clone exact
    /// renames only (`-M100%`, matched by object id: no blob is read, so
    /// none is missing), so an edited rename reads as a delete plus an add;
    /// elsewhere git's own (`-M`).
    fn rename_flag(&self) -> &'static str {
        if self.partial { "-M100%" } else { "-M" }
    }

    /// Renames between `HEAD` and the index or working tree. Empty without a
    /// `HEAD`. On a partial clone, exact renames only.
    pub fn worktree_renames(&self) -> Result<Vec<(String, String)>> {
        if self.head()?.is_none() {
            return Ok(Vec::new());
        }
        let out = self.readonly(&[
            "diff",
            "--no-ext-diff",
            "--no-textconv",
            self.rename_flag(),
            "--name-status",
            "-z",
            "HEAD",
            "--",
        ])?;
        Ok(parse_renames(&out))
    }

    /// Renames between two revisions: `(old, new)` paths. None when either
    /// isn't in this source (a revision rewritten away, checked on its own);
    /// `Err` when git timed out or failed otherwise. On a partial clone,
    /// exact renames only.
    pub fn renames_between(&self, from: &str, to: &str) -> Result<Vec<(String, String)>> {
        let from = check_revision_id(from, "from revision")?;
        let to = check_revision_id(to, "to revision")?;
        if !self.revision_known(&from)? || !self.revision_known(&to)? {
            return Ok(Vec::new());
        }
        let out = self.readonly(&[
            "diff",
            "--no-ext-diff",
            "--no-textconv",
            self.rename_flag(),
            "--name-status",
            "-z",
            "--end-of-options",
            &from,
            &to,
            "--",
        ])?;
        Ok(parse_renames(&out))
    }

    /// Whether `rev` names a commit here: `Ok(false)` when git says it names
    /// none (an unknown name, an object not in this repository), `Err` for
    /// a timeout or any other failure.
    fn revision_known(&self, rev: &str) -> Result<bool> {
        let spec = format!("{rev}^{{commit}}");
        // 1: --verify -q found no such commit.
        Ok(self
            .readonly_maybe(&["rev-parse", "--verify", "-q", "--end-of-options", &spec])?
            .is_some())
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
        let changed: HashSet<String> = self.changed_vs_head()?.into_iter().collect();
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

    /// `HEAD`'s tree object IDs by directory (`""` is the top). Empty without
    /// a `HEAD`.
    pub fn tree_ids(&self) -> Result<HashMap<String, String>> {
        let mut out = HashMap::new();
        if self.head()?.is_none() {
            return Ok(out);
        }
        let top = self.readonly(&["rev-parse", "--verify", "HEAD^{tree}"])?;
        let top = top.trim();
        if !top.is_empty() {
            out.insert(String::new(), top.to_string());
        }
        let s = self.readonly(&["ls-tree", "-r", "-t", "-z", "HEAD", "--"])?;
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
        Ok(out)
    }

    /// `HEAD`'s blob object IDs by repository-relative file path. Empty without
    /// a `HEAD`.
    pub fn blob_ids(&self) -> Result<HashMap<String, String>> {
        if self.head()?.is_none() {
            return Ok(HashMap::new());
        }
        Ok(self
            .blob_entries_at("HEAD")?
            .into_iter()
            .map(|(k, v)| (k, v.oid))
            .collect())
    }

    /// Blob entries (mode + object ID) at revision `rev` by repository-relative
    /// file path (`git ls-tree -r -z <rev> --`).
    pub fn blob_entries_at(&self, rev: &str) -> Result<HashMap<String, BlobEntry>> {
        let rev = rev.trim();
        if !one_revision(rev) {
            bail!("invalid revision {rev:?}");
        }
        let s = self.readonly(&["ls-tree", "-r", "-z", rev, "--"])?;
        let mut out = HashMap::new();
        for rec in z_split(&s) {
            let Some((meta, rel)) = rec.split_once('\t') else {
                continue;
            };
            let mut parts = meta.split(' ');
            let Some(mode) = parts.next() else {
                continue;
            };
            if parts.next() == Some("blob")
                && let Some(id) = parts.next()
            {
                out.insert(
                    rel.to_string(),
                    BlobEntry {
                        mode: mode.to_string(),
                        oid: id.to_string(),
                    },
                );
            }
        }
        Ok(out)
    }

    /// Reads the raw bytes of a git blob object by full object ID
    /// (`git cat-file blob --end-of-options <oid>`), bounded by [`LISTING_CAP`].
    pub fn read_blob(&self, oid: &str) -> Result<Vec<u8>> {
        let oid = check_revision_id(oid, "blob object id")?;
        let label = format!("git cat-file blob {oid}");
        let out = run_output_capped(
            readonly_cmd(&self.root, &["cat-file", "blob", "--end-of-options", &oid]),
            None,
            self.timeout,
            &label,
            LISTING_CAP,
        )?;
        if !out.status.success() {
            return Err(read_failed(&label, &self.root, &out));
        }
        Ok(out.stdout)
    }

    /// How many revisions `to` is ahead of `from`: `0` when unknown (a bad
    /// name, or either not in this source, checked on its own); `Err` when
    /// git timed out or failed otherwise, or gave no count.
    pub fn revisions_between(&self, from: &str, to: &str) -> Result<usize> {
        let (from, to) = (from.trim(), to.trim());
        if !one_revision(from) || !one_revision(to) {
            return Ok(0);
        }
        if !self.revision_known(from)? || !self.revision_known(to)? {
            return Ok(0);
        }
        let range = format!("{from}..{to}");
        let s = self.readonly(&["rev-list", "--count", "--end-of-options", &range, "--"])?;
        s.trim()
            .parse()
            .with_context(|| format!("counting revisions in {range}: {:?}", s.trim()))
    }

    /// The upstream of the line `HEAD` names, and where `HEAD` stands against
    /// it, as this repository's refs know it (no fetch: a push from any of
    /// its worktrees moves the upstream ref). `None` when `HEAD` is detached,
    /// or its line has no upstream (an unborn line has no ref to ask).
    pub fn upstream(&self) -> Result<Option<Upstream>> {
        let Some(line) = self.readonly_maybe(&["symbolic-ref", "-q", "HEAD"])? else {
            // Detached: no line, so no upstream; but a HEAD git can't read is
            // an error, not a no.
            self.head()?;
            return Ok(None);
        };
        // git counts both sides in one read: "behind 3", "ahead 1, behind 3",
        // "gone" (the upstream's ref is missing), or nothing when level.
        let out = self.readonly(&[
            "for-each-ref",
            "--format=%(upstream)%09%(upstream:track,nobracket)",
            "--end-of-options",
            line.trim(),
        ])?;
        let out = out.trim_end_matches('\n');
        let (up, track) = out.split_once('\t').unwrap_or((out, ""));
        if up.is_empty() {
            return Ok(None);
        }
        let name = up
            .strip_prefix("refs/remotes/")
            .or_else(|| up.strip_prefix("refs/heads/"))
            .unwrap_or(up)
            .to_string();
        let mut u = Upstream {
            name,
            ..Default::default()
        };
        for part in track.split(',').map(str::trim).filter(|p| !p.is_empty()) {
            let count = |n: &str| {
                n.parse::<usize>()
                    .with_context(|| format!("reading git's upstream track {track:?}"))
            };
            match part.split_once(' ') {
                Some(("ahead", n)) => u.ahead = count(n)?,
                Some(("behind", n)) => u.behind = count(n)?,
                _ if part == "gone" => u.gone = true,
                _ => bail!("reading git's upstream track {track:?}: {part:?} is new to this agent"),
            }
        }
        if u.gone {
            // git says "gone" for a ref it can't read too (a missing object, a
            // corrupt HEAD line): gone only when the upstream ref truly isn't
            // there and HEAD reads.
            self.head()?;
            // show-ref --exists (git 2.43): 0 there, 2 missing, else broken
            // (a ref file git can't parse reads 1 to --verify, as missing).
            let (label, out) =
                self.run_capped(&["show-ref", "--exists", "--end-of-options", up])?;
            match out.status.code() {
                Some(2) => {}
                Some(0) => bail!(
                    "git says {up} is gone, yet the ref is there: it names a revision git can't read"
                ),
                _ => return Err(read_failed(&label, &self.root, &out)),
            }
        }
        Ok(Some(u))
    }

    /// How many revisions `to` is ahead of `from`, or why that can't be told
    /// (a bad name, git failing, a timeout).
    pub fn count_between(&self, from: &str, to: &str) -> Result<usize> {
        let (from, to) = (from.trim(), to.trim());
        if !one_revision(from) || !one_revision(to) {
            bail!("invalid revision range {from:?}..{to:?}");
        }
        let range = format!("{from}..{to}");
        let s = self.readonly(&["rev-list", "--count", "--end-of-options", &range, "--"])?;
        s.trim()
            .parse()
            .with_context(|| format!("counting revisions in {range}"))
    }

    /// Files touched by each of the last `limit` non-merge revisions. No
    /// rename detection, on any clone (it would read blobs a partial clone
    /// lacks): a rename lists both its old and its new path, where git's
    /// default listed only the new one. Empty without a `HEAD`.
    pub fn recent_touched_files(&self, limit: usize) -> Result<Vec<Vec<String>>> {
        if self.head()?.is_none() {
            return Ok(Vec::new());
        }
        let limit_str = limit.to_string();
        let s = self.readonly(&[
            "log",
            "--no-merges",
            "--no-renames",
            "--name-only",
            "--format=%x01",
            "-n",
            &limit_str,
            "HEAD",
            "--",
        ])?;
        Ok(s.split('\x01')
            .map(|c| {
                c.lines()
                    .map(str::trim)
                    .filter(|l| !l.is_empty())
                    .map(str::to_string)
                    .collect::<Vec<_>>()
            })
            .filter(|c: &Vec<String>| !c.is_empty())
            .collect())
    }

    /// Recent non-merge revisions across all lines since an RFC 3339 timestamp
    /// (used by dream digests).
    pub fn recent_revisions_since(
        &self,
        since_rfc3339: &str,
        limit: usize,
    ) -> Result<Vec<RevisionSummary>> {
        let since_arg = format!("--since={}", since_rfc3339.trim());
        let limit_str = limit.to_string();
        let s = self.readonly(&[
            "log",
            "--branches",
            "--no-merges",
            &since_arg,
            "-n",
            &limit_str,
            "--format=%H%x09%s",
        ])?;
        Ok(s.lines()
            .filter_map(|l| l.split_once('\t'))
            .map(|(id, subject)| RevisionSummary {
                id: id.to_string(),
                subject: subject.to_string(),
            })
            .collect())
    }

    /// Newest revision ID touching each relative path in `rel_paths` within the
    /// last `limit` revisions (used by dream staleness checks). Empty without
    /// a `HEAD`; `Err` when git timed out or failed.
    pub fn last_revisions_for_paths(
        &self,
        rel_paths: &[String],
        limit: usize,
    ) -> Result<HashMap<String, String>> {
        let mut last = HashMap::new();
        if rel_paths.is_empty() || self.head()?.is_none() {
            return Ok(last);
        }
        let limit_str = limit.to_string();
        // No rename detection: it would read blobs. The newest commit naming
        // each path is the same for a path still there; for a path renamed
        // away it is the rename (its deletion), not the path's creation,
        // which is the truer age for staleness.
        let mut args = vec![
            "log",
            "--no-renames",
            "-n",
            limit_str.as_str(),
            "--format=%x00%H",
            "--name-only",
            "--",
        ];
        args.extend(rel_paths.iter().map(String::as_str));
        let log = self.readonly(&args)?;
        let mut rev = String::new();
        for line in log.lines() {
            if let Some(h) = line.strip_prefix('\0') {
                rev = h.to_string();
            } else if !line.is_empty() && !rev.is_empty() {
                last.entry(line.to_string()).or_insert_with(|| rev.clone());
            }
        }
        Ok(last)
    }

    /// Unfiltered object hashing (`git hash-object --no-filters --stdin-paths`)
    /// over relative paths the caller already verified are safe regular files.
    /// Does NOT run clean filters. Every returned hash comes from a clean
    /// exit-0 invocation; a path that is missing or can't be opened yields
    /// `""`. `Err` when git timed out, or failed on a file it could have
    /// read: no key is made up for files git didn't hash.
    ///
    /// `--stdin-paths` reads one name a line and C-unquotes one that starts
    /// with `"`: such a name, or one holding a newline, is hashed on its own,
    /// named as an argument.
    pub fn hash_paths_no_filters(&self, paths: &[String]) -> Result<Vec<String>> {
        let odd = |p: &String| p.starts_with('"') || p.contains(['\n', '\r']);
        let plain: Vec<String> = paths.iter().filter(|p| !odd(p)).cloned().collect();
        let mut batch = Vec::with_capacity(plain.len());
        self.hash_paths_slice(&plain, &mut batch)?;
        let mut batch = batch.into_iter();
        let mut out = Vec::with_capacity(paths.len());
        for p in paths {
            out.push(if odd(p) {
                self.hash_one_no_filters(p)?
            } else {
                batch.next().unwrap_or_default()
            });
        }
        Ok(out)
    }

    /// One file's unfiltered hash, its name passed as an argument: `""` when
    /// the file can't be opened, `Err` when git failed on one that can.
    fn hash_one_no_filters(&self, rel: &str) -> Result<String> {
        let mut cmd = readonly_cmd(&self.root, &["hash-object", "--no-filters", "--"]);
        cmd.arg(rel);
        let out = run_output(cmd, self.timeout, "git hash-object --no-filters")?;
        let key = String::from_utf8_lossy(&out.stdout).trim().to_string();
        if out.status.success() && key.len() == 40 {
            return Ok(key);
        }
        if std::fs::File::open(self.root.join(rel)).is_err() {
            return Ok(String::new());
        }
        bail!(
            "git hash-object --no-filters -- {rel:?} in {}: {}",
            self.root.display(),
            String::from_utf8_lossy(&out.stderr).trim()
        )
    }

    fn hash_paths_slice(&self, paths: &[String], out: &mut Vec<String>) -> Result<()> {
        if paths.is_empty() {
            return Ok(());
        }
        match self.hash_objects_batch(paths) {
            Ok(hashes) if hashes.len() == paths.len() => out.extend(hashes),
            Err(e) if is_timeout_err(&e) => return Err(e),
            res => {
                if paths.len() == 1 {
                    // The file itself is unreadable (gone, no permission): no
                    // key. One that opens means git failed: an error.
                    if std::fs::File::open(self.root.join(&paths[0])).is_ok() {
                        return Err(match res {
                            Err(e) => e,
                            Ok(_) => {
                                anyhow::anyhow!("git hash-object gave no key for {:?}", paths[0])
                            }
                        });
                    }
                    out.push(String::new());
                } else {
                    let mid = paths.len() / 2;
                    self.hash_paths_slice(&paths[..mid], out)?;
                    self.hash_paths_slice(&paths[mid..], out)?;
                }
            }
        }
        Ok(())
    }

    pub(crate) fn hash_objects_batch(&self, paths: &[String]) -> Result<Vec<String>> {
        let cmd = readonly_cmd(
            &self.root,
            &["hash-object", "--no-filters", "--stdin-paths"],
        );
        let input: Vec<u8> = paths
            .iter()
            .flat_map(|p| format!("{p}\n").into_bytes())
            .collect();
        let out = run_output_with_stdin(
            cmd,
            Some(input),
            self.timeout,
            "git hash-object --no-filters --stdin-paths",
        )?;
        if !out.status.success() {
            bail!(
                "git hash-object --no-filters --stdin-paths in {}: {}",
                self.root.display(),
                String::from_utf8_lossy(&out.stderr).trim()
            );
        }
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
    ///
    /// `Ok(None)` when the file can't be opened (gone, no permission), `Err`
    /// when git failed on one that can, or timed out.
    pub fn hash_file_with_filters(&self, rel_path: &Path) -> Result<Option<String>> {
        let mut cmd = readonly_cmd(&self.root, &["hash-object", "--"]);
        cmd.arg(rel_path);
        let out = run_output(cmd, self.timeout, "git hash-object")?;
        let key = String::from_utf8_lossy(&out.stdout).trim().to_string();
        if out.status.success() && key.len() == 40 {
            return Ok(Some(key));
        }
        if std::fs::File::open(self.root.join(rel_path)).is_err() {
            return Ok(None);
        }
        bail!(
            "git hash-object -- {:?} in {}: {}",
            rel_path.display().to_string(),
            self.root.display(),
            String::from_utf8_lossy(&out.stderr).trim()
        )
    }

    /// Returns the subset of `paths` ignored by git (`git check-ignore --stdin -z`).
    /// Tracked files are never reported as ignored. `Err` when git timed out
    /// or failed: the caller decides what that means for it.
    pub fn check_ignored_batch(&self, paths: &[PathBuf]) -> Result<BTreeSet<PathBuf>> {
        let mut out = BTreeSet::new();
        if paths.is_empty() {
            return Ok(out);
        }
        let cmd = readonly_cmd(&self.root, &["check-ignore", "--stdin", "-z"]);
        let mut buf = Vec::new();
        for p in paths {
            buf.extend_from_slice(p.as_os_str().as_encoded_bytes());
            buf.push(0);
        }
        let o = run_output_with_stdin(cmd, Some(buf), self.timeout, "git check-ignore --stdin -z")?;
        // `git check-ignore` exits 0 when any path is ignored, 1 when none are.
        if !matches!(o.status.code(), Some(0) | Some(1)) {
            bail!(
                "git check-ignore --stdin -z in {}: {}",
                self.root.display(),
                String::from_utf8_lossy(&o.stderr).trim()
            );
        }
        for p in o.stdout.split(|b| *b == 0).filter(|p| !p.is_empty()) {
            out.insert(PathBuf::from(String::from_utf8_lossy(p).into_owned()));
        }
        Ok(out)
    }

    /// Raw `git status --porcelain=v1` output (used by dream host-state
    /// snapshots).
    ///
    /// **Filter note:** `git status` can invoke locally configured clean
    /// filters (`filter.<name>.clean` in local `.git/config`).
    ///
    /// On a partial clone, no rename detection (it reads blobs the clone
    /// lacks): a staged rename shows as a delete plus an add.
    pub fn status_porcelain(&self) -> Result<String> {
        if self.partial {
            self.listing(&["status", "--porcelain=v1", "--no-renames"])
        } else {
            self.listing(&["status", "--porcelain=v1"])
        }
    }

    /// Raw `git worktree list --porcelain` output (used by dream host-state
    /// snapshots).
    pub fn list_worktrees_porcelain(&self) -> Result<String> {
        let mut s = self.listing(&["worktree", "list", "--porcelain"])?;
        // Each work tree is a stanza ending in a blank line: a listing cut
        // at LISTING_CAP keeps whole stanzas only.
        if !s.ends_with("\n\n")
            && let Some(i) = s.rfind("\n\n")
        {
            s.truncate(i + 2);
        }
        Ok(s)
    }

    /// `git stash list` output, one line per stash in `format` (a `git log`
    /// pretty format; used by dream host-state snapshots). A signature
    /// placeholder (`%G...`) is refused: it would run `gpg.program`.
    pub fn list_stashes(&self, format: &str) -> Result<String> {
        if asks_signature(format) {
            bail!("stash format {format:?} asks for a signature, which runs gpg: refused");
        }
        let fmt_arg = format!("--format={format}");
        self.listing(&["stash", "list", &fmt_arg])
    }

    /// Formatted `git for-each-ref` output over `patterns` (taken as patterns
    /// only, after `--end-of-options`). A `%(signature)` atom is refused: it
    /// would run `gpg.program`.
    pub fn list_refs(&self, format: &str, patterns: &[&str]) -> Result<String> {
        if format.contains("%(signature") {
            bail!("ref format {format:?} asks for a signature, which runs gpg: refused");
        }
        let fmt_arg = format!("--format={format}");
        let mut args = vec!["for-each-ref", fmt_arg.as_str(), "--end-of-options"];
        args.extend_from_slice(patterns);
        self.listing(&args)
    }

    /// Runs `git grep` with the supplied read-only arguments. Returns
    /// `Ok(Some(stdout))` on match (exit 0), `Ok(None)` on no matches (exit 1),
    /// and `Err` on other exit codes or timeout. The arguments must pass the
    /// read-only policy a dream's agent is held to
    /// ([`crate::policy::read_only_args`]: no `--no-index`, pager, pattern
    /// file or untracked files), and may not turn textconv back on.
    pub fn grep_revision(&self, grep_args: &[&str]) -> Result<Option<String>> {
        let owned: Vec<String> = grep_args.iter().map(|a| a.to_string()).collect();
        if !crate::policy::read_only_args("grep", &owned) {
            bail!("git grep {grep_args:?}: refused (not read-only)");
        }
        let mut args = Vec::with_capacity(grep_args.len() + 2);
        args.push("grep");
        args.push("--no-textconv");
        args.extend_from_slice(grep_args);
        let (label, out) = self.run_capped(&args)?;
        parse_grep_output(&label, &self.root, &out)
    }
}

impl Source for GitSource {
    fn backend(&self) -> BackendKind {
        BackendKind::Git
    }

    fn root(&self) -> &Path {
        &self.root
    }

    fn primary_root(&self) -> Result<Option<PathBuf>> {
        Self::main_checkout_of(&self.root, self.timeout)
    }

    fn remote_url(&self) -> Result<Option<String>> {
        // 1: no such key (no origin).
        Ok(self
            .readonly_maybe(&["config", "--get", "remote.origin.url"])?
            .map(|u| normalize_remote(&u)))
    }

    fn current_line(&self) -> Result<Option<String>> {
        GitSource::current_line(self)
    }

    fn head_timestamp(&self) -> Result<Option<i64>> {
        GitSource::head_timestamp(self)
    }

    fn head_timestamp_for_path(&self, rel_path: &Path) -> Result<Option<i64>> {
        GitSource::head_timestamp_for_path(self, rel_path)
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
        let cmd = readonly_cmd(&self.root, &["check-ref-format", "--branch", line]);
        let out = run_output(cmd, self.timeout, "git check-ref-format --branch")?;
        if !out.status.success() {
            bail!(
                "invalid line name {line:?}: {}",
                String::from_utf8_lossy(&out.stderr).trim()
            );
        }
        Ok(())
    }

    fn revision_on_line(&self, revision: &str, line: &str) -> Result<bool> {
        let rev_id = check_revision_id(revision, "revision")?;
        self.validate_line(line)?;
        let local_ref = format!("refs/heads/{line}");
        let remote_ref = format!("refs/remotes/origin/{line}");
        let has_local = self.ref_exists(&local_ref)?;
        let has_remote = self.ref_exists(&remote_ref)?;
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
        // A timeout or failure is an error, never "not published".
        let rbranches = self.readonly(&[
            "branch",
            "-r",
            "--contains",
            &rev_id,
            "--format=%(refname:short)",
        ])?;
        Ok(rbranches.lines().any(|line| {
            let l = line.trim();
            l.starts_with("origin/") && l != "origin/HEAD"
        }))
    }

    fn published_default_line(&self) -> Result<PublishedLine> {
        // -q, exit 1: origin/HEAD isn't set (or isn't symbolic): fall back to
        // main or master. One that names a line that's gone (pruned) is an
        // error, as is a timeout: never a reason to guess the line.
        let full_ref = match self.readonly_maybe(&[
            "symbolic-ref",
            "-q",
            "refs/remotes/origin/HEAD",
        ])? {
            None => self.fallback_origin_default()?,
            Some(sym) => {
                let target = sym.trim();
                if target.is_empty() || !self.ref_exists(target)? {
                    bail!(
                        "origin/HEAD in {:?} names {target:?}, which doesn't exist (set it again: git remote set-head origin --auto)",
                        self.root.display().to_string()
                    );
                }
                target.to_string()
            }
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

    fn merge_base(&self, a: &str, b: &str) -> Result<Option<String>> {
        let a = a.trim();
        let b = b.trim();
        if a.is_empty() || a.starts_with('-') {
            bail!("invalid revision {a:?} for merge-base");
        }
        if b.is_empty() || b.starts_with('-') {
            bail!("invalid revision {b:?} for merge-base");
        }
        let out = run_output(
            readonly_cmd(&self.root, &["merge-base", "--end-of-options", a, b]),
            self.timeout,
            "git merge-base",
        )?;
        match out.status.code() {
            Some(0) => {
                let raw = String::from_utf8_lossy(&out.stdout);
                let id = check_revision_id(raw.trim(), "merge-base revision")?;
                Ok(Some(id))
            }
            Some(1) => Ok(None),
            _ => Err(read_failed("git merge-base", &self.root, &out)),
        }
    }

    fn range_commits(&self, exclude: &str, include: &str, limit: usize) -> Result<RangeCommits> {
        let exc = check_revision_id(exclude, "exclude revision")?;
        let inc = check_revision_id(include, "include revision")?;
        let range = format!("{exc}..{inc}");

        let merges_out = self.readonly(&[
            "rev-list",
            "--merges",
            "--max-count=1",
            "--end-of-options",
            &range,
        ])?;
        let has_merges = !merges_out.trim().is_empty();

        let fetch_cap = limit.saturating_add(1);
        let max_count_arg = format!("--max-count={fetch_cap}");
        let log_out = self.readonly(&[
            "log",
            "--no-merges",
            &max_count_arg,
            "--format=%H\t%s",
            "--end-of-options",
            &range,
            "--",
        ])?;
        let mut commits = Vec::new();
        for line in log_out.lines() {
            if line.is_empty() {
                continue;
            }
            let (raw_id, subject) = match line.split_once('\t') {
                Some((id, subj)) => (id, subj),
                None => (line, ""),
            };
            let id = check_revision_id(raw_id, "range revision")?;
            commits.push(RevisionSummary {
                id,
                subject: subject.to_string(),
            });
        }
        let exceeded_cap = commits.len() > limit;
        if exceeded_cap {
            commits.truncate(limit);
        }
        Ok(RangeCommits {
            commits,
            exceeded_cap,
            has_merges,
        })
    }

    fn first_parent_range(
        &self,
        exclude: &str,
        include: &str,
        limit: usize,
    ) -> Result<Vec<String>> {
        let exc = check_revision_id(exclude, "exclude revision")?;
        let inc = check_revision_id(include, "include revision")?;
        if limit == 0 {
            return Ok(Vec::new());
        }
        let range = format!("{exc}..{inc}");
        let max_count_arg = format!("--max-count={limit}");
        let out = self.readonly(&[
            "rev-list",
            "--first-parent",
            "--reverse",
            &max_count_arg,
            "--end-of-options",
            &range,
        ])?;
        let mut ids = Vec::new();
        for line in out.lines() {
            let trimmed = line.trim();
            if trimmed.is_empty() {
                continue;
            }
            ids.push(check_revision_id(trimmed, "first-parent revision")?);
        }
        Ok(ids)
    }

    fn commit_messages(
        &self,
        exclude: Option<&str>,
        include: &str,
        since: Option<i64>,
        limit: usize,
    ) -> Result<CommitMessages> {
        let inc = check_revision_id(include, "include revision")?;
        let range = match exclude {
            Some(e) => format!("{}..{inc}", check_revision_id(e, "exclude revision")?),
            None => inc,
        };
        let fetch_cap = limit.saturating_add(1);
        let max_count_arg = format!("--max-count={fetch_cap}");
        let since_arg = since.map(|s| format!("--since=@{s}"));
        // One record per commit: id, subject, body, the raw trailer block (to
        // cut it from the body) and the trailers unfolded (to parse them).
        // Fields and commits are NUL-separated (`-z` separates commits): git
        // prints no NUL inside a message, while any other byte (0x1E, 0x1F)
        // may appear in one.
        let format = "--format=%H%x00%s%x00%b%x00%(trailers:only)%x00%(trailers:only,unfold)";
        let mut args = vec!["log", "-z", &max_count_arg, format];
        if let Some(a) = since_arg.as_deref() {
            args.push(a);
        }
        args.extend(["--end-of-options", range.as_str(), "--"]);
        let out = self.readonly(&args)?;
        let mut fields: Vec<&str> = if out.is_empty() {
            Vec::new()
        } else {
            out.split('\0').collect()
        };
        // Git ends the output with one more NUL when the last commit's last
        // field is not empty.
        if fields.len() % 5 == 1 && fields.last() == Some(&"") {
            fields.pop();
        }
        if !fields.len().is_multiple_of(5) {
            bail!(
                "git log in {} printed {} NUL-separated fields, not 5 per commit",
                self.root.display(),
                fields.len()
            );
        }
        let mut commits = Vec::new();
        for rec in fields.chunks(5) {
            let [raw_id, subject, body, raw_trailers, trailers] = rec else {
                unreachable!("chunks of 5");
            };
            commits.push(CommitMessage {
                id: check_revision_id(raw_id.trim(), "commit revision")?,
                subject: subject.to_string(),
                body: body_without_trailers(body, raw_trailers),
                trailers: parse_trailers(trailers),
            });
        }
        let exceeded_cap = commits.len() > limit;
        if exceeded_cap {
            commits.truncate(limit);
        }
        Ok(CommitMessages {
            commits,
            exceeded_cap,
        })
    }

    fn patch_ids_for_revisions(
        &self,
        revisions: &[String],
    ) -> Result<HashMap<String, Option<String>>> {
        if revisions.is_empty() {
            return Ok(HashMap::new());
        }
        let mut unique = Vec::with_capacity(revisions.len());
        let mut result: HashMap<String, Option<String>> = HashMap::with_capacity(revisions.len());
        for raw in revisions {
            let rev = check_revision_id(raw, "patch-id revision")?;
            if result.insert(rev.clone(), None).is_none() {
                unique.push(rev);
            }
        }
        let mut stdin_bytes = Vec::with_capacity(unique.len() * 41);
        for rev in &unique {
            stdin_bytes.extend_from_slice(rev.as_bytes());
            stdin_bytes.push(b'\n');
        }
        let producer = readonly_cmd(
            &self.root,
            &[
                "log",
                "--stdin",
                "--no-walk=unsorted",
                "-p",
                "--no-color",
                "--format=commit %H",
                "--no-merges",
                "--no-renames",
                "--no-ext-diff",
                "--no-textconv",
                "--binary",
            ],
        );
        let consumer = readonly_cmd(&self.root, &["patch-id", "--stable"]);
        let raw_out = run_piped_git(
            &self.root,
            producer,
            Some(stdin_bytes),
            "git log --stdin --no-walk=unsorted -p",
            consumer,
            "git patch-id --stable",
            self.timeout,
            LISTING_CAP,
        )?;
        let text = String::from_utf8_lossy(&raw_out);
        for line in text.lines() {
            let trimmed = line.trim();
            if trimmed.is_empty() {
                continue;
            }
            let mut parts = trimmed.split_whitespace();
            let (Some(raw_pid), Some(raw_sha), None) = (parts.next(), parts.next(), parts.next())
            else {
                bail!("malformed git patch-id output line: {trimmed:?}");
            };
            let patch_id = check_revision_id(raw_pid, "patch-id")?;
            let commit_sha = check_revision_id(raw_sha, "patch-id commit")?;
            if let Some(slot) = result.get_mut(&commit_sha) {
                *slot = Some(patch_id);
            }
        }
        Ok(result)
    }

    fn cumulative_patch_id(&self, base: &str, tip: &str) -> Result<Option<String>> {
        let base_id = check_revision_id(base, "base revision")?;
        let tip_id = check_revision_id(tip, "tip revision")?;
        let producer = readonly_cmd(
            &self.root,
            &[
                "diff",
                "--no-color",
                "--no-renames",
                "--no-ext-diff",
                "--no-textconv",
                "--binary",
                "--end-of-options",
                &base_id,
                &tip_id,
            ],
        );
        let consumer = readonly_cmd(&self.root, &["patch-id", "--stable"]);
        let raw_out = run_piped_git(
            &self.root,
            producer,
            None,
            "git diff",
            consumer,
            "git patch-id --stable",
            self.timeout,
            LISTING_CAP,
        )?;
        let text = String::from_utf8_lossy(&raw_out);
        let lines: Vec<&str> = text
            .lines()
            .map(str::trim)
            .filter(|l| !l.is_empty())
            .collect();
        if lines.is_empty() {
            return Ok(None);
        }
        if lines.len() != 1 {
            bail!(
                "expected at most 1 line from git diff | git patch-id --stable, got {}",
                lines.len()
            );
        }
        let raw_pid = lines[0]
            .split_whitespace()
            .next()
            .ok_or_else(|| anyhow::anyhow!("malformed git patch-id line: {:?}", lines[0]))?;
        Ok(Some(check_revision_id(raw_pid, "cumulative patch-id")?))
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
        // On a partial clone, no rename detection (it reads blobs the clone
        // lacks). A rename still counts as a local change, as a delete plus
        // an add, so the clean-tree check holds.
        let mut args = vec!["status", "--porcelain", "--untracked-files=normal"];
        if self.partial {
            args.push("--no-renames");
        }
        let status = self.readonly(&args).with_context(|| {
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
        // The fetch runs in its own process group with no terminal: ssh
        // can't ask for a passphrase or a host key there, so it runs in
        // batch mode and fails at once rather than stalling to the timeout.
        // A configured core.sshCommand is the person's and is kept.
        let configured_ssh = self
            .readonly_maybe(&["config", "--get", "core.sshCommand"])?
            .is_some();
        let mut cmd = base_git_cmd(&self.root);
        cmd.args(["-c", "core.quotePath=false", "-c", "core.fsmonitor=false"]);
        if !configured_ssh {
            cmd.args(["-c", "core.sshCommand=ssh -o BatchMode=yes"]);
        }
        cmd.args(["fetch", "origin"]);
        let out = run_output(cmd, self.refresh_timeout, "git fetch origin")
            .context("an ssh remote that needs a passphrase or a host-key answer can't ask here: run git fetch origin in a terminal")?;
        if !out.status.success() {
            bail!(
                "git fetch origin in {}: {} (an ssh remote that needs a passphrase or a host-key answer can't ask here: run git fetch origin in a terminal)",
                self.root.display(),
                String::from_utf8_lossy(&out.stderr).trim()
            );
        }
        Ok(())
    }

    fn has_revision(&self, rev: &str) -> Result<bool> {
        let raw = rev.trim();
        if raw.is_empty() || raw.starts_with('-') {
            return Ok(false);
        }
        self.revision_known(raw)
    }

    fn is_ignored(&self, path: &Path) -> Result<bool> {
        let mut cmd = readonly_cmd(&self.root, &["check-ignore", "-q", "--no-index", "--"]);
        cmd.arg(path);
        let out = run_output(cmd, self.timeout, "git check-ignore -q")?;
        // 0: ignored; 1: not ignored; anything else: git failed.
        match out.status.code() {
            Some(0) => Ok(true),
            Some(1) => Ok(false),
            _ => bail!(
                "git check-ignore -q -- {:?} in {}: {}",
                path.display().to_string(),
                self.root.display(),
                String::from_utf8_lossy(&out.stderr).trim()
            ),
        }
    }
}

#[cfg(test)]
mod piped_git_tests {
    use super::*;

    /// Proves that `run_piped_git` drops `consumer_cmd` right after spawning so
    /// an early consumer exit delivers SIGPIPE/EPIPE to a >64 KiB producer
    /// instead of deadlocking until timeout, and reports the consumer's error
    /// rather than masking it with the producer's broken pipe.
    #[test]
    fn failing_consumer_returns_consumer_error_promptly_over_producer_sigpipe() {
        let tmp = tempfile::TempDir::new().unwrap();
        let mut producer = Command::new("sh");
        // Emit 1 MiB (>64 KiB pipe buffer) so a leaked read-end fd in the parent
        // would block the producer forever until timeout.
        producer.args(["-c", "dd if=/dev/zero bs=4096 count=256 2>/dev/null"]);
        let mut consumer = Command::new("sh");
        consumer.args(["-c", "echo consumer-boom >&2; exit 7"]);

        let start = std::time::Instant::now();
        let err = run_piped_git(
            tmp.path(),
            producer,
            None,
            "producer-1mib",
            consumer,
            "failing-consumer",
            Duration::from_secs(10),
            LISTING_CAP,
        )
        .unwrap_err();
        let took = start.elapsed();

        assert!(
            !is_timeout_err(&err),
            "must fail promptly, not time out ({took:?}): {err:#}"
        );
        assert!(
            took < Duration::from_secs(5),
            "expected prompt failure, took {took:?}: {err:#}"
        );
        let msg = format!("{err:#}");
        assert!(
            msg.contains("failing-consumer") && msg.contains("consumer-boom"),
            "expected consumer error over producer SIGPIPE, got: {msg}"
        );
    }
}
