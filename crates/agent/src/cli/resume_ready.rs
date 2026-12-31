//! External pre-resume readiness protocol for `agent resume --all`.
//!
//! Keeps host-specific readiness checks (network, desktop keyrings, vaults,
//! VPNs, etc.) completely outside `rmuxai`: when `resume.ready_command` is set
//! in `<data dir>/config.json`, `agent resume --all` executes that command
//! directly (no shell) before launching any resumed agents.
//!
//! Protocol:
//! - Request (stdin, then EOF): JSON object
//!   `{"version":1,"host":"<host>","timeout_ms":<u64>,"agents":[{"name",...}]}`.
//!   Simple tools may ignore stdin (`BrokenPipe` is ignored).
//! - Progress & report (stdout, line-delimited):
//!   - JSON objects with boolean `"ready"` (and optional string `"detail"`)
//!     update the structured readiness state and log `resume ready: <detail>`
//!     to stderr (unless `-q`).
//!   - Non-JSON lines are logged to stderr (unless `-q`) and kept as fallback
//!     detail.
//! - Outcome:
//!   - Exit `0` is ready unless the last structured JSON report explicitly
//!     returned `"ready": false`.
//!   - Non-zero exit, timeout, or Ctrl-C/SIGTERM fails `agent resume --all`
//!     before any agent starts, terminating the command's process group
//!     (`SIGTERM` -> grace -> unconditional `SIGKILL`) and naming the last
//!     detail / stderr and `--no-ready-check`.
//!   - Pipe draining after the leader exits is strictly bounded so a
//!     backgrounded helper or `setsid` descendant holding stdout/stderr open
//!     cannot hang `agent resume --all`.

use std::collections::VecDeque;
use std::io::{BufRead, BufReader, Read, Write};
use std::process::{Command, ExitStatus, Stdio};
use std::sync::{Arc, Mutex, mpsc};
use std::time::{Duration, Instant};

use agent_base::gostd::strconv::quote;
use agent_base::gostd::time::format_duration;
use serde::Serialize;

use super::root::Ctx;
use super::signals;

/// Protocol version sent in the stdin JSON request.
pub const READY_PROTOCOL_VERSION: u32 = 1;

/// Maximum bytes accepted per stdout status line before truncation.
const MAX_LINE_BYTES: usize = 64 * 1024;

/// Maximum bytes retained from stderr for error diagnostics.
const MAX_STDERR_BYTES: usize = 8 * 1024;

/// Grace period after `SIGTERM` before unconditional `SIGKILL` on timeout/interrupt.
const KILL_GRACE: Duration = Duration::from_millis(500);

/// Maximum time to wait for stdout/stderr EOF after the leader process exits,
/// so normal buffered final lines are never missed while surviving grandchildren
/// holding pipe FDs open cannot block indefinitely.
const EOF_DRAIN_GRACE: Duration = Duration::from_millis(200);

/// One agent scheduled to be resumed by `agent resume --all`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ReadyAgent {
    pub name: String,
    pub backend: String,
    pub cwd: String,
    pub namespace: String,
}

/// JSON payload delivered on stdin to `resume.ready_command`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ReadyRequest {
    pub version: u32,
    pub host: String,
    pub timeout_ms: Option<u64>,
    pub agents: Vec<ReadyAgent>,
}

/// One parsed line emitted on stdout by `resume.ready_command`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReadyLine {
    Structured { ready: bool, detail: Option<String> },
    Plain(String),
}

/// Final parsed stdout state accumulated over the process's lifetime.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct ReadyStdoutState {
    pub last_structured: Option<(bool, Option<String>)>,
    pub last_plain: Option<String>,
}

/// Parses one trimmed stdout line from a readiness command.
///
/// A JSON object containing a boolean `"ready"` field is treated as a
/// structured protocol message; anything else is treated as plain status text.
pub fn parse_ready_line(line: &str) -> ReadyLine {
    let trimmed = line.trim();
    if trimmed.starts_with('{')
        && let Ok(serde_json::Value::Object(map)) =
            serde_json::from_str::<serde_json::Value>(trimmed)
        && let Some(serde_json::Value::Bool(ready)) = map.get("ready")
    {
        let detail = map
            .get("detail")
            .and_then(serde_json::Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_owned);
        return ReadyLine::Structured {
            ready: *ready,
            detail,
        };
    }
    ReadyLine::Plain(trimmed.to_owned())
}

/// Evaluates the final outcome of a completed readiness command.
pub fn evaluate_ready_exit(
    prog: &str,
    status: ExitStatus,
    stdout: &ReadyStdoutState,
    stderr_tail: &str,
) -> anyhow::Result<Option<String>> {
    if status.success() {
        if let Some((false, detail)) = &stdout.last_structured {
            let why = best_detail(detail.as_deref(), stdout.last_plain.as_deref(), stderr_tail)
                .unwrap_or_else(|| "reported ready=false".to_owned());
            anyhow::bail!(
                "resume ready check refused ({prog}): {why} (pass --no-ready-check to skip)"
            );
        }
        let detail = stdout
            .last_structured
            .as_ref()
            .and_then(|(_, d)| d.clone())
            .or_else(|| stdout.last_plain.clone());
        return Ok(detail);
    }

    let exit_desc = describe_exit(status);
    let structured_detail = stdout
        .last_structured
        .as_ref()
        .and_then(|(_, d)| d.as_deref());
    let detail = best_detail(structured_detail, stdout.last_plain.as_deref(), stderr_tail);
    match detail {
        Some(why) => anyhow::bail!(
            "resume ready check failed ({prog}: {exit_desc}): {why} (pass --no-ready-check to skip)"
        ),
        None => anyhow::bail!(
            "resume ready check failed ({prog}: {exit_desc}) (pass --no-ready-check to skip)"
        ),
    }
}

/// Formats an argv command for display (dry-run / `agent config`).
pub fn format_ready_command(argv: &[String]) -> String {
    argv.iter()
        .map(|arg| {
            if arg.is_empty() || arg.chars().any(|c| c.is_whitespace() || c == '"') {
                quote(arg)
            } else {
                arg.clone()
            }
        })
        .collect::<Vec<_>>()
        .join(" ")
}

/// Formats the `--dry-run` summary line when `resume.ready_command` is set.
pub fn dry_run_ready_line(argv: &[String], timeout: Duration) -> String {
    let cmd = format_ready_command(argv);
    if timeout.is_zero() {
        format!("ready check: would run {cmd} (no timeout)")
    } else {
        format!(
            "ready check: would run {cmd} (timeout {})",
            format_duration(timeout)
        )
    }
}

enum WaitOutcome {
    Exited,
    TimedOut,
    Interrupted,
}

/// Executes `argv` under the pre-resume readiness protocol.
pub fn run_ready_command(
    ctx: &Ctx,
    argv: &[String],
    timeout: Duration,
    req: &ReadyRequest,
) -> anyhow::Result<()> {
    let Some(prog) = argv.first() else {
        return Ok(());
    };
    let req_bytes = serde_json::to_vec(req)?;

    let mut cmd = Command::new(prog);
    cmd.args(&argv[1..])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    #[cfg(unix)]
    {
        use std::os::unix::process::CommandExt as _;
        cmd.process_group(0);
    }

    // Allocate event pipes BEFORE spawning the child so FD exhaustion cannot
    // leak a started child process.
    let (exit_rd, exit_wr) = signals::nonblocking_pipe()?;
    let (progress_rd, progress_wr) = signals::nonblocking_pipe()?;

    // Install Ctrl-C / SIGTERM / SIGHUP handlers before spawning so an
    // interrupt tears down the isolated child process group instead of
    // orphaning it.
    let interrupts = signals::Interrupts::with_wake().ok();

    let mut child = cmd.spawn().map_err(|e| {
        anyhow::anyhow!(
            "starting resume ready command {}: {e} (pass --no-ready-check to skip)",
            quote(prog)
        )
    })?;
    let pid = child.id();
    let stdin = child.stdin.take();
    let stdout = child.stdout.take();
    let stderr = child.stderr.take();

    // Write request JSON on a detached thread and close stdin immediately so
    // large payloads or a surviving pipe holder can never deadlock or block
    // teardown.
    if let Some(mut s) = stdin {
        let _ = std::thread::Builder::new()
            .name("resume-ready-stdin".into())
            .spawn(move || {
                let _ = s.write_all(&req_bytes);
                let _ = s.write_all(b"\n");
                let _ = s.flush();
            });
    }

    let stdout_state = Arc::new(Mutex::new(ReadyStdoutState::default()));
    let stderr_ring = Arc::new(Mutex::new(VecDeque::<u8>::new()));
    let (stdout_eof_tx, stdout_eof_rx) = mpsc::sync_channel::<()>(1);
    let (stderr_eof_tx, stderr_eof_rx) = mpsc::sync_channel::<()>(1);
    let (progress_tx, progress_rx) = mpsc::channel::<String>();

    let quiet = ctx.quiet();

    // Detached stdout reader: pushes structured/plain updates into shared state
    // and forwards progress messages via channel (so the main thread writes to
    // `ctx` without needing `'static` borrows). If a background grandchild keeps
    // stdout open after the leader exits, the main thread bounds its EOF wait
    // rather than blocking forever on join.
    if let Some(out) = stdout {
        let state = Arc::clone(&stdout_state);
        let ptx = progress_tx;
        let _ = std::thread::Builder::new()
            .name("resume-ready-stdout".into())
            .spawn(move || {
                use std::os::fd::AsRawFd as _;
                let mut reader = BufReader::new(out);
                let mut buf = Vec::new();
                loop {
                    buf.clear();
                    match read_line_bounded(&mut reader, &mut buf, MAX_LINE_BYTES) {
                        Ok(0) => break,
                        Ok(_) => {
                            let line = String::from_utf8_lossy(&buf);
                            let trimmed = line.trim();
                            if trimmed.is_empty() {
                                continue;
                            }
                            match parse_ready_line(trimmed) {
                                ReadyLine::Structured { ready, detail } => {
                                    if !quiet {
                                        let msg = match detail.as_deref() {
                                            Some(d) => format!("resume ready: {d}\n"),
                                            None if !ready => {
                                                "resume ready: waiting...\n".to_owned()
                                            }
                                            None => "resume ready: ready\n".to_owned(),
                                        };
                                        let _ = ptx.send(msg);
                                        let byte: u8 = 1;
                                        // SAFETY: waking owned non-blocking progress pipe.
                                        let _ = unsafe {
                                            libc::write(
                                                progress_wr.as_raw_fd(),
                                                (&byte as *const u8).cast(),
                                                1,
                                            )
                                        };
                                    }
                                    if let Ok(mut st) = state.lock() {
                                        st.last_structured = Some((ready, detail));
                                    }
                                }
                                ReadyLine::Plain(text) => {
                                    if !quiet {
                                        let _ = ptx.send(format!("resume ready: {text}\n"));
                                        let byte: u8 = 1;
                                        // SAFETY: waking owned non-blocking progress pipe.
                                        let _ = unsafe {
                                            libc::write(
                                                progress_wr.as_raw_fd(),
                                                (&byte as *const u8).cast(),
                                                1,
                                            )
                                        };
                                    }
                                    if let Ok(mut st) = state.lock() {
                                        st.last_plain = Some(text);
                                    }
                                }
                            }
                        }
                        Err(_) => break,
                    }
                }
                drop(progress_wr);
                let _ = stdout_eof_tx.send(());
            });
    } else {
        drop(progress_wr);
        drop(progress_tx);
        let _ = stdout_eof_tx.send(());
    }

    if let Some(err) = stderr {
        let ring = Arc::clone(&stderr_ring);
        let _ = std::thread::Builder::new()
            .name("resume-ready-stderr".into())
            .spawn(move || {
                let mut r = err;
                let mut buf = [0u8; 4096];
                loop {
                    match r.read(&mut buf) {
                        Ok(0) => break,
                        Ok(n) => {
                            if let Ok(mut q) = ring.lock() {
                                for &b in &buf[..n] {
                                    if q.len() == MAX_STDERR_BYTES {
                                        q.pop_front();
                                    }
                                    q.push_back(b);
                                }
                            }
                        }
                        Err(_) => break,
                    }
                }
                let _ = stderr_eof_tx.send(());
            });
    } else {
        let _ = stderr_eof_tx.send(());
    }

    // Event-driven exit pipe so `poll(2)` simultaneously watches leader exit,
    // streamed progress wakeups, `Interrupts` self-pipe, and the exact deadline
    // with zero polling tick.
    let (exit_tx, exit_rx) = mpsc::sync_channel::<std::io::Result<ExitStatus>>(1);
    let waiter_handle = std::thread::Builder::new()
        .name("resume-ready-wait".into())
        .spawn(move || {
            let status = child.wait();
            let _ = exit_tx.send(status);
            let byte: u8 = 1;
            use std::os::fd::AsRawFd as _;
            // SAFETY: writing one byte to the owned non-blocking pipe write end.
            let _ = unsafe { libc::write(exit_wr.as_raw_fd(), (&byte as *const u8).cast(), 1) };
            drop(exit_wr);
        });
    let waiter_handle = match waiter_handle {
        Ok(h) => h,
        Err(e) => {
            terminate_process_group(pid, true);
            return Err(anyhow::anyhow!(
                "spawning waiter thread for resume ready command {prog}: {e}"
            ));
        }
    };

    let flush_progress = |rx: &mpsc::Receiver<String>| {
        while let Ok(msg) = rx.try_recv() {
            ctx.write_err_best_effort(&msg);
        }
    };

    let outcome = wait_for_leader_or_signal(
        &exit_rd,
        &progress_rd,
        interrupts.as_ref(),
        timeout,
        &progress_rx,
        &flush_progress,
    );

    let wait_res = match outcome {
        WaitOutcome::Exited => exit_rx.recv().ok(),
        WaitOutcome::TimedOut | WaitOutcome::Interrupted => {
            // Escalate TERM -> grace -> UNCONDITIONAL KILL on the entire
            // process group: even if the leader exits promptly on SIGTERM, a
            // group member trapping SIGTERM must still be killed.
            terminate_process_group(pid, false);
            match exit_rx.recv_timeout(KILL_GRACE) {
                Ok(res) => {
                    terminate_process_group(pid, true);
                    Some(res)
                }
                Err(_) => {
                    terminate_process_group(pid, true);
                    exit_rx.recv().ok()
                }
            }
        }
    };
    let _ = waiter_handle.join();

    // Bounded EOF drain: normal processes close stdout/stderr on exit so this
    // wakes in <1 ms with every final line captured; if a backgrounded child
    // or `setsid` descendant holds pipe FDs open, return promptly at the cap.
    let drain_deadline = Instant::now() + EOF_DRAIN_GRACE;
    for eof_rx in [&stdout_eof_rx, &stderr_eof_rx] {
        let rem = drain_deadline.saturating_duration_since(Instant::now());
        if !rem.is_zero() {
            let _ = eof_rx.recv_timeout(rem);
        }
    }
    flush_progress(&progress_rx);

    let final_stdout = stdout_state.lock().map(|s| s.clone()).unwrap_or_default();
    let final_stderr = stderr_ring
        .lock()
        .map(|q| {
            let bytes: Vec<u8> = q.iter().copied().collect();
            String::from_utf8_lossy(&bytes).into_owned()
        })
        .unwrap_or_default();

    match outcome {
        WaitOutcome::TimedOut => {
            let structured_detail = final_stdout
                .last_structured
                .as_ref()
                .and_then(|(_, d)| d.as_deref());
            let detail = best_detail(
                structured_detail,
                final_stdout.last_plain.as_deref(),
                &final_stderr,
            );
            match detail {
                Some(why) => anyhow::bail!(
                    "resume ready check timed out after {} ({prog}): {why} (pass --no-ready-check to skip)",
                    format_duration(timeout)
                ),
                None => anyhow::bail!(
                    "resume ready check timed out after {} ({prog}) (pass --no-ready-check to skip)",
                    format_duration(timeout)
                ),
            }
        }
        WaitOutcome::Interrupted => {
            anyhow::bail!("resume ready check interrupted ({prog})");
        }
        WaitOutcome::Exited => {}
    }

    let status = match wait_res {
        Some(Ok(st)) => st,
        Some(Err(e)) => anyhow::bail!("waiting for resume ready command {prog}: {e}"),
        None => anyhow::bail!("waiting for resume ready command {prog}: waiter stopped"),
    };
    evaluate_ready_exit(prog, status, &final_stdout, &final_stderr)?;
    Ok(())
}

#[cfg(unix)]
fn wait_for_leader_or_signal(
    exit_rd: &std::os::fd::OwnedFd,
    progress_rd: &std::os::fd::OwnedFd,
    interrupts: Option<&signals::Interrupts>,
    timeout: Duration,
    progress_rx: &mpsc::Receiver<String>,
    flush_progress: &impl Fn(&mpsc::Receiver<String>),
) -> WaitOutcome {
    use std::os::fd::AsRawFd as _;

    let deadline = (!timeout.is_zero()).then(|| Instant::now() + timeout);
    let wake_fd = interrupts.and_then(signals::Interrupts::wake_fd);
    let mut progress_open = true;

    loop {
        flush_progress(progress_rx);
        if interrupts.is_some_and(signals::Interrupts::fired) {
            return WaitOutcome::Interrupted;
        }
        let poll_ms: libc::c_int = match deadline {
            Some(dl) => {
                let rem = dl.saturating_duration_since(Instant::now());
                if rem.is_zero() {
                    return WaitOutcome::TimedOut;
                }
                rem.as_millis().clamp(1, i32::MAX as u128) as libc::c_int
            }
            None => -1,
        };

        let mut fds = [
            libc::pollfd {
                fd: exit_rd.as_raw_fd(),
                events: libc::POLLIN,
                revents: 0,
            },
            libc::pollfd {
                fd: if progress_open {
                    progress_rd.as_raw_fd()
                } else {
                    -1
                },
                events: libc::POLLIN,
                revents: 0,
            },
            libc::pollfd {
                fd: wake_fd.unwrap_or(-1),
                events: libc::POLLIN,
                revents: 0,
            },
        ];
        // SAFETY: `fds` points to 3 valid `pollfd` entries (`fd == -1` is ignored by poll(2)).
        let rc = unsafe { libc::poll(fds.as_mut_ptr(), 3, poll_ms) };
        if rc < 0 {
            let err = std::io::Error::last_os_error();
            if err.kind() == std::io::ErrorKind::Interrupted {
                if interrupts.is_some_and(signals::Interrupts::fired) {
                    return WaitOutcome::Interrupted;
                }
                continue;
            }
            continue;
        }
        if fds[0].revents & (libc::POLLIN | libc::POLLHUP) != 0 {
            return WaitOutcome::Exited;
        }
        if fds[1].revents & libc::POLLIN != 0 {
            let mut drain = [0u8; 64];
            // SAFETY: draining owned non-blocking progress pipe read end.
            let _ = unsafe {
                libc::read(
                    progress_rd.as_raw_fd(),
                    drain.as_mut_ptr().cast(),
                    drain.len(),
                )
            };
        }
        if fds[1].revents & libc::POLLHUP != 0 {
            progress_open = false;
        }
        if (fds[2].revents & libc::POLLIN != 0)
            && interrupts.is_some_and(signals::Interrupts::fired)
        {
            return WaitOutcome::Interrupted;
        }
    }
}

fn best_detail(structured: Option<&str>, plain: Option<&str>, stderr_tail: &str) -> Option<String> {
    if let Some(s) = structured.map(str::trim).filter(|s| !s.is_empty()) {
        return Some(s.to_owned());
    }
    if let Some(p) = plain.map(str::trim).filter(|s| !s.is_empty()) {
        return Some(p.to_owned());
    }
    let err = stderr_tail.trim();
    if !err.is_empty() {
        return Some(err.to_owned());
    }
    None
}

fn describe_exit(status: ExitStatus) -> String {
    if let Some(code) = status.code() {
        return format!("exit status {code}");
    }
    #[cfg(unix)]
    {
        use std::os::unix::process::ExitStatusExt as _;
        if let Some(sig) = status.signal() {
            return format!("signal {}", agent_base::gostd::os::signal_name(sig));
        }
    }
    status.to_string()
}

fn read_line_bounded<R: BufRead>(
    reader: &mut R,
    out: &mut Vec<u8>,
    max_bytes: usize,
) -> std::io::Result<usize> {
    let mut total = 0usize;
    loop {
        let buf = reader.fill_buf()?;
        if buf.is_empty() {
            return Ok(total);
        }
        if let Some(pos) = buf.iter().position(|&b| b == b'\n') {
            let chunk = &buf[..=pos];
            let keep = max_bytes.saturating_sub(out.len()).min(chunk.len());
            out.extend_from_slice(&chunk[..keep]);
            total += chunk.len();
            let consume = chunk.len();
            reader.consume(consume);
            return Ok(total);
        }
        let keep = max_bytes.saturating_sub(out.len()).min(buf.len());
        out.extend_from_slice(&buf[..keep]);
        total += buf.len();
        let consume = buf.len();
        reader.consume(consume);
    }
}

fn terminate_process_group(pid: u32, force: bool) {
    #[cfg(unix)]
    {
        if let Ok(pgid) = i32::try_from(pid)
            && pgid > 0
        {
            let sig = if force { libc::SIGKILL } else { libc::SIGTERM };
            // SAFETY: `pid` is the owned child process started in its own
            // process group via `process_group(0)`.
            unsafe {
                libc::kill(-pgid, sig);
            }
        }
    }
    #[cfg(not(unix))]
    {
        let _ = (pid, force);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_ready_line_distinguishes_structured_and_plain() {
        assert_eq!(
            parse_ready_line(r#"{"ready":false,"detail":"waiting for keyring"}"#),
            ReadyLine::Structured {
                ready: false,
                detail: Some("waiting for keyring".into()),
            }
        );
        assert_eq!(
            parse_ready_line(r#"{"ready":true,"detail":"  ok  "}"#),
            ReadyLine::Structured {
                ready: true,
                detail: Some("ok".into()),
            }
        );
        assert_eq!(
            parse_ready_line(r#"{"ready":true,"detail":"   "}"#),
            ReadyLine::Structured {
                ready: true,
                detail: None,
            }
        );
        // JSON without boolean `ready` falls back to Plain.
        assert_eq!(
            parse_ready_line(r#"{"status":"ok"}"#),
            ReadyLine::Plain(r#"{"status":"ok"}"#.into())
        );
        assert_eq!(
            parse_ready_line("network up"),
            ReadyLine::Plain("network up".into())
        );
    }

    #[test]
    fn format_ready_command_quotes_only_whitespace_or_empty() {
        assert_eq!(
            format_ready_command(&["/usr/bin/check".into(), "--flag".into(), "a b".into()]),
            r#"/usr/bin/check --flag "a b""#
        );
        assert_eq!(
            dry_run_ready_line(&["/bin/true".into()], Duration::from_secs(120)),
            "ready check: would run /bin/true (timeout 2m0s)"
        );
    }

    #[cfg(unix)]
    #[test]
    fn evaluate_ready_exit_enforces_explicit_ready_false_and_nonzero() {
        use std::os::unix::process::ExitStatusExt as _;
        let ok = ExitStatus::from_raw(0);
        let fail = ExitStatus::from_raw(1 << 8);

        let st_ok = ReadyStdoutState {
            last_structured: Some((true, Some("all green".into()))),
            last_plain: None,
        };
        assert_eq!(
            evaluate_ready_exit("/bin/ready", ok, &st_ok, "").unwrap(),
            Some("all green".into())
        );

        // Exit 0 with explicit ready=false must still fail!
        let st_refuse = ReadyStdoutState {
            last_structured: Some((false, Some("keyring locked".into()))),
            last_plain: None,
        };
        let err = evaluate_ready_exit("/bin/ready", ok, &st_refuse, "").unwrap_err();
        let msg = format!("{err:#}");
        assert!(
            msg.contains("refused")
                && msg.contains("keyring locked")
                && msg.contains("--no-ready-check"),
            "unexpected error: {msg}"
        );

        // Non-zero exit falls back to stderr when stdout is empty.
        let st_empty = ReadyStdoutState::default();
        let err = evaluate_ready_exit("/bin/ready", fail, &st_empty, "no route\n").unwrap_err();
        let msg = format!("{err:#}");
        assert!(
            msg.contains("exit status 1")
                && msg.contains("no route")
                && msg.contains("--no-ready-check"),
            "unexpected error: {msg}"
        );
    }
}
