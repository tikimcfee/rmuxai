//! External pre-resume readiness protocol for `agent resume --all`.
//!
//! Keeps host-specific readiness checks (network, desktop keyrings, vaults,
//! VPNs, etc.) completely outside `rmuxai`: when `resume.ready_command` is set
//! in `<data dir>/config.json`, `agent resume --all` executes that command
//! directly (no shell) before launching any resumed agents.
//!
//! Protocol:
//! - Request (stdin, then EOF): JSON object
//!   `{"version":1,"host":"<host>","timeout_ms":<u64|null>,"agents":[{"name",...}]}`.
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
//!   - Non-zero exit or timeout fails `agent resume --all` before any agent
//!     starts, naming the last detail / stderr and `--no-ready-check`.

use std::io::{BufRead, BufReader, Read, Write};
use std::process::{Command, ExitStatus, Stdio};
use std::sync::mpsc;
use std::time::Duration;

use agent_base::gostd::strconv::quote;
use agent_base::gostd::time::format_duration;
use serde::Serialize;

use super::root::Ctx;

/// Protocol version sent in the stdin JSON request.
pub const READY_PROTOCOL_VERSION: u32 = 1;

/// Maximum bytes accepted per stdout status line before truncation.
const MAX_LINE_BYTES: usize = 64 * 1024;

/// Maximum bytes retained from stderr for error diagnostics.
const MAX_STDERR_BYTES: usize = 8 * 1024;

/// Grace period after `SIGTERM` before `SIGKILL` on timeout.
const KILL_GRACE: Duration = Duration::from_millis(500);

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

/// Executes `argv` under the pre-resume readiness protocol.
pub fn run_ready_command(
    ctx: &Ctx,
    argv: &[String],
    timeout: Duration,
    req: &ReadyRequest,
) -> anyhow::Result<Option<String>> {
    let Some(prog) = argv.first() else {
        return Ok(None);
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

    let mut child = cmd.spawn().map_err(|e| {
        anyhow::anyhow!(
            "starting resume ready command {}: {e} (pass --no-ready-check to skip)",
            quote(prog)
        )
    })?;
    let pid = child.id();
    let mut stdin = child.stdin.take();
    let stdout = child.stdout.take();
    let stderr = child.stderr.take();

    let quiet = ctx.quiet();
    let mut stdout_state = ReadyStdoutState::default();
    let mut stderr_tail = String::new();
    let mut timed_out = false;
    let mut wait_res: Option<std::io::Result<ExitStatus>> = None;

    std::thread::scope(|scope| {
        // Write request JSON on a dedicated thread and close stdin immediately
        // so large payloads can never deadlock against stdout/stderr.
        let stdin_handle = scope.spawn(move || {
            if let Some(mut s) = stdin.take() {
                let _ = s.write_all(&req_bytes);
                let _ = s.write_all(b"\n");
                let _ = s.flush();
            }
        });

        let stdout_handle = scope.spawn(move || {
            let mut state = ReadyStdoutState::default();
            if let Some(out) = stdout {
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
                                        ctx.write_err_best_effort(&msg);
                                    }
                                    state.last_structured = Some((ready, detail));
                                }
                                ReadyLine::Plain(text) => {
                                    if !quiet {
                                        ctx.write_err_best_effort(&format!(
                                            "resume ready: {text}\n"
                                        ));
                                    }
                                    state.last_plain = Some(text);
                                }
                            }
                        }
                        Err(_) => break,
                    }
                }
            }
            state
        });

        let stderr_handle = scope.spawn(move || {
            if let Some(err) = stderr {
                read_tail_bounded(err, MAX_STDERR_BYTES)
            } else {
                String::new()
            }
        });

        let (tx, rx) = mpsc::sync_channel(1);
        let waiter_handle = scope.spawn(move || {
            let status = child.wait();
            let _ = tx.send(status);
        });

        if timeout.is_zero() {
            wait_res = rx.recv().ok();
        } else {
            match rx.recv_timeout(timeout) {
                Ok(res) => {
                    wait_res = Some(res);
                }
                Err(mpsc::RecvTimeoutError::Timeout) => {
                    timed_out = true;
                    terminate_process_group(pid, false);
                    if let Ok(res) = rx.recv_timeout(KILL_GRACE) {
                        wait_res = Some(res);
                    } else {
                        terminate_process_group(pid, true);
                        wait_res = rx.recv().ok();
                    }
                }
                Err(mpsc::RecvTimeoutError::Disconnected) => {}
            }
        }

        let _ = waiter_handle.join();
        let _ = stdin_handle.join();
        if let Ok(st) = stdout_handle.join() {
            stdout_state = st;
        }
        if let Ok(tail) = stderr_handle.join() {
            stderr_tail = tail;
        }
    });

    if timed_out {
        let structured_detail = stdout_state
            .last_structured
            .as_ref()
            .and_then(|(_, d)| d.as_deref());
        let detail = best_detail(
            structured_detail,
            stdout_state.last_plain.as_deref(),
            &stderr_tail,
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

    let status = match wait_res {
        Some(Ok(st)) => st,
        Some(Err(e)) => anyhow::bail!("waiting for resume ready command {prog}: {e}"),
        None => anyhow::bail!("waiting for resume ready command {prog}: waiter stopped"),
    };
    evaluate_ready_exit(prog, status, &stdout_state, &stderr_tail)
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

fn read_tail_bounded<R: Read>(mut reader: R, max_bytes: usize) -> String {
    let mut ring = std::collections::VecDeque::new();
    let mut buf = [0u8; 4096];
    loop {
        match reader.read(&mut buf) {
            Ok(0) => break,
            Ok(n) => {
                for &b in &buf[..n] {
                    if ring.len() == max_bytes {
                        ring.pop_front();
                    }
                    ring.push_back(b);
                }
            }
            Err(_) => break,
        }
    }
    let bytes: Vec<u8> = ring.into_iter().collect();
    String::from_utf8_lossy(&bytes).into_owned()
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
        assert_eq!(
            dry_run_ready_line(&["/bin/true".into()], Duration::ZERO),
            "ready check: would run /bin/true (no timeout)"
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
