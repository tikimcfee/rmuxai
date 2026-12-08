//! Lightweight PTY worker executed inside scratch `g3d-termd` terminals via
//! `load-multiview --pty-worker ...`.
//!
//! Two modes:
//! - `steady`: emits bounded valid VT frames (DEC 2026 + SGR + UTF-8 + CRC32
//!   marker `LD|<idx>|<seq>|<crc8>`), validates incoming tagged input batches
//!   `IN:<viewer>:<seq>:<tag>` for duplicates and out-of-order sequences at the
//!   PTY slave fd, and honors `CMD:QUIET`, `CMD:RESUME`, `CMD:FLUSH`, `CMD:EXIT:<code>`.
//! - `mouse`: enables SGR mouse tracking (`?1000h`, `?1006h`), parses every SGR
//!   press (`\x1b[<b;x;yM`) and release (`\x1b[<b;x;ym`), tracks `held_buttons`,
//!   and atomically persists its balance report so `0` stuck `mouse_grab`s is
//!   verified directly from the PTY slave fd with zero product hooks.

use std::collections::{BTreeMap, BTreeSet};
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};

use anyhow::Context as _;
use serde::{Deserialize, Serialize};

use crate::vt::format_marker;

static TERM_SIGNALED: AtomicBool = AtomicBool::new(false);

extern "C" fn on_term(_sig: libc::c_int) {
    TERM_SIGNALED.store(true, Ordering::SeqCst);
}

fn install_term_handler() {
    // SAFETY: handler only stores to an AtomicBool.
    unsafe {
        let mut sa: libc::sigaction = std::mem::zeroed();
        sa.sa_sigaction = on_term as *const () as libc::sighandler_t;
        libc::sigemptyset(&mut sa.sa_mask);
        libc::sigaction(libc::SIGTERM, &sa, std::ptr::null_mut());
        libc::sigaction(libc::SIGHUP, &sa, std::ptr::null_mut());
    }
}

/// Switches stdin into non-canonical, non-echoing mode so kernel TTY echo never
/// interleaves viewer input into structured output or swallows SGR mouse escapes.
fn set_raw_stdin() {
    // SAFETY: standard POSIX tcgetattr/tcsetattr on STDIN_FILENO.
    unsafe {
        let mut tio: libc::termios = std::mem::zeroed();
        if libc::tcgetattr(libc::STDIN_FILENO, &mut tio) == 0 {
            tio.c_lflag &= !(libc::ICANON | libc::ECHO | libc::ECHOE | libc::ECHOK | libc::ISIG);
            tio.c_iflag &= !(libc::IXON | libc::ICRNL);
            tio.c_cc[libc::VMIN] = 1;
            tio.c_cc[libc::VTIME] = 0;
            let _ = libc::tcsetattr(libc::STDIN_FILENO, libc::TCSANOW, &tio);
        }
    }
}

/// Summary persisted atomically by each `steady` PTY worker.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct SteadyVerifyReport {
    pub term_idx: usize,
    pub frames_emitted: u64,
    pub batches_received: u64,
    pub duplicate_batches: u64,
    pub out_of_order_batches: u64,
    pub last_seq_by_viewer: BTreeMap<String, u64>,
    pub first_anomaly: Option<String>,
}

/// Summary persisted atomically by each `mouse` PTY worker.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct MouseVerifyReport {
    pub term_idx: usize,
    pub presses: u64,
    pub releases: u64,
    pub held_buttons: BTreeSet<u8>,
    pub max_held: usize,
}

fn write_json_atomic<T: Serialize>(path: &Path, val: &T) {
    let tmp = path.with_extension("json.tmp");
    if let Ok(bytes) = serde_json::to_vec(val)
        && std::fs::write(&tmp, bytes).is_ok()
    {
        let _ = std::fs::rename(&tmp, path);
    }
}

pub fn run(mode: &str, term_idx: usize, log_path: &Path, interval_ms: u64) -> anyhow::Result<i32> {
    install_term_handler();
    set_raw_stdin();
    match mode {
        "steady" => run_steady(term_idx, log_path, interval_ms),
        "mouse" => run_mouse(term_idx, log_path),
        other => anyhow::bail!("unknown --pty-worker mode: {other:?}"),
    }
}

fn run_steady(term_idx: usize, log_path: &Path, interval_ms: u64) -> anyhow::Result<i32> {
    let mut report = SteadyVerifyReport {
        term_idx,
        ..Default::default()
    };
    let mut out = io::stdout();
    write!(out, "\x1b[?2026hREADY|{term_idx}\r\n\x1b[?2026l")?;
    out.flush()?;
    write_json_atomic(log_path, &report);

    let mut quiet = false;
    let mut seq = 0u64;
    let mut in_buf = Vec::<u8>::with_capacity(512);
    let mut read_buf = [0u8; 4096];
    let poll_ms = i32::try_from(interval_ms.clamp(20, 5_000)).unwrap_or(120);

    let exit_code = loop {
        if TERM_SIGNALED.load(Ordering::SeqCst) {
            break 0;
        }
        let mut pfd = libc::pollfd {
            fd: libc::STDIN_FILENO,
            events: libc::POLLIN,
            revents: 0,
        };
        let timeout = if quiet { -1 } else { poll_ms };
        // SAFETY: valid pollfd for STDIN_FILENO.
        let rc = unsafe { libc::poll(&mut pfd, 1, timeout) };
        if rc < 0 {
            let err = io::Error::last_os_error();
            if err.kind() == io::ErrorKind::Interrupted {
                continue;
            }
            break 0;
        }
        if rc == 0 {
            // Cadence tick of the simulated workload program (disabled in quiet mode).
            seq += 1;
            report.frames_emitted = seq;
            let color = 32 + ((term_idx as u64 + seq) % 180);
            let marker = format_marker(term_idx, seq);
            if write!(
                out,
                "\x1b[?2026h\x1b[38;5;{color}m{marker}\x1b[0m \u{25cf}\r\n\x1b[?2026l"
            )
            .is_err()
                || out.flush().is_err()
            {
                break 0;
            }
            continue;
        }
        if (pfd.revents & (libc::POLLHUP | libc::POLLERR | libc::POLLNVAL)) != 0
            && (pfd.revents & libc::POLLIN) == 0
        {
            break 0;
        }
        // SAFETY: STDIN_FILENO is readable per poll().
        let n = unsafe {
            libc::read(
                libc::STDIN_FILENO,
                read_buf.as_mut_ptr().cast(),
                read_buf.len(),
            )
        };
        if n <= 0 {
            break 0;
        }
        in_buf.extend_from_slice(&read_buf[..n as usize]);
        // Process complete CR/LF-delimited commands.
        while let Some(pos) = in_buf.iter().position(|&b| b == b'\n' || b == b'\r') {
            let raw_line: Vec<u8> = in_buf.drain(..=pos).collect();
            let line = String::from_utf8_lossy(&raw_line).trim().to_string();
            if line.is_empty() {
                continue;
            }
            if let Some(code) =
                handle_steady_line(&line, &mut report, &mut quiet, &mut seq, log_path, &mut out)
            {
                write_json_atomic(log_path, &report);
                return Ok(code);
            }
        }
        // Cap runaway unterminated garbage so memory stays bounded.
        if in_buf.len() > 8192 {
            in_buf.clear();
        }
    };

    write_json_atomic(log_path, &report);
    Ok(exit_code)
}

fn handle_steady_line(
    line: &str,
    report: &mut SteadyVerifyReport,
    quiet: &mut bool,
    seq_counter: &mut u64,
    log_path: &Path,
    out: &mut impl Write,
) -> Option<i32> {
    if let Some(rest) = line.strip_prefix("IN:") {
        let mut parts = rest.splitn(3, ':');
        if let (Some(viewer), Some(seq_s)) = (parts.next(), parts.next())
            && let Ok(seq) = seq_s.parse::<u64>()
        {
            report.batches_received += 1;
            let entry = report
                .last_seq_by_viewer
                .entry(viewer.to_string())
                .or_insert(0);
            if seq == *entry {
                report.duplicate_batches += 1;
                if report.first_anomaly.is_none() {
                    report.first_anomaly = Some(format!("duplicate seq {seq} from {viewer}"));
                }
            } else if seq < *entry {
                report.out_of_order_batches += 1;
                if report.first_anomaly.is_none() {
                    report.first_anomaly = Some(format!(
                        "out-of-order seq {seq} after {} from {viewer}",
                        *entry
                    ));
                }
            } else {
                *entry = seq;
            }
            write_json_atomic(log_path, report);
            let _ = write!(out, "\x1b[?2026hACK|{viewer}|{seq}\r\n\x1b[?2026l");
            let _ = out.flush();
        }
        return None;
    }
    if line == "CMD:QUIET" {
        *quiet = true;
        write_json_atomic(log_path, report);
        let _ = write!(out, "\x1b[?2026hQUIET_OK\r\n\x1b[?2026l");
        let _ = out.flush();
        return None;
    }
    if line == "CMD:RESUME" {
        *quiet = false;
        let _ = write!(out, "\x1b[?2026hRESUME_OK\r\n\x1b[?2026l");
        let _ = out.flush();
        return None;
    }
    if line == "CMD:FLUSH" {
        write_json_atomic(log_path, report);
        let _ = write!(out, "\x1b[?2026hFLUSH_OK\r\n\x1b[?2026l");
        let _ = out.flush();
        return None;
    }
    if let Some(n_s) = line.strip_prefix("CMD:BURST:") {
        let count = n_s.parse::<u64>().unwrap_or(50).min(500);
        for _ in 0..count {
            *seq_counter += 1;
            report.frames_emitted = *seq_counter;
            let marker = format_marker(report.term_idx, *seq_counter);
            let _ = write!(out, "\x1b[?2026h{marker}\r\n\x1b[?2026l");
        }
        let _ = write!(out, "\x1b[?2026hBURST_OK\r\n\x1b[?2026l");
        let _ = out.flush();
        return None;
    }
    if let Some(code_s) = line.strip_prefix("CMD:EXIT:") {
        let code = code_s.parse::<i32>().unwrap_or(0);
        return Some(code);
    }
    None
}

/// Incremental SGR mouse parser (`\x1b[<btn;col;rowM` press / `...m` release).
#[derive(Default)]
struct SgrMouseParser {
    state: MouseParseState,
    buf: Vec<u8>,
    cmd_buf: String,
}

#[derive(Default, Clone, Copy, PartialEq, Eq)]
enum MouseParseState {
    #[default]
    Idle,
    Esc,
    Csi,
    Sgr,
}

#[derive(Debug, PartialEq, Eq)]
enum MouseAction {
    Press { button: u8, col: u32, row: u32 },
    Release { button: u8, col: u32, row: u32 },
    Command(String),
}

impl SgrMouseParser {
    fn feed(&mut self, bytes: &[u8]) -> Vec<MouseAction> {
        let mut actions = Vec::new();
        for &b in bytes {
            match self.state {
                MouseParseState::Idle => {
                    if b == 0x1b {
                        self.state = MouseParseState::Esc;
                    } else if b == b'\r' || b == b'\n' {
                        let cmd = self.cmd_buf.trim().to_string();
                        self.cmd_buf.clear();
                        if !cmd.is_empty() {
                            actions.push(MouseAction::Command(cmd));
                        }
                    } else if (0x20..0x7f).contains(&b) && self.cmd_buf.len() < 128 {
                        self.cmd_buf.push(b as char);
                    }
                }
                MouseParseState::Esc => {
                    if b == b'[' {
                        self.state = MouseParseState::Csi;
                    } else {
                        self.state = MouseParseState::Idle;
                    }
                }
                MouseParseState::Csi => {
                    if b == b'<' {
                        self.buf.clear();
                        self.state = MouseParseState::Sgr;
                    } else {
                        self.state = MouseParseState::Idle;
                    }
                }
                MouseParseState::Sgr => {
                    if b == b'M' || b == b'm' {
                        if let Ok(s) = std::str::from_utf8(&self.buf) {
                            let mut parts = s.split(';');
                            if let (Some(btn_s), Some(col_s), Some(row_s), None) =
                                (parts.next(), parts.next(), parts.next(), parts.next())
                                && let (Ok(btn), Ok(col), Ok(row)) = (
                                    btn_s.parse::<u32>(),
                                    col_s.parse::<u32>(),
                                    row_s.parse::<u32>(),
                                )
                            {
                                // Ignore wheel (bit 64) and motion-only (bit 32).
                                if (btn & 64) == 0 && (btn & 32) == 0 {
                                    let button = (btn & 0x3) as u8;
                                    if b == b'M' {
                                        actions.push(MouseAction::Press { button, col, row });
                                    } else {
                                        actions.push(MouseAction::Release { button, col, row });
                                    }
                                }
                            }
                        }
                        self.buf.clear();
                        self.state = MouseParseState::Idle;
                    } else if (b.is_ascii_digit() || b == b';') && self.buf.len() < 32 {
                        self.buf.push(b);
                    } else {
                        self.buf.clear();
                        self.state = MouseParseState::Idle;
                    }
                }
            }
        }
        actions
    }
}

fn run_mouse(term_idx: usize, log_path: &Path) -> anyhow::Result<i32> {
    let mut report = MouseVerifyReport {
        term_idx,
        ..Default::default()
    };
    let mut out = io::stdout();
    // Enable normal button tracking (?1000h) + SGR coordinates (?1006h).
    write!(out, "\x1b[?1000h\x1b[?1006hMOUSE_READY|{term_idx}\r\n")?;
    out.flush()?;
    write_json_atomic(log_path, &report);

    let mut parser = SgrMouseParser::default();
    let mut read_buf = [0u8; 4096];

    loop {
        if TERM_SIGNALED.load(Ordering::SeqCst) {
            break;
        }
        let mut pfd = libc::pollfd {
            fd: libc::STDIN_FILENO,
            events: libc::POLLIN,
            revents: 0,
        };
        // SAFETY: valid pollfd on STDIN_FILENO; infinite wait (0% idle CPU).
        let rc = unsafe { libc::poll(&mut pfd, 1, -1) };
        if rc < 0 {
            let err = io::Error::last_os_error();
            if err.kind() == io::ErrorKind::Interrupted {
                continue;
            }
            break;
        }
        if (pfd.revents & (libc::POLLHUP | libc::POLLERR | libc::POLLNVAL)) != 0
            && (pfd.revents & libc::POLLIN) == 0
        {
            break;
        }
        // SAFETY: STDIN_FILENO is readable per poll().
        let n = unsafe {
            libc::read(
                libc::STDIN_FILENO,
                read_buf.as_mut_ptr().cast(),
                read_buf.len(),
            )
        };
        if n <= 0 {
            break;
        }
        for act in parser.feed(&read_buf[..n as usize]) {
            match act {
                MouseAction::Press { button, col, row } => {
                    report.presses += 1;
                    report.held_buttons.insert(button);
                    report.max_held = report.max_held.max(report.held_buttons.len());
                    write_json_atomic(log_path, &report);
                    let _ = write!(
                        out,
                        "MEV|P|{button}|{col}|{row}|H={}\r\n",
                        report.held_buttons.len()
                    );
                    let _ = out.flush();
                }
                MouseAction::Release { button, col, row } => {
                    report.releases += 1;
                    report.held_buttons.remove(&button);
                    write_json_atomic(log_path, &report);
                    let _ = write!(
                        out,
                        "MEV|R|{button}|{col}|{row}|H={}\r\n",
                        report.held_buttons.len()
                    );
                    let _ = out.flush();
                }
                MouseAction::Command(cmd) => {
                    if cmd == "CMD:FLUSH" {
                        write_json_atomic(log_path, &report);
                        let _ = write!(out, "MOUSE_FLUSH|H={}\r\n", report.held_buttons.len());
                        let _ = out.flush();
                    } else if let Some(code_s) = cmd.strip_prefix("CMD:EXIT:") {
                        let code = code_s.parse::<i32>().unwrap_or(0);
                        write_json_atomic(log_path, &report);
                        return Ok(code);
                    }
                }
            }
        }
    }

    write_json_atomic(log_path, &report);
    Ok(0)
}

/// Reads a `steady` worker's persisted report from disk.
pub fn read_steady_report(path: &Path) -> anyhow::Result<SteadyVerifyReport> {
    let bytes = std::fs::read(path).with_context(|| format!("reading {}", path.display()))?;
    serde_json::from_slice(&bytes).with_context(|| format!("parsing {}", path.display()))
}

/// Reads a `mouse` worker's persisted report from disk.
pub fn read_mouse_report(path: &Path) -> anyhow::Result<MouseVerifyReport> {
    let bytes = std::fs::read(path).with_context(|| format!("reading {}", path.display()))?;
    serde_json::from_slice(&bytes).with_context(|| format!("parsing {}", path.display()))
}

/// Helper building the argv to launch a `--pty-worker` inside a scratch terminal.
pub fn worker_argv(
    self_bin: &Path,
    mode: &str,
    term_idx: usize,
    log_path: &Path,
    interval_ms: u64,
) -> Vec<String> {
    vec![
        self_bin.to_string_lossy().into_owned(),
        "--pty-worker".into(),
        "--worker-mode".into(),
        mode.into(),
        "--worker-term-idx".into(),
        term_idx.to_string(),
        "--worker-log".into(),
        log_path.to_string_lossy().into_owned(),
        "--worker-interval-ms".into(),
        interval_ms.to_string(),
    ]
}

/// Resolves the path of the currently running `load-multiview` executable.
pub fn current_binary() -> anyhow::Result<PathBuf> {
    std::env::current_exe().context("resolving current executable path")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sgr_mouse_parser_handles_press_release_motion_and_commands() {
        let mut p = SgrMouseParser::default();
        // Press left at (3,2), motion (btn 32, ignored), release left at (4,2), then CMD:FLUSH
        let input = b"\x1b[<0;3;2M\x1b[<32;4;2M\x1b[<0;4;2mCMD:FLUSH\r\n";
        let acts = p.feed(input);
        assert_eq!(
            acts,
            vec![
                MouseAction::Press {
                    button: 0,
                    col: 3,
                    row: 2,
                },
                MouseAction::Release {
                    button: 0,
                    col: 4,
                    row: 2,
                },
                MouseAction::Command("CMD:FLUSH".into()),
            ]
        );
    }

    #[test]
    fn steady_input_checker_detects_duplicates_and_reorders() {
        let dir = tempfile::tempdir().unwrap();
        let log = dir.path().join("w.json");
        let mut rep = SteadyVerifyReport::default();
        let mut quiet = false;
        let mut seq = 0u64;
        let mut out = Vec::<u8>::new();

        handle_steady_line("IN:v1:1:a", &mut rep, &mut quiet, &mut seq, &log, &mut out);
        handle_steady_line("IN:v1:2:b", &mut rep, &mut quiet, &mut seq, &log, &mut out);
        handle_steady_line(
            "IN:v1:2:dup",
            &mut rep,
            &mut quiet,
            &mut seq,
            &log,
            &mut out,
        );
        handle_steady_line(
            "IN:v1:1:old",
            &mut rep,
            &mut quiet,
            &mut seq,
            &log,
            &mut out,
        );
        handle_steady_line(
            "IN:v1:5:gap",
            &mut rep,
            &mut quiet,
            &mut seq,
            &log,
            &mut out,
        );

        assert_eq!(rep.batches_received, 5);
        assert_eq!(rep.duplicate_batches, 1);
        assert_eq!(rep.out_of_order_batches, 1);
        assert_eq!(rep.last_seq_by_viewer.get("v1"), Some(&5));
    }
}
