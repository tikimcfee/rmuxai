//! Capturing a job's live stdout and stderr to `<data dir>/jobs/<id>/output.log`
//! while forwarding both streams unchanged to the caller, and reading back a
//! bounded tail for `agent run --show` (friction #99).
//!
//! A single `poll(2)` tee thread multiplexes the child's non-blocking stdout
//! and stderr pipes together with an internal exit-notification pipe. Each
//! chunk is logged to `output.log` *before* forwarding to the caller so a slow
//! or stalled caller cannot lose the log's tail. Once `waitpid` reaps the main
//! job process, `OutputTee::finish` wakes the tee thread, which drains all
//! bytes already buffered in both pipes until `EOF` or `EAGAIN` (and finishes
//! any in-flight forward to the caller) with zero timers or grace periods.
//! Output written later by a detached background grandchild is out of scope
//! once the main job exits.

use std::collections::VecDeque;
use std::fs::{File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd};
use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
use std::process::{ChildStderr, ChildStdout};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread::{self, JoinHandle};

use anyhow::{Context, Result};

use agent_base::gostd::filepath;
use agent_base::util::write_file_atomic;

use super::script::job_dir;

/// File name of a job's combined stdout+stderr log inside `<data dir>/jobs/<id>`.
pub const OUTPUT_LOG_FILE: &str = "output.log";

/// Maximum size streamed verbatim to `output.log` (4 MiB). Larger jobs keep a
/// bounded head + tail so failing lines at the end are preserved without
/// filling disk.
pub const MAX_OUTPUT_LOG_BYTES: usize = 4 * 1024 * 1024;

/// Head bytes preserved when a job's output exceeds [`MAX_OUTPUT_LOG_BYTES`].
pub const OUTPUT_HEAD_KEEP_BYTES: usize = 64 * 1024;

/// Tail bytes preserved when a job's output exceeds [`MAX_OUTPUT_LOG_BYTES`].
pub const OUTPUT_TAIL_KEEP_BYTES: usize = 2 * 1024 * 1024;

/// Default maximum lines shown inline by `agent run --show`.
pub const SHOW_DEFAULT_MAX_LINES: usize = 100;

/// Default maximum bytes read for inline `agent run --show`.
pub const SHOW_DEFAULT_MAX_BYTES: usize = 16 * 1024;

/// Path to a job's captured output log: `<data dir>/jobs/<id>/output.log`.
pub fn job_output_log(data_dir: &str, id: i64) -> String {
    filepath::join(&[job_dir(data_dir, id).as_str(), OUTPUT_LOG_FILE])
}

/// Tail of a job's captured output log, for `agent run --show`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct JobOutput {
    pub path: String,
    pub total_bytes: u64,
    pub text: String,
    pub truncated_for_display: bool,
    pub shown_lines: usize,
}

/// Reads the tail of job `id`'s `output.log` (at most `max_lines` lines and
/// `max_bytes` bytes from the end of the file). Returns `Ok(None)` when the job
/// has no `output.log` (e.g. a pre-change job or a job that never started).
pub fn read_job_output_tail(
    data_dir: &str,
    id: i64,
    max_lines: usize,
    max_bytes: usize,
) -> Result<Option<JobOutput>> {
    let path = job_output_log(data_dir, id);
    let mut f = match File::open(&path) {
        Ok(f) => f,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(e).with_context(|| format!("opening job output log {path}")),
    };
    let meta = f
        .metadata()
        .with_context(|| format!("stating job output log {path}"))?;
    if !meta.is_file() {
        anyhow::bail!("job output log {path} is not a regular file");
    }
    let total_bytes = meta.len();
    if total_bytes == 0 || max_bytes == 0 || max_lines == 0 {
        return Ok(Some(JobOutput {
            path,
            total_bytes,
            text: String::new(),
            truncated_for_display: total_bytes > 0,
            shown_lines: 0,
        }));
    }

    let start = total_bytes.saturating_sub(max_bytes as u64);
    // When seeking mid-file, read 1 byte before `start` so we know whether
    // `start` already landed on a line boundary (avoids dropping a full line).
    let (prev_is_newline, raw) = if start > 0 {
        f.seek(SeekFrom::Start(start - 1))
            .with_context(|| format!("seeking job output log {path}"))?;
        let mut buf = Vec::new();
        f.take((max_bytes as u64).saturating_add(1))
            .read_to_end(&mut buf)
            .with_context(|| format!("reading job output log {path}"))?;
        if buf.is_empty() {
            (true, buf)
        } else {
            let prev = buf[0] == b'\n';
            (prev, buf[1..].to_vec())
        }
    } else {
        let mut buf = Vec::new();
        f.take(max_bytes as u64)
            .read_to_end(&mut buf)
            .with_context(|| format!("reading job output log {path}"))?;
        (true, buf)
    };

    let mut truncated = start > 0;
    let mut slice: &[u8] = &raw;
    if start > 0 && !prev_is_newline {
        // Skip any partial leading UTF-8 codepoint after mid-file seek.
        while let Some(&b) = slice.first() {
            if (b & 0b1100_0000) != 0b1000_0000 {
                break;
            }
            slice = &slice[1..];
        }
    }
    let decoded = String::from_utf8_lossy(slice);
    let mut view = decoded.as_ref();
    if start > 0
        && !prev_is_newline
        && let Some((_, rest)) = view.split_once('\n')
        && !rest.is_empty()
    {
        view = rest;
    }

    let lines: Vec<&str> = view.lines().collect();
    let (text, shown_lines) = if lines.len() > max_lines {
        truncated = true;
        let tail = &lines[lines.len() - max_lines..];
        let mut s = tail.join("\n");
        if view.ends_with('\n') {
            s.push('\n');
        }
        (s, tail.len())
    } else {
        (view.to_string(), lines.len())
    };

    Ok(Some(JobOutput {
        path,
        total_bytes,
        text,
        truncated_for_display: truncated,
        shown_lines,
    }))
}

/// Sink writing combined stdout+stderr to `output.log` with a size cap that
/// keeps both the start and the end of huge outputs.
struct LogSink {
    path: String,
    file: Option<File>,
    max_bytes: usize,
    head_keep: usize,
    tail_keep: usize,
    written: usize,
    total_bytes: u64,
    truncated: bool,
    tail_ring: VecDeque<u8>,
    warned: bool,
}

impl LogSink {
    fn open(path: String) -> Self {
        Self::open_with_limits(
            path,
            MAX_OUTPUT_LOG_BYTES,
            OUTPUT_HEAD_KEEP_BYTES,
            OUTPUT_TAIL_KEEP_BYTES,
        )
    }

    fn open_with_limits(
        path: String,
        max_bytes: usize,
        head_keep: usize,
        tail_keep: usize,
    ) -> Self {
        debug_assert!(
            max_bytes >= head_keep.saturating_add(tail_keep),
            "max_bytes ({max_bytes}) must be >= head_keep ({head_keep}) + tail_keep ({tail_keep})"
        );
        let file = OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .mode(0o600)
            .open(&path)
            .inspect(|_| {
                let _ = std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600));
            });
        let (file, warned) = match file {
            Ok(f) => (Some(f), false),
            Err(e) => {
                write_stderr_best_effort(&format!(
                    "agent run: warning: could not open output log {path}: {e}\n"
                ));
                (None, true)
            }
        };
        Self {
            path,
            file,
            max_bytes,
            head_keep,
            tail_keep,
            written: 0,
            total_bytes: 0,
            truncated: false,
            tail_ring: VecDeque::new(),
            warned,
        }
    }

    fn append(&mut self, chunk: &[u8]) {
        if chunk.is_empty() {
            return;
        }
        self.total_bytes = self.total_bytes.saturating_add(chunk.len() as u64);
        if !self.truncated {
            if self.written.saturating_add(chunk.len()) <= self.max_bytes {
                if let Some(ref mut f) = self.file
                    && let Err(e) = f.write_all(chunk).and_then(|_| f.flush())
                    && !self.warned
                {
                    self.warned = true;
                    write_stderr_best_effort(&format!(
                        "agent run: warning: writing output log {}: {e}\n",
                        self.path
                    ));
                }
                self.written += chunk.len();
                return;
            }
            // Transition to truncated mode: seed the tail ring from the end of
            // what was already written to disk so nothing just before the
            // threshold is lost.
            self.truncated = true;
            if let Some(ref mut f) = self.file {
                let _ = f.flush();
            }
            self.seed_tail_from_disk();
        }
        self.push_tail(chunk);
    }

    fn seed_tail_from_disk(&mut self) {
        if self.tail_keep == 0 {
            return;
        }
        let Ok(mut f) = File::open(&self.path) else {
            return;
        };
        let Ok(meta) = f.metadata() else {
            return;
        };
        let len = meta.len();
        let start = len.saturating_sub(self.tail_keep as u64);
        if f.seek(SeekFrom::Start(start)).is_err() {
            return;
        }
        let mut buf = Vec::with_capacity((len - start) as usize);
        if f.read_to_end(&mut buf).is_ok() {
            self.tail_ring.reserve(self.tail_keep);
            self.tail_ring.extend(buf);
        }
    }

    fn push_tail(&mut self, chunk: &[u8]) {
        if self.tail_keep == 0 {
            return;
        }
        if chunk.len() >= self.tail_keep {
            self.tail_ring.clear();
            self.tail_ring
                .extend(&chunk[chunk.len() - self.tail_keep..]);
            return;
        }
        let overflow = self
            .tail_ring
            .len()
            .saturating_add(chunk.len())
            .saturating_sub(self.tail_keep);
        if overflow > 0 {
            self.tail_ring.drain(..overflow);
        }
        self.tail_ring.extend(chunk);
    }

    fn finalize(&mut self) {
        if !self.truncated {
            if let Some(ref mut f) = self.file {
                let _ = f.flush();
            }
            return;
        }
        // Release the write handle before atomic replacement.
        self.file = None;

        let head_raw = File::open(&self.path)
            .and_then(|f| {
                let mut buf = Vec::new();
                f.take(self.head_keep as u64).read_to_end(&mut buf)?;
                Ok(buf)
            })
            .unwrap_or_default();
        let head = trim_head_clean(&head_raw);

        let tail_slice = self.tail_ring.make_contiguous();
        let tail = trim_tail_clean(tail_slice);

        let kept = (head.len() + tail.len()) as u64;
        let omitted = self.total_bytes.saturating_sub(kept);
        let banner = format!(
            "\n... [agent run: output truncated; omitted {omitted} bytes of {} total; kept first {} and last {} bytes] ...\n",
            self.total_bytes,
            head.len(),
            tail.len()
        );

        let mut combined = Vec::with_capacity(head.len() + banner.len() + tail.len());
        combined.extend_from_slice(head);
        combined.extend_from_slice(banner.as_bytes());
        combined.extend_from_slice(tail);

        if let Err(e) = write_file_atomic(&self.path, &combined, 0o600)
            && !self.warned
        {
            self.warned = true;
            write_stderr_best_effort(&format!(
                "agent run: warning: finalizing truncated output log {}: {e:#}\n",
                self.path
            ));
        }
    }
}

/// Trims `head` to a clean UTF-8 boundary, preferring a newline near the end.
fn trim_head_clean(raw: &[u8]) -> &[u8] {
    let end = utf8_floor_boundary(raw);
    let valid = &raw[..end];
    if let Some(pos) = valid.iter().rposition(|&b| b == b'\n')
        && pos >= valid.len() / 2
    {
        return &valid[..=pos];
    }
    valid
}

/// Trims `tail` forward past any partial leading UTF-8 codepoint and partial
/// first line (when a newline appears in the first half).
fn trim_tail_clean(raw: &[u8]) -> &[u8] {
    let mut start = 0;
    while start < raw.len() && (raw[start] & 0b1100_0000) == 0b1000_0000 {
        start += 1;
    }
    let valid = &raw[start..];
    if let Some(pos) = valid.iter().position(|&b| b == b'\n')
        && pos < valid.len() / 2
        && pos + 1 < valid.len()
    {
        return &valid[pos + 1..];
    }
    valid
}

/// Largest prefix length of `bytes` that does not split a multi-byte UTF-8
/// sequence at the end.
fn utf8_floor_boundary(bytes: &[u8]) -> usize {
    if bytes.is_empty() {
        return 0;
    }
    let lookback = bytes.len().min(4);
    let tail = &bytes[bytes.len() - lookback..];
    match std::str::from_utf8(tail) {
        Ok(_) => bytes.len(),
        Err(e) => {
            if e.error_len().is_none() {
                bytes.len() - lookback + e.valid_up_to()
            } else {
                bytes.len()
            }
        }
    }
}

fn set_nonblocking(fd: RawFd) {
    // SAFETY: fcntl on an owned fd.
    unsafe {
        let flags = libc::fcntl(fd, libc::F_GETFL);
        if flags >= 0 {
            let _ = libc::fcntl(fd, libc::F_SETFL, flags | libc::O_NONBLOCK);
        }
    }
}

fn set_cloexec(fd: RawFd) {
    // SAFETY: fcntl on an owned fd.
    unsafe {
        let flags = libc::fcntl(fd, libc::F_GETFD);
        if flags >= 0 {
            let _ = libc::fcntl(fd, libc::F_SETFD, flags | libc::FD_CLOEXEC);
        }
    }
}

fn make_wake_pipe() -> std::io::Result<(OwnedFd, OwnedFd)> {
    let mut fds = [0 as RawFd; 2];
    // SAFETY: pipe writes two new fds into our array.
    if unsafe { libc::pipe(fds.as_mut_ptr()) } != 0 {
        return Err(std::io::Error::last_os_error());
    }
    // SAFETY: both fds were just created by pipe(2).
    let rx = unsafe { OwnedFd::from_raw_fd(fds[0]) };
    let tx = unsafe { OwnedFd::from_raw_fd(fds[1]) };
    set_cloexec(rx.as_raw_fd());
    set_cloexec(tx.as_raw_fd());
    set_nonblocking(rx.as_raw_fd());
    set_nonblocking(tx.as_raw_fd());
    Ok((rx, tx))
}

fn is_pipe_fd(fd: RawFd) -> bool {
    // SAFETY: `fstat` on an open file descriptor.
    let mut st: libc::stat = unsafe { std::mem::zeroed() };
    unsafe { libc::fstat(fd, &mut st) == 0 && (st.st_mode & libc::S_IFMT) == libc::S_IFIFO }
}

/// Chunk bound per `write(2)` after `POLLOUT`: POSIX guarantees a write of at
/// most `PIPE_BUF` bytes (4096 on Linux, 512 on macOS) to a `POLLOUT`-ready
/// pipe will not block, without mutating `O_NONBLOCK` on an inherited
/// descriptor. Non-pipe destinations (TTYs, regular files) keep 4096.
fn write_chunk_max(fd: RawFd) -> usize {
    if is_pipe_fd(fd) { libc::PIPE_BUF } else { 4096 }
}

/// Best-effort write to `STDERR_FILENO` that never panics on write errors,
/// never mutates `O_NONBLOCK` on inherited stdio, and drops the message rather
/// than blocking if stderr is a full pipe.
pub(crate) fn write_stderr_best_effort(msg: &str) {
    write_fd_best_effort(libc::STDERR_FILENO, msg.as_bytes());
}

fn write_fd_best_effort(fd: RawFd, bytes: &[u8]) {
    if bytes.is_empty() {
        return;
    }
    let pipe = is_pipe_fd(fd);
    let max_chunk = if pipe { libc::PIPE_BUF } else { bytes.len() };
    let mut off = 0usize;
    while off < bytes.len() {
        if pipe {
            let mut pfd = libc::pollfd {
                fd,
                events: libc::POLLOUT,
                revents: 0,
            };
            // SAFETY: 0-timeout poll on open `fd`; never blocks.
            let rc = unsafe { libc::poll(&mut pfd, 1, 0) };
            if rc <= 0
                || (pfd.revents & (libc::POLLERR | libc::POLLHUP | libc::POLLNVAL)) != 0
                || (pfd.revents & libc::POLLOUT) == 0
            {
                return;
            }
        }
        let end = (off + max_chunk).min(bytes.len());
        let slice = &bytes[off..end];
        // SAFETY: for pipes, `POLLOUT` just confirmed >= PIPE_BUF space and
        // `slice.len() <= PIPE_BUF` so `write` will not block.
        let n = unsafe { libc::write(fd, slice.as_ptr().cast(), slice.len()) };
        if n > 0 {
            off += n as usize;
        } else if n < 0 {
            if std::io::Error::last_os_error().kind() == std::io::ErrorKind::Interrupted {
                continue;
            }
            return;
        } else {
            return;
        }
    }
}

/// Cloneable handle that lets `wait_for_job`'s signal handler abandon caller
/// forwarding on SIGTERM/SIGHUP so a stalled caller cannot keep a stopped
/// runner from exiting (r15 R1).
#[derive(Clone)]
pub(crate) struct StopForwardHandle {
    stop_tx: Arc<OwnedFd>,
}

impl StopForwardHandle {
    pub(crate) fn abandon_forwarding(&self) {
        let b = [1u8];
        // SAFETY: non-blocking 1-byte write to owned wake pipe.
        unsafe {
            let _ = libc::write(self.stop_tx.as_raw_fd(), b.as_ptr().cast(), b.len());
        }
    }
}

/// Tees a spawned child's stdout and stderr live to the caller's stdout/stderr
/// while recording combined output into `<data dir>/jobs/<id>/output.log`.
pub(crate) struct OutputTee {
    log_path: String,
    wake_tx: Option<OwnedFd>,
    stop_tx: Option<Arc<OwnedFd>>,
    discard: Arc<AtomicBool>,
    thread: Option<JoinHandle<()>>,
}

impl OutputTee {
    pub(crate) fn spawn(
        log_path: String,
        stdout: Option<ChildStdout>,
        stderr: Option<ChildStderr>,
    ) -> Self {
        let discard = Arc::new(AtomicBool::new(false));
        let (wake_rx, wake_tx) = match make_wake_pipe() {
            Ok(p) => p,
            Err(e) => {
                write_stderr_best_effort(&format!(
                    "agent run: warning: could not create output tee wake pipe: {e}\n"
                ));
                return Self {
                    log_path,
                    wake_tx: None,
                    stop_tx: None,
                    discard,
                    thread: None,
                };
            }
        };
        let (stop_rx, stop_tx) = match make_wake_pipe() {
            Ok(p) => p,
            Err(e) => {
                write_stderr_best_effort(&format!(
                    "agent run: warning: could not create output tee stop pipe: {e}\n"
                ));
                return Self {
                    log_path,
                    wake_tx: None,
                    stop_tx: None,
                    discard,
                    thread: None,
                };
            }
        };
        if let Some(ref out) = stdout {
            set_nonblocking(out.as_raw_fd());
        }
        if let Some(ref err) = stderr {
            set_nonblocking(err.as_raw_fd());
        }
        let discard_bg = Arc::clone(&discard);
        let path_bg = log_path.clone();
        let thread = match thread::Builder::new()
            .name("job-output-tee".into())
            .spawn(move || run_tee_loop(path_bg, stdout, stderr, wake_rx, stop_rx, discard_bg))
        {
            Ok(h) => Some(h),
            Err(e) => {
                write_stderr_best_effort(&format!(
                    "agent run: warning: could not spawn output tee thread: {e}\n"
                ));
                None
            }
        };
        Self {
            log_path,
            wake_tx: Some(wake_tx),
            stop_tx: Some(Arc::new(stop_tx)),
            discard,
            thread,
        }
    }

    pub(crate) fn stop_handle(&self) -> Option<StopForwardHandle> {
        self.stop_tx.as_ref().map(|tx| StopForwardHandle {
            stop_tx: Arc::clone(tx),
        })
    }

    /// Signals that the main job process has exited and waits for the tee
    /// thread to drain all remaining buffered pipe data and finalize `output.log`.
    pub(crate) fn finish(mut self) {
        self.signal_and_join();
    }

    /// Used when an attempted run never started the script (e.g. systemd-run
    /// `NoScope` fallback): drains any buffered error output and removes
    /// `output.log` on the calling thread after the tee thread exits (so a
    /// fast-exiting child cannot race ahead and leave the file behind).
    pub(crate) fn discard(mut self) {
        if let Some(h) = self.stop_handle() {
            h.abandon_forwarding();
        }
        self.discard.store(true, Ordering::Release);
        self.signal_and_join();
        let _ = std::fs::remove_file(&self.log_path);
    }

    fn signal_and_join(&mut self) {
        if let Some(tx) = self.wake_tx.take() {
            let b = [1u8];
            // SAFETY: non-blocking write of 1 byte to our owned wake pipe.
            unsafe {
                let _ = libc::write(tx.as_raw_fd(), b.as_ptr().cast(), b.len());
            }
            // Dropping `tx` also closes the write end (POLLHUP) as a second wake.
        }
        if let Some(handle) = self.thread.take() {
            let _ = handle.join();
        }
    }
}

impl Drop for OutputTee {
    fn drop(&mut self) {
        self.signal_and_join();
    }
}

#[derive(Clone, Copy)]
enum StreamDest {
    Stdout,
    Stderr,
}

fn forward_chunk(dest: StreamDest, chunk: &[u8], forward_open: &mut bool, stop_rx: RawFd) {
    let dest_fd = match dest {
        StreamDest::Stdout => libc::STDOUT_FILENO,
        StreamDest::Stderr => libc::STDERR_FILENO,
    };
    forward_chunk_to_fd(dest_fd, chunk, forward_open, stop_rx);
}

fn forward_chunk_to_fd(dest_fd: RawFd, chunk: &[u8], forward_open: &mut bool, stop_rx: RawFd) {
    forward_chunk_to_fd_with_hook(dest_fd, chunk, forward_open, stop_rx, |_| {});
}

fn forward_chunk_to_fd_with_hook(
    dest_fd: RawFd,
    chunk: &[u8],
    forward_open: &mut bool,
    stop_rx: RawFd,
    mut on_before_poll: impl FnMut(usize),
) {
    if !*forward_open || chunk.is_empty() {
        return;
    }
    let chunk_max = write_chunk_max(dest_fd);
    let mut off = 0usize;
    while off < chunk.len() {
        on_before_poll(off);
        let mut fds = [
            libc::pollfd {
                fd: dest_fd,
                events: libc::POLLOUT,
                revents: 0,
            },
            libc::pollfd {
                fd: stop_rx,
                events: libc::POLLIN,
                revents: 0,
            },
        ];
        // SAFETY: both fds are open (destination fd + owned stop pipe).
        let r = unsafe { libc::poll(fds.as_mut_ptr(), 2, -1) };
        if r < 0 {
            let e = std::io::Error::last_os_error();
            if e.kind() == std::io::ErrorKind::Interrupted {
                continue;
            }
            *forward_open = false;
            return;
        }
        if (fds[1].revents & (libc::POLLIN | libc::POLLHUP | libc::POLLERR)) != 0 {
            // Stop requested (SIGTERM/SIGHUP): abandon forwarding immediately
            // so a stalled caller cannot keep the runner alive.
            *forward_open = false;
            return;
        }
        if (fds[0].revents & (libc::POLLERR | libc::POLLHUP | libc::POLLNVAL)) != 0 {
            *forward_open = false;
            return;
        }
        if (fds[0].revents & libc::POLLOUT) == 0 {
            continue;
        }
        let end = (off + chunk_max).min(chunk.len());
        let slice = &chunk[off..end];
        // SAFETY: for pipes, `POLLOUT` guarantees >= PIPE_BUF free space and
        // `slice.len() <= PIPE_BUF`, so `write` never blocks past `stop_rx`
        // without changing `O_NONBLOCK` on inherited stdio.
        let n = unsafe { libc::write(dest_fd, slice.as_ptr().cast(), slice.len()) };
        if n > 0 {
            off += n as usize;
        } else if n < 0 {
            let e = std::io::Error::last_os_error();
            match e.kind() {
                std::io::ErrorKind::Interrupted | std::io::ErrorKind::WouldBlock => continue,
                _ => {
                    // Caller closed its pipe (BrokenPipe) or fd error; keep
                    // draining child output into output.log without failing the job.
                    *forward_open = false;
                    return;
                }
            }
        } else {
            *forward_open = false;
            return;
        }
    }
}

fn drain_stream<R: Read>(
    stream: &mut Option<R>,
    dest: StreamDest,
    sink: &mut LogSink,
    forward_open: &mut bool,
    child_exited: bool,
    stop_rx: RawFd,
) {
    let mut buf = [0u8; 8192];
    loop {
        let Some(reader) = stream.as_mut() else {
            return;
        };
        match reader.read(&mut buf) {
            Ok(0) => {
                *stream = None;
                return;
            }
            Ok(n) => {
                let chunk = &buf[..n];
                // Log BEFORE forwarding so a slow/stalled caller never causes
                // output.log to drop the job's tail.
                sink.append(chunk);
                forward_chunk(dest, chunk, forward_open, stop_rx);
            }
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                if child_exited {
                    // Main job already exited and no more bytes are buffered in
                    // the kernel pipe (e.g. a detached background grandchild
                    // still holds the write end): stop waiting on this pipe.
                    *stream = None;
                }
                return;
            }
            Err(_) => {
                *stream = None;
                return;
            }
        }
    }
}

fn run_tee_loop(
    log_path: String,
    mut stdout: Option<ChildStdout>,
    mut stderr: Option<ChildStderr>,
    wake_rx: OwnedFd,
    stop_rx: OwnedFd,
    discard: Arc<AtomicBool>,
) {
    let mut sink = LogSink::open(log_path);
    let mut stdout_open = true;
    let mut stderr_open = true;
    let mut child_exited = false;
    let stop_fd = stop_rx.as_raw_fd();

    while stdout.is_some() || stderr.is_some() {
        let mut fds = [libc::pollfd {
            fd: -1,
            events: 0,
            revents: 0,
        }; 3];
        let mut count = 0usize;
        let out_idx = stdout.as_ref().map(|s| {
            let idx = count;
            fds[idx] = libc::pollfd {
                fd: s.as_raw_fd(),
                events: libc::POLLIN,
                revents: 0,
            };
            count += 1;
            idx
        });
        let err_idx = stderr.as_ref().map(|s| {
            let idx = count;
            fds[idx] = libc::pollfd {
                fd: s.as_raw_fd(),
                events: libc::POLLIN,
                revents: 0,
            };
            count += 1;
            idx
        });
        let wake_idx = if !child_exited {
            let idx = count;
            fds[idx] = libc::pollfd {
                fd: wake_rx.as_raw_fd(),
                events: libc::POLLIN,
                revents: 0,
            };
            count += 1;
            Some(idx)
        } else {
            None
        };

        let timeout = if child_exited { 0 } else { -1 };
        // SAFETY: `fds[..count]` holds valid open fds owned by this function.
        let r = unsafe { libc::poll(fds.as_mut_ptr(), count as libc::nfds_t, timeout) };
        if r < 0 {
            let e = std::io::Error::last_os_error();
            if e.kind() == std::io::ErrorKind::Interrupted {
                continue;
            }
            break;
        }
        if let Some(idx) = wake_idx
            && (fds[idx].revents & (libc::POLLIN | libc::POLLHUP | libc::POLLERR)) != 0
        {
            child_exited = true;
            let mut drain = [0u8; 32];
            // SAFETY: non-blocking drain of owned wake pipe.
            unsafe {
                let _ = libc::read(wake_rx.as_raw_fd(), drain.as_mut_ptr().cast(), drain.len());
            }
        }
        if r == 0 && child_exited {
            // Non-blocking poll found nothing left in either pipe after child exit.
            break;
        }
        if let Some(idx) = out_idx
            && (fds[idx].revents != 0 || child_exited)
        {
            drain_stream(
                &mut stdout,
                StreamDest::Stdout,
                &mut sink,
                &mut stdout_open,
                child_exited,
                stop_fd,
            );
        }
        if let Some(idx) = err_idx
            && (fds[idx].revents != 0 || child_exited)
        {
            drain_stream(
                &mut stderr,
                StreamDest::Stderr,
                &mut sink,
                &mut stderr_open,
                child_exited,
                stop_fd,
            );
        }
    }

    if discard.load(Ordering::Acquire) {
        sink.file = None;
        let _ = std::fs::remove_file(&sink.path);
    } else {
        sink.finalize();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn log_sink_streams_small_output_losslessly() {
        let dir = tempfile::Builder::new()
            .prefix("job-out-small-")
            .tempdir()
            .unwrap();
        let path = dir.path().join("output.log").to_string_lossy().into_owned();
        let mut sink = LogSink::open_with_limits(path.clone(), 1024, 128, 256);
        sink.append(b"line 1\n");
        sink.append(b"line 2\n");
        sink.finalize();
        assert_eq!(std::fs::read_to_string(&path).unwrap(), "line 1\nline 2\n");
        let mode = std::fs::metadata(&path).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o600);
    }

    #[test]
    fn log_sink_truncates_large_output_keeping_head_and_failing_tail() {
        let dir = tempfile::Builder::new()
            .prefix("job-out-big-")
            .tempdir()
            .unwrap();
        let path = dir.path().join("output.log").to_string_lossy().into_owned();
        let mut sink = LogSink::open_with_limits(path.clone(), 300, 80, 140);
        sink.append(b"START: header line\n");
        for i in 0..40 {
            sink.append(format!("middle noise line {i:02}\n").as_bytes());
        }
        sink.append(b"FAILED: test_flaky_case asserted false\n");
        sink.finalize();

        let saved = std::fs::read_to_string(&path).unwrap();
        assert!(
            saved.starts_with("START: header line\n"),
            "saved =\n{saved}"
        );
        assert!(
            saved.contains("output truncated; omitted "),
            "saved =\n{saved}"
        );
        assert!(
            saved.ends_with("FAILED: test_flaky_case asserted false\n"),
            "saved =\n{saved}"
        );
        let mode = std::fs::metadata(&path).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o600);
    }

    #[test]
    fn read_job_output_tail_respects_lines_bytes_and_missing_file() {
        let dir = tempfile::Builder::new()
            .prefix("job-out-tail-")
            .tempdir()
            .unwrap();
        let data_dir = dir.path().to_string_lossy().into_owned();

        // Missing log (legacy job) returns Ok(None).
        assert_eq!(read_job_output_tail(&data_dir, 99, 10, 1024).unwrap(), None);

        // Empty log returns Some with 0 bytes.
        let job_d = job_dir(&data_dir, 1);
        std::fs::create_dir_all(&job_d).unwrap();
        std::fs::write(job_output_log(&data_dir, 1), b"").unwrap();
        let empty = read_job_output_tail(&data_dir, 1, 10, 1024)
            .unwrap()
            .unwrap();
        assert_eq!(empty.total_bytes, 0);
        assert!(!empty.truncated_for_display);
        assert!(empty.text.is_empty());

        // Multi-line log trimmed by max_lines.
        let mut content = String::new();
        for i in 1..=25 {
            content.push_str(&format!("line {i:02}\n"));
        }
        std::fs::write(job_output_log(&data_dir, 1), &content).unwrap();
        let by_lines = read_job_output_tail(&data_dir, 1, 5, 10_000)
            .unwrap()
            .unwrap();
        assert!(by_lines.truncated_for_display);
        assert_eq!(by_lines.shown_lines, 5);
        assert_eq!(
            by_lines.text,
            "line 21\nline 22\nline 23\nline 24\nline 25\n"
        );

        // Trimmed by max_bytes lands on clean line boundary (and exact line
        // boundary keeps the line rather than dropping it, N1).
        let by_bytes = read_job_output_tail(&data_dir, 1, 100, 30)
            .unwrap()
            .unwrap();
        assert!(by_bytes.truncated_for_display);
        assert!(
            by_bytes.text.ends_with("line 25\n"),
            "got {:?}",
            by_bytes.text
        );
        assert!(
            by_bytes.text.starts_with("line "),
            "must start on clean line boundary, got {:?}",
            by_bytes.text
        );
        // Exact boundary: each line is 8 bytes ("line XX\n"), so 24 bytes = last 3 lines.
        let exact = read_job_output_tail(&data_dir, 1, 100, 24)
            .unwrap()
            .unwrap();
        assert!(exact.truncated_for_display);
        assert_eq!(exact.text, "line 23\nline 24\nline 25\n");
    }

    #[test]
    fn forward_chunk_abandons_promptly_on_partially_full_pipe_without_blocking() {
        // Regression (t189): when a destination pipe has fewer free bytes than
        // a 4096-byte chunk (e.g. macOS PIPE_BUF=512 where POLLOUT fires with
        // 512..4095 bytes free), capping pipe writes at PIPE_BUF after POLLOUT
        // must never block past `stop_tx.abandon_forwarding()` and must never
        // mutate `O_NONBLOCK` on the destination pipe (zero busy-loops/sleeps).
        let mut pipe_fds = [0 as RawFd; 2];
        // SAFETY: valid 2-element fd array for pipe(2).
        assert_eq!(unsafe { libc::pipe(pipe_fds.as_mut_ptr()) }, 0);
        // SAFETY: freshly created owned pipe fds.
        let rd = unsafe { OwnedFd::from_raw_fd(pipe_fds[0]) };
        let wr = unsafe { OwnedFd::from_raw_fd(pipe_fds[1]) };
        let orig_flags = unsafe { libc::fcntl(wr.as_raw_fd(), libc::F_GETFL) };
        assert!(orig_flags >= 0 && (orig_flags & libc::O_NONBLOCK) == 0);

        // Fill the pipe temporarily with O_NONBLOCK, then restore blocking
        // mode before calling `forward_chunk_to_fd_with_hook`.
        set_nonblocking(wr.as_raw_fd());
        let filler = [b'a'; 4096];
        loop {
            let n = unsafe { libc::write(wr.as_raw_fd(), filler.as_ptr().cast(), filler.len()) };
            if n <= 0 {
                break;
            }
        }
        assert_eq!(
            unsafe { libc::fcntl(wr.as_raw_fd(), libc::F_SETFL, orig_flags) },
            0
        );

        let partial_free = libc::PIPE_BUF + 100;
        let mut drained = vec![0u8; partial_free];
        let mut got = 0usize;
        while got < partial_free {
            let n = unsafe {
                libc::read(
                    rd.as_raw_fd(),
                    drained[got..].as_mut_ptr().cast(),
                    partial_free - got,
                )
            };
            assert!(n > 0, "expected buffered bytes to drain");
            got += n as usize;
        }

        let (stop_rx, stop_tx) = make_wake_pipe().unwrap();
        let stop_handle = StopForwardHandle {
            stop_tx: Arc::new(stop_tx),
        };
        let wr_fd = wr.as_raw_fd();
        let (parked_tx, parked_rx) = std::sync::mpsc::channel::<usize>();
        let chunk = vec![b'z'; libc::PIPE_BUF * 4 + 4096];
        let th = thread::spawn(move || {
            let mut open = true;
            let mut signalled = false;
            forward_chunk_to_fd_with_hook(wr_fd, &chunk, &mut open, stop_rx.as_raw_fd(), |off| {
                if !signalled && off > 0 {
                    let mut pfd = libc::pollfd {
                        fd: wr_fd,
                        events: libc::POLLOUT,
                        revents: 0,
                    };
                    // SAFETY: 0-timeout probe of the test pipe right before
                    // entering blocking poll.
                    if unsafe { libc::poll(&mut pfd, 1, 0) } == 0 {
                        signalled = true;
                        let _ = parked_tx.send(off);
                    }
                }
            });
            open
        });

        let written_before_park = parked_rx
            .recv_timeout(std::time::Duration::from_secs(5))
            .expect("forward_chunk_to_fd must saturate pipe and park in poll");
        assert!(written_before_park >= libc::PIPE_BUF);

        // Blocking flags on `wr` must never be altered while forwarding runs.
        let live_flags = unsafe { libc::fcntl(wr.as_raw_fd(), libc::F_GETFL) };
        assert_eq!(live_flags & libc::O_NONBLOCK, 0);

        let started = std::time::Instant::now();
        stop_handle.abandon_forwarding();
        let open = th.join().unwrap();
        assert!(!open, "forwarding must close once stop_rx fires");
        assert!(
            started.elapsed() < std::time::Duration::from_secs(2),
            "forward_chunk_to_fd hung after abandon_forwarding: {:?}",
            started.elapsed()
        );

        let after_flags = unsafe { libc::fcntl(wr.as_raw_fd(), libc::F_GETFL) };
        assert_eq!(after_flags & libc::O_NONBLOCK, 0);
        drop(rd);
    }
}
