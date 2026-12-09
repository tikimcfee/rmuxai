//! Capturing a job's live stdout and stderr to `<data dir>/jobs/<id>/output.log`
//! while forwarding both streams unchanged to the caller, and reading back a
//! bounded tail for `agent run --show` (friction #99).

use std::collections::VecDeque;
use std::fs::{File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
use std::process::{ChildStderr, ChildStdout};
use std::sync::{Arc, Condvar, Mutex};
use std::thread;
use std::time::{Duration, Instant};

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

/// How long `OutputTee::finish` waits after the main job process exits for the
/// tee threads to drain remaining buffered bytes (protects against hanging
/// forever if a detached background grandchild inherited stdout/stderr).
const DRAIN_TIMEOUT: Duration = Duration::from_millis(500);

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
    let total_bytes = f
        .metadata()
        .with_context(|| format!("stating job output log {path}"))?
        .len();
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
    f.seek(SeekFrom::Start(start))
        .with_context(|| format!("seeking job output log {path}"))?;
    let mut raw = Vec::new();
    f.take(max_bytes as u64)
        .read_to_end(&mut raw)
        .with_context(|| format!("reading job output log {path}"))?;

    let mut truncated = start > 0;
    let mut slice: &[u8] = &raw;
    if start > 0 {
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
        let file = OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .mode(0o600)
            .open(&path)
            .and_then(|f| {
                let _ = std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600));
                Ok(f)
            });
        let (file, warned) = match file {
            Ok(f) => (Some(f), false),
            Err(e) => {
                eprintln!("agent run: warning: could not open output log {path}: {e}");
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
                if let Some(ref mut f) = self.file {
                    if let Err(e) = f.write_all(chunk).and_then(|_| f.flush())
                        && !self.warned
                    {
                        self.warned = true;
                        eprintln!("agent run: warning: writing output log {}: {e}", self.path);
                    }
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
            eprintln!(
                "agent run: warning: finalizing truncated output log {}: {e:#}",
                self.path
            );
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
    // Check at most the last 4 bytes for a truncated UTF-8 lead byte.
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

/// Tees a spawned child's stdout and stderr live to the caller's stdout/stderr
/// while recording combined output into `<data dir>/jobs/<id>/output.log`.
pub(crate) struct OutputTee {
    path: String,
    sink: Arc<Mutex<LogSink>>,
    active: Arc<(Mutex<usize>, Condvar)>,
}

impl OutputTee {
    pub(crate) fn spawn(
        log_path: String,
        stdout: Option<ChildStdout>,
        stderr: Option<ChildStderr>,
    ) -> Self {
        let sink = Arc::new(Mutex::new(LogSink::open(log_path.clone())));
        let active = Arc::new((Mutex::new(0usize), Condvar::new()));

        if let Some(out) = stdout {
            spawn_tee_thread(
                out,
                StreamDest::Stdout,
                Arc::clone(&sink),
                Arc::clone(&active),
            );
        }
        if let Some(err) = stderr {
            spawn_tee_thread(
                err,
                StreamDest::Stderr,
                Arc::clone(&sink),
                Arc::clone(&active),
            );
        }

        Self {
            path: log_path,
            sink,
            active,
        }
    }

    /// Waits briefly for both tee threads to drain buffered output after the
    /// child exits, then flushes/finalizes `output.log`.
    pub(crate) fn finish(self) {
        self.wait_drain(DRAIN_TIMEOUT);
        if let Ok(mut sink) = self.sink.lock() {
            sink.finalize();
        }
    }

    /// Used when an attempted run never started the script (e.g. systemd-run
    /// `NoScope` fallback): drains briefly and deletes the temporary log file.
    pub(crate) fn discard(self) {
        self.wait_drain(DRAIN_TIMEOUT);
        if let Ok(mut sink) = self.sink.lock() {
            sink.file = None;
        }
        let _ = std::fs::remove_file(&self.path);
    }

    fn wait_drain(&self, timeout: Duration) {
        let (lock, cvar) = &*self.active;
        let deadline = Instant::now() + timeout;
        let mut remaining = lock.lock().unwrap_or_else(|e| e.into_inner());
        while *remaining > 0 {
            let Some(wait) = deadline.checked_duration_since(Instant::now()) else {
                break;
            };
            let (guard, res) = cvar
                .wait_timeout(remaining, wait)
                .unwrap_or_else(|e| e.into_inner());
            remaining = guard;
            if res.timed_out() {
                break;
            }
        }
    }
}

#[derive(Clone, Copy)]
enum StreamDest {
    Stdout,
    Stderr,
}

fn spawn_tee_thread<R: Read + Send + 'static>(
    mut reader: R,
    dest: StreamDest,
    sink: Arc<Mutex<LogSink>>,
    active: Arc<(Mutex<usize>, Condvar)>,
) {
    let name = match dest {
        StreamDest::Stdout => "job-stdout-tee",
        StreamDest::Stderr => "job-stderr-tee",
    };
    {
        let (lock, _) = &*active;
        let mut remaining = lock.lock().unwrap_or_else(|e| e.into_inner());
        *remaining += 1;
    }
    let active_for_thread = Arc::clone(&active);
    let spawned = thread::Builder::new().name(name.into()).spawn(move || {
        let mut buf = [0u8; 8192];
        let mut forward_open = true;
        loop {
            let n = match reader.read(&mut buf) {
                Ok(0) => break,
                Ok(n) => n,
                Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
                Err(_) => break,
            };
            let chunk = &buf[..n];
            if forward_open {
                let res = match dest {
                    StreamDest::Stdout => {
                        let mut out = std::io::stdout().lock();
                        out.write_all(chunk).and_then(|_| out.flush())
                    }
                    StreamDest::Stderr => {
                        let mut err = std::io::stderr().lock();
                        err.write_all(chunk).and_then(|_| err.flush())
                    }
                };
                if res.is_err() {
                    // Caller closed its pipe (e.g. `| head`); keep draining
                    // child output into output.log without failing the job.
                    forward_open = false;
                }
            }
            if let Ok(mut s) = sink.lock() {
                s.append(chunk);
            }
        }
        let (lock, cvar) = &*active_for_thread;
        let mut remaining = lock.lock().unwrap_or_else(|e| e.into_inner());
        *remaining = remaining.saturating_sub(1);
        cvar.notify_all();
    });
    if spawned.is_err() {
        let (lock, cvar) = &*active;
        let mut remaining = lock.lock().unwrap_or_else(|e| e.into_inner());
        *remaining = remaining.saturating_sub(1);
        cvar.notify_all();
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

        // Trimmed by max_bytes lands on clean line boundary.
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
    }
}
