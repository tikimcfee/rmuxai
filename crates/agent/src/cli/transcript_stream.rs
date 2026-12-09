//! Event-driven serving-side live transcript tailer for `stream.sock`
//! `transcript/<agent>`.
//!
//! Serves the exact same bounded, serving-host-scrubbed event shape,
//! path-free [`TranscriptSession`], and HMAC-SHA256 authenticated
//! `session_token` cursor as `OP_TRANSCRIPT` (`cli/transcript.rs`), driven
//! strictly by a single `poll(2)` loop over:
//! 1. `svc_end` (the paired Unix stream socket — `POLLOUT` backpressure,
//!    `POLLIN`/`POLLHUP`/`POLLERR` peer disconnect detection),
//! 2. OS filesystem watch (`inotify` on Linux, `kqueue` `EVFILT_VNODE` on
//!    macOS),
//! 3. Bus `status` + `lifecycle` callback wake pipe (Claude `Stop` provisional
//!    replies, transcript switch, agent `ended` / `removed` clean close),
//! 4. Shutdown `stop_rd` wake pipe (signaled on `on_close` / `Drop` /
//!    `StreamServer::stop()`).
//!
//! Zero poll intervals, zero timers, zero `thread::sleep`.

use std::collections::VecDeque;
#[cfg(not(target_os = "linux"))]
use std::ffi::OsStr;
use std::ffi::OsString;
use std::io;
use std::os::fd::{AsRawFd, OwnedFd, RawFd};
use std::os::unix::fs::MetadataExt;
use std::os::unix::net::UnixStream;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread::JoinHandle;
use std::time::Duration;

use agent_base::gostd::os::errno_text;
use agent_base::gostd::strconv;
use agent_bus::stream::StreamCloseHook;
use agent_bus::{
    AGENT_CHANGE_REMOVED, Conn, MAX_TRANSCRIPT_REPLY, ResolvedService, StreamDialError,
    StreamErrorCode, TRANSCRIPT_OFFSET_NONE, TranscriptSession, TranscriptStreamEnd,
    TranscriptStreamError, TranscriptStreamFrame, TranscriptStreamSession,
    TranscriptStreamSessionChanged, TranscriptStreamStart, decode_agent_change,
    decode_status_event, subject_lifecycle, subject_status,
};
use agent_discovery as discovery;
use agent_service::AgentService;
use agent_store::Time;
use agent_transcript::{self as transcript, Finals, Reader};
use chrono::{DateTime, Utc};

use super::bus_sock::{
    HeaderRead, configure_nosigpipe, drain_fd, is_peer_write_closed, read_header_line,
    send_nosigpipe, wake_fd,
};
use super::transcript::{
    BoundedLineScanner, PendingProvisional, ProvisionalCursor, RPC_WRAPPER_RESERVE, Results,
    ScannedLine, Shape, TRANSCRIPT_HEAD, TRANSCRIPT_HEAD_SAMPLE, TRANSCRIPT_TAIL,
    abandon_suffix_start, build_transcript_session, check_line_start_with, check_parseable,
    event_to_bounded_map, format_session_token, harness_reader, make_session_gen,
    merge_and_track_turn, omitted_raw_line_marker, open_regular_transcript, parse_session_token,
    provisional_event_for_store, read_at_full, seed_provisional_cursor_at, shape_parsed_event,
    store_agent_status, take_checkpoint_for_follow, time_to_unix_nanos,
};
use super::watch::nonblocking_pipe;

/// Test-only observation hooks for deterministic synchronization (zero sleeps,
/// zero `yield_now` polling loops).
#[cfg(test)]
#[derive(Clone, Default)]
pub(crate) struct TailerTestHooks {
    /// Fired when the tailer parks with `out.total_bytes >= OUT_HIGH_WATER`.
    pub(crate) on_backpressure: Option<Arc<dyn Fn() + Send + Sync>>,
    /// Incremented once per Phase 2 store/stat/read cycle (verifying unrelated
    /// `<log_dir>` writes do not wake a full cycle).
    pub(crate) disk_cycles: Option<Arc<std::sync::atomic::AtomicUsize>>,
    /// Fired after `run_transcript_tailer` drops `svc_end` and exits.
    pub(crate) on_exit: Option<Arc<dyn Fn() + Send + Sync>>,
}

/// Maximum byte length of the 1-line JSON `TranscriptStreamStart` frame.
const MAX_START_LINE: usize = 4096;

/// Outbound byte high-water mark: when the queued NDJSON buffer reaches this
/// size, the tailer pauses reading new bytes from disk (and masks FS/bus fds)
/// until `svc_end` drains via `POLLOUT`, bounding memory without dropping lines.
const OUT_HIGH_WATER: usize = 128 << 10;

/// RAII teardown guard owned by `ResolvedService::on_close`: signals `stop_rd`
/// and joins the tailer thread deterministically on close or drop (zero leaked
/// threads or FDs).
struct TailerGuard {
    stop: Arc<AtomicBool>,
    stop_wr: OwnedFd,
    handle: Option<JoinHandle<()>>,
}

impl TailerGuard {
    fn stop_and_join(&mut self) {
        self.stop.store(true, Ordering::SeqCst);
        wake_fd(self.stop_wr.as_raw_fd());
        if let Some(h) = self.handle.take() {
            let _ = h.join();
        }
    }
}

impl Drop for TailerGuard {
    fn drop(&mut self) {
        self.stop_and_join();
    }
}

pub(crate) fn open_transcript_stream_with_line_cap(
    own_host: String,
    agent: String,
    svc: Arc<AgentService>,
    bus: Option<Conn>,
    max_line_bytes: usize,
    audit_on_close: Option<StreamCloseHook>,
    #[cfg(test)] hooks: TailerTestHooks,
) -> Result<ResolvedService, StreamDialError> {
    if let Err(e) = agent_service::validate_agent_name(&agent) {
        return Err(StreamDialError::new(
            StreamErrorCode::Refused,
            format!("{e:#}"),
        ));
    }

    // Store-only lookup: normalize the agent name to its stored case before bus
    // subjects and state lookups (on case-insensitive filesystems,
    // `<log_dir>/<AGENT>.transcripts` can resolve a differently cased agent
    // while SQLite and bus subjects are case-sensitive). Accept both live agents
    // (even before their first prompt writes a transcript) and cleaned-up agents
    // whose registered transcripts remain in `<name>.transcripts`.
    let (agent, live_agent) = match svc.agent(&agent) {
        Ok(a) => (a.name, true),
        Err(_) => match svc.storage().list_agents().ok().and_then(|all| {
            all.into_iter()
                .find(|a| a.name.eq_ignore_ascii_case(&agent))
        }) {
            Some(a) => (a.name, true),
            None => (agent, false),
        },
    };
    let has_refs = !svc.transcripts(&agent).is_empty();
    if !has_refs && !live_agent {
        return Err(StreamDialError::new(
            StreamErrorCode::NotFound,
            format!(
                "no agent named {} on host {own_host}",
                strconv::quote(&agent)
            ),
        ));
    }

    let (bus_end, svc_end) = UnixStream::pair().map_err(|e| {
        StreamDialError::new(
            StreamErrorCode::Refused,
            format!("creating transcript stream pair: {}", errno_text(&e)),
        )
    })?;
    if let Err(e) = configure_nosigpipe(&svc_end) {
        return Err(StreamDialError::new(
            StreamErrorCode::Refused,
            format!("configuring transcript stream socket: {}", errno_text(&e)),
        ));
    }
    let (stop_rd, stop_wr) = nonblocking_pipe().map_err(|e| {
        StreamDialError::new(
            StreamErrorCode::Refused,
            format!("creating transcript stream wake pipe: {}", errno_text(&e)),
        )
    })?;

    let stop = Arc::new(AtomicBool::new(false));
    let stop_cl = Arc::clone(&stop);
    let handle = std::thread::Builder::new()
        .name("bus-tx-tail".into())
        .spawn(move || {
            #[cfg(test)]
            let on_exit = hooks.on_exit.clone();
            run_transcript_tailer(
                svc_end,
                stop_rd,
                stop_cl,
                own_host,
                agent,
                svc,
                bus,
                max_line_bytes,
                #[cfg(test)]
                hooks,
            );
            #[cfg(test)]
            if let Some(cb) = on_exit {
                cb();
            }
        })
        .map_err(|e| {
            StreamDialError::new(
                StreamErrorCode::Refused,
                format!("spawning transcript tailer: {e}"),
            )
        })?;

    let mut guard = TailerGuard {
        stop,
        stop_wr,
        handle: Some(handle),
    };
    let on_close: StreamCloseHook = Box::new(move |why: &str, took: Duration| {
        guard.stop_and_join();
        if let Some(cb) = audit_on_close {
            cb(why, took);
        }
    });

    Ok(ResolvedService {
        stream: bus_end,
        on_close: Some(on_close),
    })
}

// ---------------------------------------------------------------------------
// Outbound NDJSON queue (SIGPIPE-safe non-blocking writes)
// ---------------------------------------------------------------------------

#[derive(Default)]
struct OutQueue {
    chunks: VecDeque<(Vec<u8>, usize)>,
    total_bytes: usize,
}

impl OutQueue {
    fn is_empty(&self) -> bool {
        self.chunks.is_empty()
    }

    fn push_frame(&mut self, frame: &TranscriptStreamFrame) -> bool {
        let Ok(mut line) = serde_json::to_vec(frame) else {
            return false;
        };
        line.push(b'\n');
        self.total_bytes = self.total_bytes.saturating_add(line.len());
        self.chunks.push_back((line, 0));
        true
    }
}

enum FlushStatus {
    Ok,
    Closed,
}

fn flush_out(sock: &UnixStream, out: &mut OutQueue) -> FlushStatus {
    while let Some((chunk, off)) = out.chunks.front_mut() {
        match send_nosigpipe(sock, &chunk[*off..]) {
            Ok(0) => return FlushStatus::Closed,
            Ok(n) => {
                *off += n;
                out.total_bytes = out.total_bytes.saturating_sub(n);
                if *off >= chunk.len() {
                    out.chunks.pop_front();
                }
            }
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(e) if e.kind() == io::ErrorKind::WouldBlock => return FlushStatus::Ok,
            Err(_) => return FlushStatus::Closed,
        }
    }
    FlushStatus::Ok
}

/// Drains all queued bytes (including a terminal `end`, `session_changed`, or
/// `error` frame) cleanly using event-driven `poll(POLLOUT)` before closing,
/// aborting immediately on `stop` or peer error.
fn drain_and_close(sock: &UnixStream, out: &mut OutQueue, stop_rd: RawFd, stop: &AtomicBool) {
    while !out.is_empty() {
        if stop.load(Ordering::SeqCst) {
            return;
        }
        if matches!(flush_out(sock, out), FlushStatus::Closed) {
            return;
        }
        if out.is_empty() {
            break;
        }
        let mut fds = [
            libc::pollfd {
                fd: sock.as_raw_fd(),
                events: libc::POLLOUT,
                revents: 0,
            },
            libc::pollfd {
                fd: stop_rd,
                events: libc::POLLIN,
                revents: 0,
            },
        ];
        // SAFETY: valid 2-element pollfd array on owned open fds.
        let rc = unsafe { libc::poll(fds.as_mut_ptr(), fds.len() as libc::nfds_t, -1) };
        if rc < 0 {
            if io::Error::last_os_error().kind() == io::ErrorKind::Interrupted {
                continue;
            }
            return;
        }
        if fds[1].revents != 0 || (fds[0].revents & (libc::POLLERR | libc::POLLNVAL)) != 0 {
            return;
        }
        if (fds[0].revents & libc::POLLHUP) != 0 && is_peer_write_closed(sock) {
            return;
        }
    }
    // Cleanly half-close our write side and discard a bounded amount of any
    // unread client bytes already buffered on `sock` so `close(2)` never
    // delivers ECONNRESET and discards the terminal frame on the peer.
    let _ = sock.shutdown(std::net::Shutdown::Write);
    let mut scratch = [0u8; 4096];
    for _ in 0..16 {
        // SAFETY: non-blocking drain of owned socket fd into stack buffer.
        let n = unsafe {
            libc::recv(
                sock.as_raw_fd(),
                scratch.as_mut_ptr().cast(),
                scratch.len(),
                libc::MSG_DONTWAIT,
            )
        };
        if n <= 0 {
            break;
        }
    }
}

fn send_terminal_and_close(
    sock: &UnixStream,
    out: &mut OutQueue,
    frame: TranscriptStreamFrame,
    stop_rd: RawFd,
    stop: &AtomicBool,
) {
    out.push_frame(&frame);
    drain_and_close(sock, out, stop_rd, stop);
}

fn send_protocol_error_and_close(
    sock: &UnixStream,
    out: &mut OutQueue,
    stop_rd: RawFd,
    stop: &AtomicBool,
) {
    send_terminal_and_close(
        sock,
        out,
        TranscriptStreamFrame::Error(TranscriptStreamError {
            code: "bad_request".into(),
            message: "unexpected bytes after transcript stream start frame".into(),
        }),
        stop_rd,
        stop,
    );
}

fn send_watcher_error_and_close(
    sock: &UnixStream,
    out: &mut OutQueue,
    agent: &str,
    err: &io::Error,
    stop_rd: RawFd,
    stop: &AtomicBool,
) {
    eprintln!(
        "agent bus: transcript stream watcher failed for agent {agent}: {}",
        errno_text(err)
    );
    let (code, message) = if err.raw_os_error() == Some(libc::ELOOP) {
        (
            "refused",
            format!("transcript for agent {agent} is not a regular file"),
        )
    } else if err.kind() == io::ErrorKind::NotFound {
        (
            "not_found",
            format!("agent {agent}'s transcript file is not available"),
        )
    } else {
        (
            "io",
            format!(
                "can't watch transcript for agent {agent}: {}",
                errno_text(err)
            ),
        )
    };
    send_terminal_and_close(
        sock,
        out,
        TranscriptStreamFrame::Error(TranscriptStreamError {
            code: code.into(),
            message,
        }),
        stop_rd,
        stop,
    );
}

// ---------------------------------------------------------------------------
// OS filesystem watcher (shared Linux inotify / macOS kqueue, zero timers)
// ---------------------------------------------------------------------------

/// Process-wide shared Linux `inotify` demultiplexer:
/// - Uses ONE `inotify` instance across all active transcript tailers so up to
///   128+ concurrent tailers never exhaust `fs.inotify.max_user_instances`
///   (Linux default: 128).
/// - Filters directory events by target filename BEFORE waking any tailer pipe,
///   so unrelated writes in `<log_dir>` (~765 entries on a busy hub) never wake
///   parked tailers at all.
/// - Watches transcript file paths with `IN_DONT_FOLLOW` so symlink swaps fail
///   with `ELOOP` (`refused`).
#[cfg(target_os = "linux")]
mod linux_inotify {
    use std::collections::HashMap;
    use std::ffi::{CString, OsStr, OsString};
    use std::io;
    use std::os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd};
    use std::os::unix::ffi::OsStrExt;
    use std::path::Path;
    use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU64, Ordering};
    use std::sync::{Arc, Mutex};

    use super::super::bus_sock::{drain_fd, wake_fd};
    use super::super::watch::nonblocking_pipe;

    const FLAG_RELEVANT: u8 = 1;
    const FLAG_DEAD: u8 = 2;

    struct WatchSub {
        id: u64,
        filter_name: Option<OsString>,
        wake_wr: Arc<OwnedFd>,
        flags: Arc<AtomicU8>,
    }

    struct WatchSlot {
        subs: Vec<WatchSub>,
    }

    struct SharedInotify {
        fd: OwnedFd,
        next_id: AtomicU64,
        dead: AtomicBool,
        table: Mutex<HashMap<libc::c_int, WatchSlot>>,
    }

    static SHARED: Mutex<Option<Arc<SharedInotify>>> = Mutex::new(None);

    impl SharedInotify {
        fn get() -> io::Result<Arc<Self>> {
            let mut guard = SHARED
                .lock()
                .map_err(|_| io::Error::other("shared inotify lock poisoned"))?;
            if let Some(existing) = guard.as_ref()
                && !existing.dead.load(Ordering::Acquire)
            {
                return Ok(Arc::clone(existing));
            }
            // SAFETY: Linux inotify_init1 with valid flags.
            let raw = unsafe { libc::inotify_init1(libc::IN_NONBLOCK | libc::IN_CLOEXEC) };
            if raw < 0 {
                return Err(io::Error::last_os_error());
            }
            // SAFETY: fresh fd from inotify_init1.
            let fd = unsafe { OwnedFd::from_raw_fd(raw) };
            let shared = Arc::new(Self {
                fd,
                next_id: AtomicU64::new(1),
                dead: AtomicBool::new(false),
                table: Mutex::new(HashMap::new()),
            });
            let bg = Arc::clone(&shared);
            std::thread::Builder::new()
                .name("bus-tx-inotify".into())
                .spawn(move || demux_loop(bg))?;
            *guard = Some(Arc::clone(&shared));
            Ok(shared)
        }

        fn add_watch(
            &self,
            path: &Path,
            mask: u32,
            filter_name: Option<OsString>,
            wake_wr: Arc<OwnedFd>,
            flags: Arc<AtomicU8>,
        ) -> io::Result<(libc::c_int, u64)> {
            let cpath = CString::new(path.as_os_str().as_bytes())
                .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "path contains NUL"))?;
            let mut table = self
                .table
                .lock()
                .map_err(|_| io::Error::other("inotify table lock poisoned"))?;
            if self.dead.load(Ordering::Acquire) {
                return Err(io::Error::other("shared inotify watcher stopped"));
            }
            // SAFETY: valid open inotify fd and NUL-terminated path; IN_MASK_ADD
            // preserves existing subscribers' bits when two watchers share a wd.
            let wd = unsafe {
                libc::inotify_add_watch(
                    self.fd.as_raw_fd(),
                    cpath.as_ptr(),
                    mask | libc::IN_MASK_ADD,
                )
            };
            if wd < 0 {
                return Err(io::Error::last_os_error());
            }
            let id = self.next_id.fetch_add(1, Ordering::Relaxed);
            let slot = table
                .entry(wd)
                .or_insert_with(|| WatchSlot { subs: Vec::new() });
            slot.subs.push(WatchSub {
                id,
                filter_name,
                wake_wr,
                flags,
            });
            Ok((wd, id))
        }

        fn remove_watch(&self, wd: libc::c_int, id: u64) {
            let Ok(mut table) = self.table.lock() else {
                return;
            };
            let remove_wd = if let Some(slot) = table.get_mut(&wd) {
                slot.subs.retain(|s| s.id != id);
                slot.subs.is_empty()
            } else {
                false
            };
            if remove_wd {
                table.remove(&wd);
                // SAFETY: valid open inotify fd and watch descriptor.
                unsafe {
                    libc::inotify_rm_watch(self.fd.as_raw_fd(), wd);
                }
            }
        }

        fn fail_all_dead(&self) {
            self.dead.store(true, Ordering::Release);
            let Ok(mut table) = self.table.lock() else {
                return;
            };
            for slot in table.values() {
                for sub in &slot.subs {
                    let prev = sub
                        .flags
                        .fetch_or(FLAG_RELEVANT | FLAG_DEAD, Ordering::SeqCst);
                    if prev == 0 {
                        wake_fd(sub.wake_wr.as_raw_fd());
                    }
                }
            }
            table.clear();
        }

        fn dispatch_chunk(&self, buf: &[u8], hdr_size: usize) {
            const WATCH_DEAD_MASK: u32 =
                libc::IN_IGNORED | libc::IN_DELETE_SELF | libc::IN_MOVE_SELF;
            let Ok(mut table) = self.table.lock() else {
                return;
            };
            let mut off = 0usize;
            while off + hdr_size <= buf.len() {
                // SAFETY: `off + hdr_size <= buf.len()`; `read_unaligned` avoids alignment UB.
                let ev = unsafe {
                    std::ptr::read_unaligned(buf.as_ptr().add(off).cast::<libc::inotify_event>())
                };
                let Some(step) = hdr_size.checked_add(ev.len as usize) else {
                    break;
                };
                if step == 0 || off + step > buf.len() {
                    break;
                }
                if (ev.mask & libc::IN_Q_OVERFLOW) != 0 {
                    for slot in table.values() {
                        for sub in &slot.subs {
                            let prev = sub
                                .flags
                                .fetch_or(FLAG_RELEVANT | FLAG_DEAD, Ordering::SeqCst);
                            if prev == 0 {
                                wake_fd(sub.wake_wr.as_raw_fd());
                            }
                        }
                    }
                    off += step;
                    continue;
                }
                let name_slice = &buf[off + hdr_size..off + step];
                let end = name_slice
                    .iter()
                    .position(|&b| b == 0)
                    .unwrap_or(name_slice.len());
                let ev_name = &name_slice[..end];

                let is_dead = (ev.mask & WATCH_DEAD_MASK) != 0;
                if let Some(slot) = table.get(&ev.wd) {
                    for sub in &slot.subs {
                        let matched = is_dead
                            || sub
                                .filter_name
                                .as_ref()
                                .is_none_or(|want| ev_name == want.as_bytes());
                        if matched {
                            let bits = if is_dead {
                                FLAG_RELEVANT | FLAG_DEAD
                            } else {
                                FLAG_RELEVANT
                            };
                            let prev = sub.flags.fetch_or(bits, Ordering::SeqCst);
                            if prev == 0 {
                                wake_fd(sub.wake_wr.as_raw_fd());
                            }
                        }
                    }
                }
                if (ev.mask & libc::IN_IGNORED) != 0 {
                    table.remove(&ev.wd);
                }
                off += step;
            }
        }
    }

    fn demux_loop(shared: Arc<SharedInotify>) {
        let fd = shared.fd.as_raw_fd();
        let hdr_size = std::mem::size_of::<libc::inotify_event>();
        let mut buf = [0u8; 8192];
        loop {
            let mut pfd = libc::pollfd {
                fd,
                events: libc::POLLIN,
                revents: 0,
            };
            // SAFETY: valid 1-element pollfd on process-lifetime inotify fd.
            let rc = unsafe { libc::poll(&mut pfd, 1, -1) };
            if rc < 0 {
                if io::Error::last_os_error().kind() == io::ErrorKind::Interrupted {
                    continue;
                }
                shared.fail_all_dead();
                return;
            }
            if (pfd.revents & (libc::POLLERR | libc::POLLNVAL | libc::POLLHUP)) != 0 {
                shared.fail_all_dead();
                return;
            }
            loop {
                // SAFETY: non-blocking read into stack buffer from owned inotify fd.
                let n = unsafe { libc::read(fd, buf.as_mut_ptr().cast(), buf.len()) };
                if n < 0 {
                    let err = io::Error::last_os_error();
                    if err.kind() == io::ErrorKind::Interrupted {
                        continue;
                    }
                    if err.kind() == io::ErrorKind::WouldBlock {
                        break;
                    }
                    shared.fail_all_dead();
                    return;
                }
                if n == 0 {
                    break;
                }
                shared.dispatch_chunk(&buf[..n as usize], hdr_size);
            }
        }
    }

    pub(super) struct TranscriptFileWatcher {
        shared: Arc<SharedInotify>,
        wake_rd: OwnedFd,
        wake_wr: Arc<OwnedFd>,
        flags: Arc<AtomicU8>,
        handles: Vec<(libc::c_int, u64)>,
        watch_dead: bool,
    }

    impl TranscriptFileWatcher {
        fn new_empty() -> io::Result<Self> {
            let shared = SharedInotify::get()?;
            let (wake_rd, wake_wr) = nonblocking_pipe()?;
            Ok(Self {
                shared,
                wake_rd,
                wake_wr: Arc::new(wake_wr),
                flags: Arc::new(AtomicU8::new(0)),
                handles: Vec::new(),
                watch_dead: false,
            })
        }

        fn add(&mut self, path: &Path, mask: u32, filter_name: Option<OsString>) -> io::Result<()> {
            let h = self.shared.add_watch(
                path,
                mask,
                filter_name,
                Arc::clone(&self.wake_wr),
                Arc::clone(&self.flags),
            )?;
            self.handles.push(h);
            Ok(())
        }

        pub(super) fn watch_dir(dir: &Path, target_name: Option<&OsStr>) -> io::Result<Self> {
            let (watch_dir, filter_name) = if dir.is_dir() {
                (dir, target_name.map(OsStr::to_os_string))
            } else {
                let parent = dir.parent().unwrap_or_else(|| Path::new("/"));
                (parent, dir.file_name().map(OsStr::to_os_string))
            };
            let mut w = Self::new_empty()?;
            w.add(
                watch_dir,
                libc::IN_CREATE
                    | libc::IN_MOVED_TO
                    | libc::IN_MODIFY
                    | libc::IN_CLOSE_WRITE
                    | libc::IN_DELETE_SELF
                    | libc::IN_MOVE_SELF,
                filter_name,
            )?;
            Ok(w)
        }

        pub(super) fn watch_file(
            path: &Path,
            _open_file: &std::fs::File,
            list_path: &Path,
        ) -> io::Result<Self> {
            let mut w = Self::new_empty()?;
            // L9: watch the transcript path with `IN_DONT_FOLLOW` so the kernel
            // never dereferences a symlink target; then verify via `lstat` that
            // the watched entry itself is a regular file (Linux `IN_DONT_FOLLOW`
            // watches the symlink inode instead of failing with `ELOOP`, so we
            // reject symlinks here to match macOS `O_NOFOLLOW`).
            w.add(
                path,
                libc::IN_MODIFY
                    | libc::IN_ATTRIB
                    | libc::IN_DELETE_SELF
                    | libc::IN_MOVE_SELF
                    | libc::IN_DONT_FOLLOW,
                None,
            )?;
            let md = std::fs::symlink_metadata(path)?;
            if !md.file_type().is_file() {
                return Err(io::Error::from_raw_os_error(libc::ELOOP));
            }
            if let Some(parent) = path.parent() {
                w.add(
                    parent,
                    libc::IN_CREATE | libc::IN_MOVED_TO | libc::IN_DELETE_SELF | libc::IN_MOVE_SELF,
                    path.file_name().map(OsStr::to_os_string),
                )?;
            }
            // Also watch `<log_dir>/<agent>.transcripts` (filtered to this
            // agent's exact filename) so mid-stream `/clear` or respawn
            // switches wake immediately without waking on unrelated log writes.
            if let Some(list_dir) = list_path.parent() {
                if list_dir.is_dir() {
                    w.add(
                        list_dir,
                        libc::IN_CREATE
                            | libc::IN_MOVED_TO
                            | libc::IN_MODIFY
                            | libc::IN_CLOSE_WRITE
                            | libc::IN_DELETE_SELF
                            | libc::IN_MOVE_SELF,
                        list_path.file_name().map(OsStr::to_os_string),
                    )?;
                } else if let Some(gp) = list_dir.parent().filter(|p| p.is_dir()) {
                    w.add(
                        gp,
                        libc::IN_CREATE
                            | libc::IN_MOVED_TO
                            | libc::IN_DELETE_SELF
                            | libc::IN_MOVE_SELF,
                        list_dir.file_name().map(OsStr::to_os_string),
                    )?;
                }
            }
            Ok(w)
        }

        pub(super) fn raw_fd(&self) -> RawFd {
            self.wake_rd.as_raw_fd()
        }

        /// Drains pending wake notifications. Returns `(relevant, watch_dead)`.
        /// Drains the wake pipe BEFORE swapping `flags` to 0 so concurrent
        /// demux wakes can never be lost.
        pub(super) fn drain(&mut self) -> (bool, bool) {
            drain_fd(self.wake_rd.as_raw_fd());
            let bits = self.flags.swap(0, Ordering::SeqCst);
            if (bits & FLAG_DEAD) != 0 || self.shared.dead.load(Ordering::Acquire) {
                self.watch_dead = true;
            }
            let relevant = (bits & FLAG_RELEVANT) != 0 || self.watch_dead;
            (relevant, self.watch_dead)
        }
    }

    impl Drop for TranscriptFileWatcher {
        fn drop(&mut self) {
            for (wd, id) in self.handles.drain(..) {
                self.shared.remove_watch(wd, id);
            }
        }
    }
}

#[cfg(target_os = "linux")]
use linux_inotify::TranscriptFileWatcher;

#[cfg(target_os = "macos")]
struct TranscriptFileWatcher {
    file_fd: Option<OwnedFd>,
    dir_fd: Option<OwnedFd>,
    list_fd: Option<OwnedFd>,
    list_dir_fd: Option<OwnedFd>,
    kq_fd: OwnedFd,
    /// Watched transcript path + `(dev, ino)` to ignore unrelated sibling
    /// writes on `dir_fd`.
    file_identity: Option<(std::path::PathBuf, u64, u64)>,
    /// Target path watched via directory `watch_dir` (or missing `list_path`
    /// watched via `list_dir_fd`) so unrelated writes in `<log_dir>` do not
    /// trigger a full cycle.
    pending_target: Option<std::path::PathBuf>,
    upgrade_list_on_appear: bool,
    watch_dead: bool,
}

#[cfg(target_os = "macos")]
impl TranscriptFileWatcher {
    fn open_evtonly(path: &Path, nofollow: bool) -> io::Result<OwnedFd> {
        use std::ffi::CString;
        use std::os::fd::FromRawFd;
        use std::os::unix::ffi::OsStrExt;

        let cpath = CString::new(path.as_os_str().as_bytes())
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "path contains NUL"))?;
        let mut flags = libc::O_RDONLY | libc::O_EVTONLY | libc::O_CLOEXEC;
        if nofollow {
            flags |= libc::O_NOFOLLOW;
        }
        // SAFETY: open path with O_RDONLY | O_EVTONLY | O_CLOEXEC (| O_NOFOLLOW) on macOS.
        let fd = unsafe { libc::open(cpath.as_ptr(), flags) };
        if fd < 0 {
            Err(io::Error::last_os_error())
        } else {
            // SAFETY: fresh fd from open(2).
            Ok(unsafe { OwnedFd::from_raw_fd(fd) })
        }
    }

    fn make_kqueue() -> io::Result<OwnedFd> {
        use std::os::fd::FromRawFd;
        // SAFETY: kqueue(2).
        let kq = unsafe { libc::kqueue() };
        if kq < 0 {
            return Err(io::Error::last_os_error());
        }
        // SAFETY: fresh fd from kqueue(2).
        let kq_fd = unsafe { OwnedFd::from_raw_fd(kq) };
        let flags = unsafe { libc::fcntl(kq_fd.as_raw_fd(), libc::F_GETFD) };
        if flags >= 0 {
            let _ =
                unsafe { libc::fcntl(kq_fd.as_raw_fd(), libc::F_SETFD, flags | libc::FD_CLOEXEC) };
        }
        Ok(kq_fd)
    }

    fn register_vnode(kq: RawFd, fd: RawFd) -> io::Result<()> {
        let kev = libc::kevent {
            ident: fd as usize,
            filter: libc::EVFILT_VNODE,
            flags: libc::EV_ADD | libc::EV_CLEAR,
            fflags: libc::NOTE_WRITE
                | libc::NOTE_EXTEND
                | libc::NOTE_RENAME
                | libc::NOTE_ATTRIB
                | libc::NOTE_DELETE
                | libc::NOTE_REVOKE,
            data: 0,
            udata: std::ptr::null_mut(),
        };
        // SAFETY: valid kevent registration on owned open kq and target fd.
        if unsafe { libc::kevent(kq, &kev, 1, std::ptr::null_mut(), 0, std::ptr::null()) } < 0 {
            Err(io::Error::last_os_error())
        } else {
            Ok(())
        }
    }

    fn watch_dir(dir: &Path, target_name: Option<&OsStr>) -> io::Result<Self> {
        let (watch_dir, pending_target) = if dir.is_dir() {
            (dir, target_name.map(|n| dir.join(n)))
        } else {
            (
                dir.parent().unwrap_or_else(|| Path::new("/")),
                Some(dir.to_path_buf()),
            )
        };
        let dir_fd = Self::open_evtonly(watch_dir, false)?;
        let kq_fd = Self::make_kqueue()?;
        Self::register_vnode(kq_fd.as_raw_fd(), dir_fd.as_raw_fd())?;
        Ok(Self {
            file_fd: None,
            dir_fd: Some(dir_fd),
            list_fd: None,
            list_dir_fd: None,
            kq_fd,
            file_identity: None,
            pending_target,
            upgrade_list_on_appear: false,
            watch_dead: false,
        })
    }

    fn watch_file(path: &Path, open_file: &std::fs::File, list_path: &Path) -> io::Result<Self> {
        // L9: open the transcript path with `O_NOFOLLOW` so symlink swaps fail
        // with `ELOOP` (`refused`).
        let file_fd = Self::open_evtonly(path, true)?;
        let kq_fd = Self::make_kqueue()?;
        Self::register_vnode(kq_fd.as_raw_fd(), file_fd.as_raw_fd())?;
        let dir_fd = match path.parent() {
            Some(parent) => {
                let dfd = Self::open_evtonly(parent, false)?;
                Self::register_vnode(kq_fd.as_raw_fd(), dfd.as_raw_fd())?;
                Some(dfd)
            }
            None => None,
        };
        // When `<agent>.transcripts` already exists, watch only its own vnode
        // so unrelated writes in `<log_dir>` do not fire `list_dir_fd` wakes.
        let (list_fd, list_dir_fd, pending_target, upgrade_list_on_appear) =
            match Self::open_evtonly(list_path, false) {
                Ok(lfd) => {
                    Self::register_vnode(kq_fd.as_raw_fd(), lfd.as_raw_fd())?;
                    (Some(lfd), None, None, false)
                }
                Err(e) if e.kind() == io::ErrorKind::NotFound => {
                    let watch_parent = list_path.parent().and_then(|p| {
                        if p.is_dir() {
                            Some(p)
                        } else {
                            p.parent().filter(|gp| gp.is_dir())
                        }
                    });
                    if let Some(p) = watch_parent {
                        let ldfd = Self::open_evtonly(p, false)?;
                        Self::register_vnode(kq_fd.as_raw_fd(), ldfd.as_raw_fd())?;
                        (None, Some(ldfd), Some(list_path.to_path_buf()), true)
                    } else {
                        (None, None, None, false)
                    }
                }
                Err(e) => return Err(e),
            };
        let file_identity = open_file
            .metadata()
            .ok()
            .map(|md| (path.to_path_buf(), md.dev(), md.ino()));
        Ok(Self {
            file_fd: Some(file_fd),
            dir_fd,
            list_fd,
            list_dir_fd,
            kq_fd,
            file_identity,
            pending_target,
            upgrade_list_on_appear,
            watch_dead: false,
        })
    }

    fn raw_fd(&self) -> RawFd {
        self.kq_fd.as_raw_fd()
    }

    fn drain(&mut self) -> (bool, bool) {
        let kq = self.kq_fd.as_raw_fd();
        let file_ident = self.file_fd.as_ref().map(|f| f.as_raw_fd() as usize);
        let dir_ident = self.dir_fd.as_ref().map(|f| f.as_raw_fd() as usize);
        let list_ident = self.list_fd.as_ref().map(|f| f.as_raw_fd() as usize);
        let list_dir_ident = self.list_dir_fd.as_ref().map(|f| f.as_raw_fd() as usize);
        let zero = libc::timespec {
            tv_sec: 0,
            tv_nsec: 0,
        };
        let mut evs = [libc::kevent {
            ident: 0,
            filter: 0,
            flags: 0,
            fflags: 0,
            data: 0,
            udata: std::ptr::null_mut(),
        }; 8];
        let mut relevant = false;
        loop {
            // SAFETY: non-blocking kevent drain on owned open kq fd.
            let rc = unsafe {
                libc::kevent(
                    kq,
                    std::ptr::null(),
                    0,
                    evs.as_mut_ptr(),
                    evs.len() as libc::c_int,
                    &zero,
                )
            };
            if rc < 0 {
                if io::Error::last_os_error().kind() == io::ErrorKind::Interrupted {
                    continue;
                }
                self.watch_dead = true;
                relevant = true;
                break;
            }
            if rc == 0 {
                break;
            }
            for ev in &evs[..rc as usize] {
                if (ev.fflags & (libc::NOTE_DELETE | libc::NOTE_RENAME | libc::NOTE_REVOKE)) != 0 {
                    self.watch_dead = true;
                    relevant = true;
                    continue;
                }
                if Some(ev.ident) == file_ident || Some(ev.ident) == list_ident {
                    relevant = true;
                } else if Some(ev.ident) == dir_ident {
                    if let Some((ref path, dev, ino)) = self.file_identity {
                        // In file-watch mode, ignore unrelated sibling writes in
                        // `path.parent()` unless `path` itself changed identity
                        // or stopped being a regular file.
                        let changed = match std::fs::symlink_metadata(path) {
                            Ok(md) => {
                                !md.file_type().is_file() || md.dev() != dev || md.ino() != ino
                            }
                            Err(_) => true,
                        };
                        if changed {
                            relevant = true;
                        }
                    } else {
                        match self.pending_target.as_deref() {
                            Some(target) => {
                                if std::fs::symlink_metadata(target).is_ok() {
                                    relevant = true;
                                }
                            }
                            None => relevant = true,
                        }
                    }
                } else if Some(ev.ident) == list_dir_ident {
                    match self.pending_target.as_deref() {
                        Some(target) => {
                            if std::fs::symlink_metadata(target).is_ok() {
                                relevant = true;
                                if self.upgrade_list_on_appear {
                                    self.watch_dead = true;
                                }
                            }
                        }
                        None => relevant = true,
                    }
                } else {
                    relevant = true;
                }
            }
            if (rc as usize) < evs.len() {
                break;
            }
        }
        (relevant, self.watch_dead)
    }
}

#[cfg(not(any(target_os = "linux", target_os = "macos")))]
struct TranscriptFileWatcher;

#[cfg(not(any(target_os = "linux", target_os = "macos")))]
impl TranscriptFileWatcher {
    fn watch_dir(_dir: &Path, _target_name: Option<&OsStr>) -> io::Result<Self> {
        Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "filesystem watching is not supported on this platform",
        ))
    }
    fn watch_file(_path: &Path, _open_file: &std::fs::File, _list_path: &Path) -> io::Result<Self> {
        Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "filesystem watching is not supported on this platform",
        ))
    }
    fn raw_fd(&self) -> RawFd {
        -1
    }
    fn drain(&mut self) -> (bool, bool) {
        (false, false)
    }
}

// ---------------------------------------------------------------------------
// Serving tailer loop
// ---------------------------------------------------------------------------

/// Exact `(at, seq)` skip predicate for live stream resume:
/// - `from < 0`: emit everything.
/// - `from >= 0 && from_seq < 0`: whole-line skip (`at <= from`), preserving
///   `OP_TRANSCRIPT` `next_from` handoff semantics.
/// - `from >= 0 && from_seq >= 0`: exact event skip (`at < from || (at == from
///   && seq <= from_seq)`), resuming mid-line with zero loss or duplication.
fn should_skip_event(from: i64, from_seq: i64, at: i64, seq: usize) -> bool {
    if from < 0 {
        return false;
    }
    if from_seq < 0 {
        return at <= from;
    }
    at < from || (at == from && (seq as i64) <= from_seq)
}

fn file_mtime(info: &std::fs::Metadata) -> agent_bus::Time {
    info.modified()
        .ok()
        .map(DateTime::<Utc>::from)
        .map(|dt| agent_bus::Time(dt.fixed_offset()))
        .unwrap_or_else(agent_bus::Time::zero)
}

fn resolve_reader<'a>(
    svc: &'a AgentService,
    boxed_out: &'a mut Option<Box<dyn Reader>>,
    backend: &str,
    f: &std::fs::File,
    end: i64,
    agent: &str,
) -> anyhow::Result<&'a dyn Reader> {
    *boxed_out = svc.transcript_reader(backend);
    if let Some(r) = boxed_out.as_deref() {
        return Ok(r);
    }
    if let Some(r) = harness_reader(backend) {
        return Ok(r);
    }
    let mut head = vec![0u8; (end.max(0) as usize).min(TRANSCRIPT_HEAD)];
    let (n, err) = read_at_full(f, &mut head, 0);
    if let Some(e) = err {
        anyhow::bail!(
            "can't read transcript for agent {agent}: {}",
            errno_text(&e)
        );
    }
    Ok(transcript::detect(&head[..n]))
}

/// Stable metadata comparison key for emitting updated `"session"` frames when
/// anything other than `size`, `mtime`, and `status_at` (or `session_token`)
/// changes.
fn session_dedup_key(s: &TranscriptSession, token: &str) -> String {
    let mut copy = s.clone();
    copy.size = 0;
    copy.mtime = agent_bus::Time::zero();
    copy.status_at = agent_bus::Time::zero();
    format!(
        "{}|{token}",
        serde_json::to_string(&copy).unwrap_or_default()
    )
}

fn head_tail_mutated(
    f: &std::fs::File,
    head_sample: &[u8],
    tail_sample: &[u8],
    tail_end_at: i64,
) -> bool {
    if !head_sample.is_empty() {
        let mut got = vec![0u8; head_sample.len()];
        let (n, err) = read_at_full(f, &mut got, 0);
        if err.is_some() || n != got.len() || got != head_sample {
            return true;
        }
    }
    if !tail_sample.is_empty() {
        if tail_end_at < tail_sample.len() as i64 {
            return true;
        }
        let mut got = vec![0u8; tail_sample.len()];
        let off = (tail_end_at - tail_sample.len() as i64) as u64;
        let (n, err) = read_at_full(f, &mut got, off);
        if err.is_some() || n != got.len() || got != tail_sample {
            return true;
        }
    }
    false
}

fn refresh_head_tail(
    f: &std::fs::File,
    up_to: i64,
    head_sample: &mut Vec<u8>,
    tail_sample: &mut Vec<u8>,
    tail_end_at: &mut i64,
) {
    let up_to = up_to.max(0);
    let want_head = (up_to as usize).min(TRANSCRIPT_HEAD_SAMPLE);
    if head_sample.len() < want_head {
        let mut buf = vec![0u8; want_head];
        let (n, err) = read_at_full(f, &mut buf, 0);
        if err.is_none() && n == want_head {
            *head_sample = buf;
        }
    }
    let want_tail = (up_to as usize).min(TRANSCRIPT_TAIL);
    if want_tail > 0 {
        let mut buf = vec![0u8; want_tail];
        let (n, err) = read_at_full(f, &mut buf, (up_to - want_tail as i64) as u64);
        if err.is_none() && n == want_tail {
            *tail_sample = buf;
            *tail_end_at = up_to;
        }
    }
}

fn quick_switch_frame(
    svc: &AgentService,
    agent: &str,
    path: &str,
    backend: &str,
    fallback_gen: Option<String>,
) -> TranscriptStreamFrame {
    let (status, end_reason, status_at, model, _) = store_agent_status(svc, agent);
    if let Ok((f, info)) = open_regular_transcript(agent, path) {
        let end = info.len() as i64;
        let mtime = file_mtime(&info);
        let session_gen = make_session_gen(info.dev(), info.ino(), path);
        let mut boxed = None;
        let harness = resolve_reader(svc, &mut boxed, backend, &f, end, agent)
            .map(|r| r.harness().to_string())
            .unwrap_or_else(|_| backend.to_string());
        return TranscriptStreamFrame::SessionChanged(TranscriptStreamSessionChanged {
            session: TranscriptSession {
                session_id: transcript::session_id_from_path(path),
                harness,
                size: end,
                mtime,
                model,
                status,
                end_reason,
                status_at,
                ..TranscriptSession::default()
            },
            session_token: session_gen,
            from: TRANSCRIPT_OFFSET_NONE,
            scrubbed: true,
        });
    }
    TranscriptStreamFrame::SessionChanged(TranscriptStreamSessionChanged {
        session: TranscriptSession {
            session_id: transcript::session_id_from_path(path),
            harness: backend.to_string(),
            model,
            status,
            end_reason,
            status_at,
            ..TranscriptSession::default()
        },
        session_token: fallback_gen.unwrap_or_default(),
        from: TRANSCRIPT_OFFSET_NONE,
        scrubbed: true,
    })
}

#[allow(clippy::too_many_arguments)]
fn poll_peer_or_wake(
    svc_end: &UnixStream,
    peer_read_eof: &mut bool,
    out_empty: bool,
    backpressured: bool,
    fs_fd: RawFd,
    bus_wake_rd: RawFd,
    stop_rd: RawFd,
    stop: &AtomicBool,
) -> PollWake {
    if stop.load(Ordering::SeqCst) {
        return PollWake::Stop;
    }
    let mut sock_events: libc::c_short = 0;
    if !*peer_read_eof {
        sock_events |= libc::POLLIN;
    }
    if !out_empty {
        sock_events |= libc::POLLOUT;
    }
    #[cfg(target_os = "macos")]
    let sock_fd = if *peer_read_eof && out_empty {
        -1
    } else {
        svc_end.as_raw_fd()
    };
    #[cfg(not(target_os = "macos"))]
    let sock_fd = svc_end.as_raw_fd();

    let watch_fd = if backpressured { -1 } else { fs_fd };
    let bus_fd = if backpressured { -1 } else { bus_wake_rd };
    let mut fds = [
        libc::pollfd {
            fd: sock_fd,
            events: sock_events,
            revents: 0,
        },
        libc::pollfd {
            fd: watch_fd,
            events: libc::POLLIN,
            revents: 0,
        },
        libc::pollfd {
            fd: bus_fd,
            events: libc::POLLIN,
            revents: 0,
        },
        libc::pollfd {
            fd: stop_rd,
            events: libc::POLLIN,
            revents: 0,
        },
    ];
    // SAFETY: valid 4-element pollfd array on owned open fds (or -1 when masked).
    let rc = unsafe { libc::poll(fds.as_mut_ptr(), fds.len() as libc::nfds_t, -1) };
    if rc < 0 {
        if io::Error::last_os_error().kind() == io::ErrorKind::Interrupted {
            return PollWake::Continue;
        }
        return PollWake::Stop;
    }
    if fds[3].revents != 0 {
        return PollWake::Stop;
    }
    if (fds[0].revents & (libc::POLLERR | libc::POLLNVAL)) != 0 {
        return PollWake::Stop;
    }
    if (fds[0].revents & libc::POLLHUP) != 0 {
        if is_peer_write_closed(svc_end) {
            return PollWake::Stop;
        }
        *peer_read_eof = true;
    }
    if !*peer_read_eof && (fds[0].revents & libc::POLLIN) != 0 {
        let mut byte = [0u8; 1];
        // SAFETY: non-blocking 1-byte probe on owned socket fd. After the 1-line
        // start frame, any further client bytes are a protocol error (L3).
        let n = unsafe {
            libc::recv(
                svc_end.as_raw_fd(),
                byte.as_mut_ptr().cast(),
                byte.len(),
                libc::MSG_DONTWAIT,
            )
        };
        if n > 0 {
            return PollWake::ProtocolError;
        } else if n == 0 {
            if is_peer_write_closed(svc_end) {
                return PollWake::Stop;
            }
            *peer_read_eof = true;
        } else {
            let e = io::Error::last_os_error();
            if e.kind() != io::ErrorKind::WouldBlock && e.kind() != io::ErrorKind::Interrupted {
                return PollWake::Stop;
            }
        }
    }
    PollWake::Events {
        fs_ready: fds[1].revents != 0,
        bus_ready: fds[2].revents != 0,
    }
}

enum PollWake {
    Stop,
    ProtocolError,
    Continue,
    Events { fs_ready: bool, bus_ready: bool },
}

#[allow(clippy::too_many_arguments)]
fn run_transcript_tailer(
    svc_end: UnixStream,
    stop_rd: OwnedFd,
    stop: Arc<AtomicBool>,
    own_host: String,
    agent: String,
    svc: Arc<AgentService>,
    bus: Option<Conn>,
    max_line_bytes: usize,
    #[cfg(test)] hooks: TailerTestHooks,
) {
    let mut out = OutQueue::default();

    // 1. Read and validate the 1-line JSON `TranscriptStreamStart` frame.
    let start_line = match read_header_line(&svc_end, MAX_START_LINE, stop_rd.as_raw_fd(), &stop) {
        HeaderRead::Line { line, leftover } => {
            if !leftover.is_empty() {
                send_protocol_error_and_close(&svc_end, &mut out, stop_rd.as_raw_fd(), &stop);
                return;
            }
            line
        }
        HeaderRead::TooLong => {
            send_terminal_and_close(
                &svc_end,
                &mut out,
                TranscriptStreamFrame::Error(TranscriptStreamError {
                    code: "bad_request".into(),
                    message: format!(
                        "transcript stream start frame exceeds {MAX_START_LINE} bytes"
                    ),
                }),
                stop_rd.as_raw_fd(),
                &stop,
            );
            return;
        }
        HeaderRead::Closed => return,
    };
    let start: TranscriptStreamStart = match serde_json::from_slice(&start_line) {
        Ok(s) => s,
        Err(e) => {
            send_terminal_and_close(
                &svc_end,
                &mut out,
                TranscriptStreamFrame::Error(TranscriptStreamError {
                    code: "bad_request".into(),
                    message: format!("invalid transcript stream start frame: {e}"),
                }),
                stop_rd.as_raw_fd(),
                &stop,
            );
            return;
        }
    };
    if start.from < -1 {
        send_terminal_and_close(
            &svc_end,
            &mut out,
            TranscriptStreamFrame::Error(TranscriptStreamError {
                code: "bad_request".into(),
                message: format!(
                    "transcript stream's from ({}) must be -1 or more",
                    start.from
                ),
            }),
            stop_rd.as_raw_fd(),
            &stop,
        );
        return;
    }
    if start.from_seq < -1 {
        send_terminal_and_close(
            &svc_end,
            &mut out,
            TranscriptStreamFrame::Error(TranscriptStreamError {
                code: "bad_request".into(),
                message: format!(
                    "transcript stream's from_seq ({}) must be -1 or more",
                    start.from_seq
                ),
            }),
            stop_rd.as_raw_fd(),
            &stop,
        );
        return;
    }
    if start.from < 0 && start.from_seq >= 0 {
        send_terminal_and_close(
            &svc_end,
            &mut out,
            TranscriptStreamFrame::Error(TranscriptStreamError {
                code: "bad_request".into(),
                message: "transcript stream's from_seq requires a non-negative from offset".into(),
            }),
            stop_rd.as_raw_fd(),
            &stop,
        );
        return;
    }
    if start.requests {
        send_terminal_and_close(
            &svc_end,
            &mut out,
            TranscriptStreamFrame::Error(TranscriptStreamError {
                code: "bad_request".into(),
                message: "transcript stream does not serve request blobs; use local agent transcript --requests".into(),
            }),
            stop_rd.as_raw_fd(),
            &stop,
        );
        return;
    }
    let results = match Results::parse_with_label(
        if start.results.is_empty() {
            "whole"
        } else {
            &start.results
        },
        start.talk && start.results.is_empty(),
        "transcript stream's results",
    ) {
        Ok(r) => r,
        Err(e) => {
            send_terminal_and_close(
                &svc_end,
                &mut out,
                TranscriptStreamFrame::Error(TranscriptStreamError {
                    code: "bad_request".into(),
                    message: format!("{e:#}"),
                }),
                stop_rd.as_raw_fd(),
                &stop,
            );
            return;
        }
    };
    let (req_gen, req_prov) = match parse_session_token(&start.session_token) {
        Ok((g, p)) => (g.to_string(), p),
        Err(e) => {
            send_terminal_and_close(
                &svc_end,
                &mut out,
                TranscriptStreamFrame::Error(TranscriptStreamError {
                    code: "bad_request".into(),
                    message: format!("{e:#}"),
                }),
                stop_rd.as_raw_fd(),
                &stop,
            );
            return;
        }
    };
    let shape = Shape {
        talk: start.talk,
        results,
        scrub: true,
        rpc_bounded: true,
    };
    let event_cap = MAX_TRANSCRIPT_REPLY.saturating_sub(RPC_WRAPPER_RESERVE);

    // 2. Arm bus status + lifecycle wake subscriptions BEFORE inspecting store
    //    or opening the transcript file so no Stop hook, transcript switch, or
    //    agent-end transition can race setup.
    let Ok((bus_wake_rd, bus_wake_wr)) = nonblocking_pipe() else {
        return;
    };
    let bus_wake_wr = Arc::new(bus_wake_wr);
    let status_ended = Arc::new(AtomicBool::new(false));
    let lifecycle_removed = Arc::new(AtomicBool::new(false));
    let mut _subs = Vec::new();
    if let Some(nc) = &bus {
        let wr = Arc::clone(&bus_wake_wr);
        let ended = Arc::clone(&status_ended);
        if let Ok(sub) = nc.subscribe_callback(&subject_status(&own_host, &agent), move |m| {
            if let Ok(ev) = decode_status_event(&m)
                && ev.status == discovery::STATUS_ENDED
            {
                ended.store(true, Ordering::SeqCst);
            }
            wake_fd(wr.as_raw_fd());
        }) {
            _subs.push(sub);
        }
        let wr = Arc::clone(&bus_wake_wr);
        let removed = Arc::clone(&lifecycle_removed);
        if let Ok(sub) = nc.subscribe_callback(&subject_lifecycle(&own_host, &agent), move |m| {
            if let Ok(ev) = decode_agent_change(&m)
                && ev.change == AGENT_CHANGE_REMOVED
            {
                removed.store(true, Ordering::SeqCst);
            }
            wake_fd(wr.as_raw_fd());
        }) {
            _subs.push(sub);
        }
    }

    let mut peer_read_eof = false;

    // 3. Phase 1: Wait event-driven until the agent has a regular transcript
    //    file on disk (or ends before writing one).
    let (f, info, tref) = {
        let transcripts_list_path = svc.config().transcripts_path(&agent);
        let list_path_ref = Path::new(&transcripts_list_path);
        let list_dir = list_path_ref.parent().unwrap_or_else(|| Path::new("."));
        let list_name = list_path_ref.file_name();
        let mut pending_watcher: Option<(OsString, TranscriptFileWatcher)> = None;

        loop {
            if stop.load(Ordering::SeqCst) {
                return;
            }
            let refs = svc.transcripts(&agent);
            if let Some(tref) = refs.last().cloned() {
                match open_regular_transcript(&agent, &tref.path) {
                    Ok((f, info)) => break (f, info, tref),
                    Err(_)
                        if matches!(
                            std::fs::symlink_metadata(&tref.path),
                            Err(e) if e.kind() == io::ErrorKind::NotFound
                        ) =>
                    {
                        let (_, end_reason, _, _, is_ended) = store_agent_status(&svc, &agent);
                        if is_ended
                            || status_ended.load(Ordering::SeqCst)
                            || lifecycle_removed.load(Ordering::SeqCst)
                        {
                            let reason = if lifecycle_removed.load(Ordering::SeqCst) {
                                "removed".to_string()
                            } else if end_reason.is_empty() {
                                "ended".to_string()
                            } else {
                                end_reason
                            };
                            send_terminal_and_close(
                                &svc_end,
                                &mut out,
                                TranscriptStreamFrame::End(TranscriptStreamEnd { reason }),
                                stop_rd.as_raw_fd(),
                                &stop,
                            );
                            return;
                        }
                        let tpath = Path::new(&tref.path);
                        let pdir = tpath.parent().unwrap_or_else(|| Path::new("/"));
                        let watch_key = tpath.as_os_str().to_os_string();
                        if pending_watcher
                            .as_ref()
                            .is_none_or(|(k, _)| *k != watch_key)
                        {
                            match TranscriptFileWatcher::watch_dir(pdir, tpath.file_name()) {
                                Ok(w) => {
                                    pending_watcher = Some((watch_key, w));
                                    // L1: re-check immediately after installing a new
                                    // watcher to close the arm-after-check race.
                                    continue;
                                }
                                Err(e) => {
                                    send_watcher_error_and_close(
                                        &svc_end,
                                        &mut out,
                                        &agent,
                                        &e,
                                        stop_rd.as_raw_fd(),
                                        &stop,
                                    );
                                    return;
                                }
                            }
                        }
                    }
                    Err(e) => {
                        let msg = format!("{e:#}");
                        let code = if msg.contains("not a regular file") {
                            "refused"
                        } else {
                            "io"
                        };
                        send_terminal_and_close(
                            &svc_end,
                            &mut out,
                            TranscriptStreamFrame::Error(TranscriptStreamError {
                                code: code.into(),
                                message: msg,
                            }),
                            stop_rd.as_raw_fd(),
                            &stop,
                        );
                        return;
                    }
                }
            } else {
                if start.from >= 0 {
                    send_terminal_and_close(
                        &svc_end,
                        &mut out,
                        TranscriptStreamFrame::Error(TranscriptStreamError {
                            code: "bad_request".into(),
                            message: format!("agent {agent} has no transcript yet; start from -1"),
                        }),
                        stop_rd.as_raw_fd(),
                        &stop,
                    );
                    return;
                }
                let (_, end_reason, _, _, is_ended) = store_agent_status(&svc, &agent);
                if is_ended
                    || status_ended.load(Ordering::SeqCst)
                    || lifecycle_removed.load(Ordering::SeqCst)
                {
                    let reason = if lifecycle_removed.load(Ordering::SeqCst) {
                        "removed".to_string()
                    } else if end_reason.is_empty() {
                        "ended".to_string()
                    } else {
                        end_reason
                    };
                    send_terminal_and_close(
                        &svc_end,
                        &mut out,
                        TranscriptStreamFrame::End(TranscriptStreamEnd { reason }),
                        stop_rd.as_raw_fd(),
                        &stop,
                    );
                    return;
                }
                let watch_key = OsString::from(&transcripts_list_path);
                if pending_watcher
                    .as_ref()
                    .is_none_or(|(k, _)| *k != watch_key)
                {
                    match TranscriptFileWatcher::watch_dir(list_dir, list_name) {
                        Ok(w) => {
                            pending_watcher = Some((watch_key, w));
                            // L1: re-check immediately after installing a new
                            // watcher to close the arm-after-check race.
                            continue;
                        }
                        Err(e) => {
                            send_watcher_error_and_close(
                                &svc_end,
                                &mut out,
                                &agent,
                                &e,
                                stop_rd.as_raw_fd(),
                                &stop,
                            );
                            return;
                        }
                    }
                }
            }

            loop {
                let fs_fd = pending_watcher.as_ref().map_or(-1, |(_, w)| w.raw_fd());
                match poll_peer_or_wake(
                    &svc_end,
                    &mut peer_read_eof,
                    true,
                    false,
                    fs_fd,
                    bus_wake_rd.as_raw_fd(),
                    stop_rd.as_raw_fd(),
                    &stop,
                ) {
                    PollWake::Stop => return,
                    PollWake::ProtocolError => {
                        send_protocol_error_and_close(
                            &svc_end,
                            &mut out,
                            stop_rd.as_raw_fd(),
                            &stop,
                        );
                        return;
                    }
                    PollWake::Continue => {}
                    PollWake::Events {
                        fs_ready,
                        bus_ready,
                    } => {
                        let mut wake_check = false;
                        if fs_ready && let Some((_, w)) = pending_watcher.as_mut() {
                            let (relevant, dead) = w.drain();
                            if dead {
                                pending_watcher = None;
                                wake_check = true;
                            } else if relevant {
                                wake_check = true;
                            }
                        }
                        if bus_ready {
                            drain_fd(bus_wake_rd.as_raw_fd());
                            wake_check = true;
                        }
                        if wake_check {
                            break;
                        }
                    }
                }
            }
        }
    };

    // 4. Phase 2: Open validation, `session_changed` check, FS watcher setup.
    let dev = info.dev();
    let ino = info.ino();
    let end = info.len() as i64;
    let mut mtime = file_mtime(&info);
    let session_gen = make_session_gen(dev, ino, &tref.path);

    let mut boxed_reader = None;
    let reader = match resolve_reader(&svc, &mut boxed_reader, &tref.backend, &f, end, &agent) {
        Ok(r) => r,
        Err(e) => {
            send_terminal_and_close(
                &svc_end,
                &mut out,
                TranscriptStreamFrame::Error(TranscriptStreamError {
                    code: "io".into(),
                    message: format!("{e:#}"),
                }),
                stop_rd.as_raw_fd(),
                &stop,
            );
            return;
        }
    };

    // Detect transcript switch BEFORE validating `start.from` against the new file.
    if !req_gen.is_empty() && req_gen != session_gen {
        let (store_status, store_end_reason, store_status_at, store_model, _) =
            store_agent_status(&svc, &agent);
        send_terminal_and_close(
            &svc_end,
            &mut out,
            TranscriptStreamFrame::SessionChanged(TranscriptStreamSessionChanged {
                session: TranscriptSession {
                    session_id: transcript::session_id_from_path(&tref.path),
                    harness: reader.harness().to_string(),
                    size: end,
                    mtime,
                    model: store_model,
                    status: store_status,
                    end_reason: store_end_reason,
                    status_at: store_status_at,
                    ..TranscriptSession::default()
                },
                session_token: session_gen,
                from: TRANSCRIPT_OFFSET_NONE,
                scrubbed: true,
            }),
            stop_rd.as_raw_fd(),
            &stop,
        );
        return;
    }

    if let Err(e) = check_parseable(&f, end) {
        send_terminal_and_close(
            &svc_end,
            &mut out,
            TranscriptStreamFrame::Error(TranscriptStreamError {
                code: "bad_request".into(),
                message: format!("agent {agent}'s transcript is not parseable: {e:#}"),
            }),
            stop_rd.as_raw_fd(),
            &stop,
        );
        return;
    }
    if let Err(e) = check_line_start_with(&f, start.from, end, "from", None) {
        // If the caller holds a matching `session_token` and the file shrank
        // past `from`, report `session_changed` so the follower restarts cleanly.
        if !req_gen.is_empty() && start.from >= end {
            let (store_status, store_end_reason, store_status_at, store_model, _) =
                store_agent_status(&svc, &agent);
            send_terminal_and_close(
                &svc_end,
                &mut out,
                TranscriptStreamFrame::SessionChanged(TranscriptStreamSessionChanged {
                    session: TranscriptSession {
                        session_id: transcript::session_id_from_path(&tref.path),
                        harness: reader.harness().to_string(),
                        size: end,
                        mtime,
                        model: store_model,
                        status: store_status,
                        end_reason: store_end_reason,
                        status_at: store_status_at,
                        ..TranscriptSession::default()
                    },
                    session_token: session_gen,
                    from: TRANSCRIPT_OFFSET_NONE,
                    scrubbed: true,
                }),
                stop_rd.as_raw_fd(),
                &stop,
            );
            return;
        }
        send_terminal_and_close(
            &svc_end,
            &mut out,
            TranscriptStreamFrame::Error(TranscriptStreamError {
                code: "bad_request".into(),
                message: format!("{e:#}"),
            }),
            stop_rd.as_raw_fd(),
            &stop,
        );
        return;
    }

    // Arm the file watcher BEFORE reading so no append or `/clear` switch can
    // slip past catch-up. Fail loudly on watcher setup errors (L2).
    let list_path_buf = std::path::PathBuf::from(svc.config().transcripts_path(&agent));
    let mut watcher =
        match TranscriptFileWatcher::watch_file(Path::new(&tref.path), &f, &list_path_buf) {
            Ok(w) => w,
            Err(e) => {
                send_watcher_error_and_close(
                    &svc_end,
                    &mut out,
                    &agent,
                    &e,
                    stop_rd.as_raw_fd(),
                    &stop,
                );
                return;
            }
        };

    let reader_prov = if start.from >= 0 && reader.harness() == discovery::HARNESS_CLAUDE {
        req_prov
    } else {
        None
    };

    // Only reuse an `OP_TRANSCRIPT` checkpoint when resuming on a whole-line
    // boundary (`from_seq < 0`); mid-line `(at, seq)` resume must re-parse the
    // line at `start.from` so its remaining events (`seq > from_seq`) emit cleanly.
    let (
        mut p,
        mut finals,
        mut turn,
        mut turn_at,
        mut stop_at,
        mut active_pending,
        mut off,
        mut head_sample,
        mut tail_sample,
        mut tail_end_at,
        mut seeded_cursor,
    ) = match if start.from >= 0 && start.from_seq < 0 {
        take_checkpoint_for_follow(
            dev,
            ino,
            start.from,
            start.talk,
            results,
            &reader_prov,
            &f,
            end,
        )
    } else {
        None
    } {
        Some(cp) => {
            let after = cp.after_pos_at;
            (
                cp.parser,
                cp.finals,
                cp.turn,
                cp.turn_at,
                cp.stop_at,
                cp.active_pending,
                after,
                cp.head,
                cp.tail,
                after,
                true,
            )
        }
        None => {
            let mut popts = transcript::file_options(reader.harness(), &tref.path);
            popts.requests = false;
            popts.slim_rewind = true;
            (
                reader.new_parser(popts),
                Finals::new(),
                None,
                None,
                Time::zero(),
                None,
                0i64,
                Vec::new(),
                Vec::new(),
                0i64,
                false,
            )
        }
    };

    let current_token =
        |active_pending: &Option<(String, String, PendingProvisional)>, stop_at: Time| -> String {
            let cur = if let Some((_, _, ref pend)) = *active_pending {
                Some(ProvisionalCursor {
                    pending: Some(pend.clone()),
                    stop_ns: time_to_unix_nanos(stop_at),
                })
            } else if !stop_at.is_zero() {
                Some(ProvisionalCursor {
                    pending: None,
                    stop_ns: time_to_unix_nanos(stop_at),
                })
            } else {
                None
            };
            format_session_token(&session_gen, cur.as_ref())
        };

    // Emit the opening `"session"` line FIRST before any `"event"` line (required
    // by `docs/EVENTS.md` and `glyph3d-rs` `AgentSession::apply_line`).
    let mut last_session_key = {
        let (store_status, store_end_reason, store_status_at, store_model, _) =
            store_agent_status(&svc, &agent);
        let opening_session = build_transcript_session(
            &p,
            &tref.path,
            reader.harness(),
            end,
            mtime,
            &store_status,
            &store_end_reason,
            store_status_at,
            &store_model,
        );
        let tok = format_session_token(&session_gen, reader_prov.as_ref());
        let key = session_dedup_key(&opening_session, &tok);
        out.push_frame(&TranscriptStreamFrame::Session(TranscriptStreamSession {
            session: opening_session,
            session_token: tok,
            scrubbed: true,
        }));
        key
    };

    let mut read_buf = vec![0u8; 64 << 10];
    let mut scanner = BoundedLineScanner::new(max_line_bytes);
    let mut need_disk_check = true;
    let mut need_rearm_watch = false;
    #[cfg(test)]
    let mut backpressured_reported = false;

    // 5. Event-driven tail loop (zero poll intervals, zero sleeps).
    loop {
        if stop.load(Ordering::SeqCst) {
            return;
        }
        if matches!(flush_out(&svc_end, &mut out), FlushStatus::Closed) {
            return;
        }

        let mut more_disk_work = false;
        if need_disk_check && out.total_bytes < OUT_HIGH_WATER {
            need_disk_check = false;
            #[cfg(test)]
            {
                backpressured_reported = false;
            }
            #[cfg(test)]
            if let Some(ref cycles) = hooks.disk_cycles {
                cycles.fetch_add(1, Ordering::Relaxed);
            }

            // 5a. Check for transcript switch via store.
            if let Some(latest_ref) = svc.transcripts(&agent).last()
                && latest_ref.path != tref.path
            {
                let frame =
                    quick_switch_frame(&svc, &agent, &latest_ref.path, &latest_ref.backend, None);
                send_terminal_and_close(&svc_end, &mut out, frame, stop_rd.as_raw_fd(), &stop);
                return;
            }

            // 5b. Check file existence, regular-file type (no symlinks),
            //     identity `(dev, ino)`, size, and head/tail integrity.
            let md = match std::fs::symlink_metadata(&tref.path) {
                Ok(m) if !m.file_type().is_file() => {
                    send_terminal_and_close(
                        &svc_end,
                        &mut out,
                        TranscriptStreamFrame::Error(TranscriptStreamError {
                            code: "refused".into(),
                            message: format!("transcript for agent {agent} is not a regular file"),
                        }),
                        stop_rd.as_raw_fd(),
                        &stop,
                    );
                    return;
                }
                Ok(m) => m,
                Err(e) if e.kind() == io::ErrorKind::NotFound => {
                    send_terminal_and_close(
                        &svc_end,
                        &mut out,
                        TranscriptStreamFrame::Error(TranscriptStreamError {
                            code: "not_found".into(),
                            message: format!("agent {agent}'s transcript file was removed"),
                        }),
                        stop_rd.as_raw_fd(),
                        &stop,
                    );
                    return;
                }
                Err(e) => {
                    send_terminal_and_close(
                        &svc_end,
                        &mut out,
                        TranscriptStreamFrame::Error(TranscriptStreamError {
                            code: "io".into(),
                            message: format!(
                                "can't stat transcript for agent {agent}: {}",
                                errno_text(&e)
                            ),
                        }),
                        stop_rd.as_raw_fd(),
                        &stop,
                    );
                    return;
                }
            };
            if md.dev() != dev || md.ino() != ino {
                let frame = quick_switch_frame(&svc, &agent, &tref.path, &tref.backend, None);
                send_terminal_and_close(&svc_end, &mut out, frame, stop_rd.as_raw_fd(), &stop);
                return;
            }
            let mut cur_len = md.len() as i64;
            mtime = file_mtime(&md);
            if need_rearm_watch {
                match TranscriptFileWatcher::watch_file(Path::new(&tref.path), &f, &list_path_buf) {
                    Ok(w) => {
                        watcher = w;
                        need_rearm_watch = false;
                    }
                    Err(e) => {
                        send_watcher_error_and_close(
                            &svc_end,
                            &mut out,
                            &agent,
                            &e,
                            stop_rd.as_raw_fd(),
                            &stop,
                        );
                        return;
                    }
                }
                // Refresh size/mtime after arming the replacement watch so no
                // write between `symlink_metadata` and re-arm can slip past.
                if let Ok(md2) = f.metadata() {
                    cur_len = md2.len() as i64;
                    mtime = file_mtime(&md2);
                }
            }
            let read_to = p.pos().at + scanner.buffered_bytes() as i64;
            if cur_len < read_to || head_tail_mutated(&f, &head_sample, &tail_sample, tail_end_at) {
                let frame = quick_switch_frame(
                    &svc,
                    &agent,
                    &tref.path,
                    &tref.backend,
                    Some(session_gen.clone()),
                );
                send_terminal_and_close(&svc_end, &mut out, frame, stop_rd.as_raw_fd(), &stop);
                return;
            }

            // 5c. Read appended bytes in 64 KiB chunks until EOF or backpressure high-water.
            while off < cur_len && out.total_bytes < OUT_HIGH_WATER {
                if stop.load(Ordering::SeqCst) {
                    return;
                }
                let want = (read_buf.len() as i64).min(cur_len - off) as usize;
                let (n, err) = read_at_full(&f, &mut read_buf[..want], off as u64);
                if let Some(e) = err {
                    send_terminal_and_close(
                        &svc_end,
                        &mut out,
                        TranscriptStreamFrame::Error(TranscriptStreamError {
                            code: "io".into(),
                            message: format!(
                                "can't read transcript for agent {agent}: {}",
                                errno_text(&e)
                            ),
                        }),
                        stop_rd.as_raw_fd(),
                        &stop,
                    );
                    return;
                }
                if n == 0 {
                    break;
                }
                off += n as i64;

                let mut slice = &read_buf[..n];
                while let Some(step) = scanner.next_step(&mut slice) {
                    match step {
                        ScannedLine::Oversized(line_len) => {
                            let pos = p.skip_raw_line(line_len);
                            refresh_head_tail(
                                &f,
                                p.pos().at,
                                &mut head_sample,
                                &mut tail_sample,
                                &mut tail_end_at,
                            );
                            if !should_skip_event(start.from, start.from_seq, pos.at, pos.seq) {
                                let map = omitted_raw_line_marker(pos, line_len, turn.as_ref());
                                out.push_frame(&TranscriptStreamFrame::Event(map));
                            }
                        }
                        ScannedLine::Line(raw_line) => {
                            let line_start_at = p.pos().at;
                            seed_provisional_cursor_at(
                                &mut seeded_cursor,
                                reader_prov.as_ref(),
                                line_start_at,
                                turn.as_ref(),
                                &mut finals,
                                &mut stop_at,
                                &mut active_pending,
                            );
                            let events = p.feed(&raw_line);
                            refresh_head_tail(
                                &f,
                                p.pos().at,
                                &mut head_sample,
                                &mut tail_sample,
                                &mut tail_end_at,
                            );
                            let abandon_suffix = abandon_suffix_start(&events);
                            for (idx, raw) in events.into_iter().enumerate() {
                                let e =
                                    merge_and_track_turn(&mut finals, raw, &mut turn, &mut turn_at);
                                if should_skip_event(start.from, start.from_seq, e.at, e.seq) {
                                    continue;
                                }
                                if let Some(ev) = shape_parsed_event(e, idx, abandon_suffix, &shape)
                                {
                                    let map = event_to_bounded_map(ev, event_cap);
                                    out.push_frame(&TranscriptStreamFrame::Event(map));
                                }
                            }
                        }
                    }
                }
            }

            if off < cur_len {
                more_disk_work = true;
                need_disk_check = true;
            } else {
                // Reached current EOF: apply deferred idle cursor seeding and
                // clear `active_pending` once confirmed.
                seed_provisional_cursor_at(
                    &mut seeded_cursor,
                    reader_prov.as_ref(),
                    p.pos().at,
                    turn.as_ref(),
                    &mut finals,
                    &mut stop_at,
                    &mut active_pending,
                );
                if let Some((ref pid, ref id, _)) = active_pending
                    && !finals.has_waiting(pid, id)
                {
                    active_pending = None;
                }

                // Check Claude Stop-hook provisional reply (emits event FIRST,
                // then updated session with new HMAC `session_token` IMMEDIATELY AFTER).
                if reader.harness() == discovery::HARNESS_CLAUDE
                    && let Some((prov, raw_text, prompt_id, updated_at)) =
                        provisional_event_for_store(
                            svc.storage(),
                            &agent,
                            &tref.path,
                            &mut finals,
                            &p,
                            turn.as_ref(),
                            turn_at,
                            &mut stop_at,
                        )
                {
                    let prov_id = prov.id.clone();
                    let prov_pos_at = prov.at;
                    let n = transcript::final_id_index(&prov_id).unwrap_or(0);
                    let text_hash = transcript::provisional_text_hash(&raw_text);
                    active_pending = Some((
                        prompt_id,
                        prov_id,
                        PendingProvisional {
                            pos_at: prov_pos_at,
                            n,
                            text_hash,
                        },
                    ));
                    stop_at = updated_at;
                    if let Some(shaped) = shape.apply(prov) {
                        let map = event_to_bounded_map(shaped, event_cap);
                        out.push_frame(&TranscriptStreamFrame::Event(map));
                    }
                }

                // Emit updated `"session"` frame whenever session metadata or
                // `session_token` changed.
                let (store_status, store_end_reason, store_status_at, store_model, store_ended) =
                    store_agent_status(&svc, &agent);
                let is_ended = store_ended
                    || status_ended.load(Ordering::SeqCst)
                    || lifecycle_removed.load(Ordering::SeqCst);
                let eff_status = if is_ended {
                    discovery::STATUS_ENDED.to_string()
                } else {
                    store_status
                };
                let eff_end_reason = if lifecycle_removed.load(Ordering::SeqCst) {
                    "removed".to_string()
                } else if is_ended && store_end_reason.is_empty() {
                    "ended".to_string()
                } else {
                    store_end_reason
                };
                let cur_session = build_transcript_session(
                    &p,
                    &tref.path,
                    reader.harness(),
                    cur_len,
                    mtime,
                    &eff_status,
                    &eff_end_reason,
                    store_status_at,
                    &store_model,
                );
                let tok = current_token(&active_pending, stop_at);
                let key = session_dedup_key(&cur_session, &tok);
                if key != last_session_key {
                    last_session_key = key;
                    out.push_frame(&TranscriptStreamFrame::Session(TranscriptStreamSession {
                        session: cur_session,
                        session_token: tok,
                        scrubbed: true,
                    }));
                }

                // If the agent ended or was removed, double-check file length
                // once so a concurrent final write is never clipped, then emit
                // explicit `{"type":"end"}` and flush cleanly to EOF (`FIN`).
                if is_ended {
                    let grew = std::fs::symlink_metadata(&tref.path).is_ok_and(|m| {
                        m.file_type().is_file()
                            && m.dev() == dev
                            && m.ino() == ino
                            && m.len() as i64 > off
                    });
                    if grew {
                        more_disk_work = true;
                        need_disk_check = true;
                    } else {
                        send_terminal_and_close(
                            &svc_end,
                            &mut out,
                            TranscriptStreamFrame::End(TranscriptStreamEnd {
                                reason: eff_end_reason,
                            }),
                            stop_rd.as_raw_fd(),
                            &stop,
                        );
                        return;
                    }
                }
            }
        }

        if matches!(flush_out(&svc_end, &mut out), FlushStatus::Closed) {
            return;
        }
        if more_disk_work && out.total_bytes < OUT_HIGH_WATER {
            continue;
        }

        // 6. Park strictly event-driven in `poll(2)` (timeout = -1).
        let backpressured = out.total_bytes >= OUT_HIGH_WATER;
        if backpressured {
            need_disk_check = true;
            #[cfg(test)]
            if !backpressured_reported {
                backpressured_reported = true;
                if let Some(ref cb) = hooks.on_backpressure {
                    cb();
                }
            }
        }
        match poll_peer_or_wake(
            &svc_end,
            &mut peer_read_eof,
            out.is_empty(),
            backpressured,
            watcher.raw_fd(),
            bus_wake_rd.as_raw_fd(),
            stop_rd.as_raw_fd(),
            &stop,
        ) {
            PollWake::Stop => return,
            PollWake::ProtocolError => {
                send_protocol_error_and_close(&svc_end, &mut out, stop_rd.as_raw_fd(), &stop);
                return;
            }
            PollWake::Continue => {}
            PollWake::Events {
                fs_ready,
                bus_ready,
            } => {
                if fs_ready {
                    let (relevant, watch_dead) = watcher.drain();
                    if watch_dead {
                        need_rearm_watch = true;
                        need_disk_check = true;
                    } else if relevant {
                        need_disk_check = true;
                    }
                }
                if bus_ready {
                    drain_fd(bus_wake_rd.as_raw_fd());
                    need_disk_check = true;
                }
            }
        }
    }
}

#[cfg(test)]
#[path = "transcript_stream_test.rs"]
mod tests;
