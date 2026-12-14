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
use std::ffi::{OsStr, OsString};
use std::io;
use std::os::fd::{AsRawFd, OwnedFd, RawFd};
use std::os::unix::fs::MetadataExt;
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;
use std::time::Duration;

use agent_base::gostd::os::errno_text;
use agent_base::gostd::{filepath, strconv};
use agent_base::types::{END_FINISHED, END_PARENT};
use agent_bus::stream::StreamCloseHook;
use agent_bus::{
    AGENT_CHANGE_REMOVED, Conn, MAX_TRANSCRIPT_REPLY, ResolvedService, SessionEvent,
    StreamDialError, StreamErrorCode, TRANSCRIPT_OFFSET_NONE, TranscriptParentSession,
    TranscriptSession, TranscriptStreamEnd, TranscriptStreamError, TranscriptStreamFrame,
    TranscriptStreamSession, TranscriptStreamSessionChanged, TranscriptStreamStart,
    decode_agent_change, decode_session_event, decode_status_event, subject_lifecycle,
    subject_session, subject_status, validate_transcript_session_id,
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
use super::root::{Ctx, CtxShare};
use super::signals::nonblocking_pipe;
use super::transcript::{
    BoundedLineScanner, DEFAULT_STREAM_TAIL_BYTES, OpenTranscriptError, PendingProvisional,
    ProvisionalCursor, RPC_WRAPPER_RESERVE, ResolvedRpcTarget, Results, ScannedLine,
    SessionResolveError, Shape, TRANSCRIPT_HEAD, TRANSCRIPT_HEAD_SAMPLE, TRANSCRIPT_TAIL,
    abandon_suffix_start, build_transcript_session_with_indexed, check_line_start_with,
    check_parseable, event_to_bounded_map, format_session_token_at, harness_reader,
    make_session_gen, merge_and_track_turn, omitted_raw_line_marker,
    open_regular_transcript_checked, parse_session_token_full, provisional_event_for_store,
    read_at_full, read_tail_window, resolve_rpc_target, same_path, sanitize_remote_internal,
    seed_provisional_cursor_at, shape_parsed_event, should_skip_event, store_agent_status,
    take_checkpoint_for_follow, time_to_unix_nanos, verify_missing_parent_containment,
};

#[cfg(test)]
pub(crate) type Phase1ParkHook = Arc<dyn Fn(&Path) + Send + Sync>;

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
    /// Fired right before Phase 1 enters `poll(2)` (after installing/upgrading
    /// `pending_watcher` and re-checking disk), passing the watched directory.
    pub(crate) on_phase1_park: Option<Phase1ParkHook>,
    /// Fired right after Phase 2 successfully re-arms `watcher` (e.g., when a
    /// fallback grandparent watch upgrades to the newly created `list_dir`).
    pub(crate) on_rearm: Option<Arc<dyn Fn() + Send + Sync>>,
    /// Optional `SO_SNDBUF` override on the tailer's `svc_end` socket.
    pub(crate) svc_sndbuf: Option<libc::c_int>,
    /// Set to `true` when Phase 2 reuses a warm `OP_TRANSCRIPT` checkpoint.
    pub(crate) used_checkpoint: Option<Arc<AtomicBool>>,
}

/// Minimum socketpair buffer size (`64 KiB`) for `svc_end -> bus_end` so macOS
/// (whose XNU `AF_UNIX` `SOCK_STREAM` default `sendspace`/`recvspace` is 8 KiB)
/// matches `splice_local_stream`'s `BUF_CAP` and does not stall short final
/// bursts in `drain_and_close`.
const MIN_TAIL_SOCK_BUF: libc::c_int = 64 * 1024;

fn raise_unix_sock_buf(fd: RawFd, opt: libc::c_int, min_bytes: libc::c_int) {
    let mut cur: libc::c_int = 0;
    let mut len = std::mem::size_of::<libc::c_int>() as libc::socklen_t;
    // SAFETY: valid owned socket fd and c_int output buffer.
    let ok = unsafe {
        libc::getsockopt(
            fd,
            libc::SOL_SOCKET,
            opt,
            (&raw mut cur).cast(),
            &raw mut len,
        ) == 0
    };
    if !ok || cur < min_bytes {
        // SAFETY: valid owned socket fd and c_int buffer size option.
        unsafe {
            libc::setsockopt(
                fd,
                libc::SOL_SOCKET,
                opt,
                (&raw const min_bytes).cast(),
                std::mem::size_of::<libc::c_int>() as libc::socklen_t,
            );
        }
    }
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

/// Which stream service target was dialed on `stream.sock`.
pub(crate) enum StreamTargetKind {
    /// `transcript/<agent>`: store-registered agent's current session (or a
    /// session owned by `<agent>` when `TranscriptStreamStart::session_id` is set).
    Agent(String),
    /// `transcript-session/<id>`: exact indexed session `<id>` on this host.
    Session(String),
}

enum TailerInit {
    Agent {
        agent: String,
    },
    Session {
        dialed_id: String,
        target: Box<ResolvedRpcTarget>,
    },
}

fn make_quiet_ctx(ctx_share: &Option<CtxShare>, svc: &Arc<AgentService>) -> Ctx {
    match ctx_share {
        Some(share) => share.quiet_ctx_with_service(Arc::clone(svc)),
        None => Ctx::quiet_from_service(Arc::clone(svc)),
    }
}

#[cfg(test)]
#[allow(dead_code)]
pub(crate) fn open_transcript_stream_with_line_cap(
    own_host: String,
    agent: String,
    svc: Arc<AgentService>,
    bus: Option<Conn>,
    max_line_bytes: usize,
    audit_on_close: Option<StreamCloseHook>,
    hooks: TailerTestHooks,
) -> Result<ResolvedService, StreamDialError> {
    open_transcript_stream_target(
        own_host,
        StreamTargetKind::Agent(agent),
        false,
        svc,
        None,
        bus,
        max_line_bytes,
        audit_on_close,
        hooks,
    )
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn open_transcript_stream_target(
    own_host: String,
    kind: StreamTargetKind,
    is_remote: bool,
    svc: Arc<AgentService>,
    ctx_share: Option<CtxShare>,
    bus: Option<Conn>,
    max_line_bytes: usize,
    audit_on_close: Option<StreamCloseHook>,
    #[cfg(test)] hooks: TailerTestHooks,
) -> Result<ResolvedService, StreamDialError> {
    let init = match kind {
        StreamTargetKind::Agent(agent) => {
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
            TailerInit::Agent { agent }
        }
        StreamTargetKind::Session(session_id) => {
            if let Err(e) = validate_transcript_session_id(&session_id) {
                return Err(StreamDialError::new(
                    StreamErrorCode::BadRequest,
                    format!("{e}"),
                ));
            }
            let qctx = make_quiet_ctx(&ctx_share, &svc);
            let target = resolve_rpc_target(&qctx, "", &session_id, true, is_remote)
                .map_err(|e| e.into_stream_error_for(is_remote, "resolve"))?;
            TailerInit::Session {
                dialed_id: session_id,
                target: Box::new(target),
            }
        }
    };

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
    raise_unix_sock_buf(svc_end.as_raw_fd(), libc::SO_SNDBUF, MIN_TAIL_SOCK_BUF);
    raise_unix_sock_buf(bus_end.as_raw_fd(), libc::SO_RCVBUF, MIN_TAIL_SOCK_BUF);
    #[cfg(test)]
    if let Some(sz) = hooks.svc_sndbuf {
        // SAFETY: valid owned UnixStream fd and c_int SO_SNDBUF size.
        unsafe {
            libc::setsockopt(
                svc_end.as_raw_fd(),
                libc::SOL_SOCKET,
                libc::SO_SNDBUF,
                (&raw const sz).cast(),
                std::mem::size_of::<libc::c_int>() as libc::socklen_t,
            );
        }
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
                init,
                is_remote,
                svc,
                ctx_share,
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

#[allow(clippy::too_many_arguments)]
fn send_watcher_error_and_close(
    sock: &UnixStream,
    out: &mut OutQueue,
    label: &str,
    err: &io::Error,
    is_remote: bool,
    stop_rd: RawFd,
    stop: &AtomicBool,
) {
    eprintln!(
        "agent bus: transcript stream watcher failed for {label}: {}",
        errno_text(err)
    );
    let (code, message) = if err.raw_os_error() == Some(libc::ELOOP) {
        (
            "refused",
            format!("transcript for {label} is not a regular file"),
        )
    } else if err.kind() == io::ErrorKind::NotFound {
        (
            "not_found",
            format!("{label}'s transcript file is not available"),
        )
    } else {
        (
            "io",
            sanitize_remote_internal(
                is_remote,
                label,
                format!("can't watch transcript for {label}: {}", errno_text(err)),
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

/// Walks up from `dir` to the deepest existing directory, returning
/// `(existing_dir, filter_name, fallback_child)`:
/// - If `dir.is_dir()` is true: `(dir, target_name, None)`.
/// - Otherwise: walks up until an existing ancestor is found and returns
///   `(ancestor, Some(missing_child_name), Some(missing_child_path))`.
///   Watching `ancestor` for `missing_child_name` sets `watch_dead` as soon as
///   `missing_child_path` appears (and `needs_upgrade()` catches creation that
///   raced ahead of watch installation) so the caller upgrades to the real dir.
#[cfg(any(target_os = "linux", target_os = "macos"))]
fn resolve_watch_dir<'a>(
    dir: &'a Path,
    target_name: Option<&'a OsStr>,
) -> (&'a Path, Option<OsString>, Option<std::path::PathBuf>) {
    if dir.is_dir() {
        return (dir, target_name.map(OsStr::to_os_string), None);
    }
    let mut cur = dir;
    while let Some(parent) = cur.parent() {
        if parent.as_os_str().is_empty() {
            break;
        }
        if parent.is_dir() {
            return (
                parent,
                cur.file_name().map(OsStr::to_os_string),
                Some(cur.to_path_buf()),
            );
        }
        cur = parent;
    }
    (
        Path::new("/"),
        cur.file_name().map(OsStr::to_os_string),
        Some(cur.to_path_buf()),
    )
}

/// Process-wide shared Linux `inotify` demultiplexer:
/// - Uses ONE `inotify` instance across all active transcript tailers so up to
///   128+ concurrent tailers never exhaust `fs.inotify.max_user_instances`
///   (Linux default: 128).
/// - Filters directory events by target filename BEFORE waking any tailer pipe,
///   so unrelated writes in `<log_dir>` (~765 entries on a busy hub) never wake
///   parked tailers at all.
/// - Watches transcript file paths with `IN_DONT_FOLLOW` so symlink swaps never
///   dereference a symlink target (and `lstat` rejects non-regular files with
///   `ELOOP` / `refused`).
/// - Serializes `inotify_add_watch` / `inotify_rm_watch` via `op_lock` outside
///   `table`, keeping `demux_loop` completely unblocked during path lookups, and
///   tracks pending `inotify_rm_watch` `IN_IGNORED` drains so a stale `IN_IGNORED`
///   cannot remove a newly re-added watch on `wd` reuse.
#[cfg(target_os = "linux")]
mod linux_inotify {
    use std::collections::HashMap;
    use std::ffi::{CString, OsStr, OsString};
    use std::io;
    use std::os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd};
    use std::os::unix::ffi::OsStrExt;
    use std::path::{Path, PathBuf};
    use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU64, Ordering};
    use std::sync::{Arc, Mutex};

    use super::super::bus_sock::{drain_fd, wake_fd};
    use super::super::signals::nonblocking_pipe;
    use super::resolve_watch_dir;

    const FLAG_RELEVANT: u8 = 1;
    const FLAG_DEAD: u8 = 2;

    struct WatchSub {
        id: u64,
        filter_name: Option<OsString>,
        /// When true (fallback watch on an ancestor of a not-yet-created dir),
        /// any match sets `FLAG_DEAD` so the tailer upgrades onto the real dir.
        upgrade_on_match: bool,
        wake_wr: Arc<OwnedFd>,
        flags: Arc<AtomicU8>,
    }

    struct WatchSlot {
        subs: Vec<WatchSub>,
    }

    #[derive(Default)]
    struct TableState {
        slots: HashMap<libc::c_int, WatchSlot>,
        /// Count of in-flight `inotify_rm_watch` removals per `wd` whose kernel
        /// `IN_IGNORED` event has not yet been drained by `demux_loop`.
        pending_rm_ignored: HashMap<libc::c_int, u32>,
    }

    struct SharedInotify {
        fd: OwnedFd,
        next_id: AtomicU64,
        dead: AtomicBool,
        /// Serializes `inotify_add_watch` and `inotify_rm_watch` without
        /// blocking `demux_loop` (which only acquires `table`). Lock order is
        /// always `op_lock` -> `table`.
        op_lock: Mutex<()>,
        table: Mutex<TableState>,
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
                op_lock: Mutex::new(()),
                table: Mutex::new(TableState::default()),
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
            upgrade_on_match: bool,
            wake_wr: Arc<OwnedFd>,
            flags: Arc<AtomicU8>,
        ) -> io::Result<(libc::c_int, u64)> {
            let cpath = CString::new(path.as_os_str().as_bytes())
                .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "path contains NUL"))?;
            let _op = self
                .op_lock
                .lock()
                .map_err(|_| io::Error::other("inotify op lock poisoned"))?;
            if self.dead.load(Ordering::Acquire) {
                return Err(io::Error::other("shared inotify watcher stopped"));
            }
            // SAFETY: valid open inotify fd and NUL-terminated path; IN_MASK_ADD
            // preserves existing subscribers' bits when two watchers share a wd.
            // Runs outside `table.lock()` so VFS path lookup never stalls `demux_loop`.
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
            let mut table = self
                .table
                .lock()
                .map_err(|_| io::Error::other("inotify table lock poisoned"))?;
            let slot = table
                .slots
                .entry(wd)
                .or_insert_with(|| WatchSlot { subs: Vec::new() });
            slot.subs.push(WatchSub {
                id,
                filter_name,
                upgrade_on_match,
                wake_wr,
                flags,
            });
            Ok((wd, id))
        }

        fn remove_watch(&self, wd: libc::c_int, id: u64) {
            let Ok(_op) = self.op_lock.lock() else {
                return;
            };
            let remove_wd = {
                let Ok(mut table) = self.table.lock() else {
                    return;
                };
                let empty = if let Some(slot) = table.slots.get_mut(&wd) {
                    slot.subs.retain(|s| s.id != id);
                    slot.subs.is_empty()
                } else {
                    false
                };
                if empty {
                    table.slots.remove(&wd);
                    *table.pending_rm_ignored.entry(wd).or_insert(0) += 1;
                }
                empty
            };
            if remove_wd {
                // SAFETY: valid open inotify fd and watch descriptor.
                let rc = unsafe { libc::inotify_rm_watch(self.fd.as_raw_fd(), wd) };
                if rc < 0
                    && let Ok(mut table) = self.table.lock()
                    && let Some(cnt) = table.pending_rm_ignored.get_mut(&wd)
                {
                    *cnt = cnt.saturating_sub(1);
                    if *cnt == 0 {
                        table.pending_rm_ignored.remove(&wd);
                    }
                }
            }
        }

        fn fail_all_dead(&self) {
            self.dead.store(true, Ordering::Release);
            let Ok(mut table) = self.table.lock() else {
                return;
            };
            for slot in table.slots.values() {
                for sub in &slot.subs {
                    let prev = sub
                        .flags
                        .fetch_or(FLAG_RELEVANT | FLAG_DEAD, Ordering::SeqCst);
                    if prev == 0 {
                        wake_fd(sub.wake_wr.as_raw_fd());
                    }
                }
            }
            table.slots.clear();
            table.pending_rm_ignored.clear();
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
                    for slot in table.slots.values() {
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
                if (ev.mask & libc::IN_IGNORED) != 0 {
                    // Consume any `IN_IGNORED` generated by our own prior
                    // `inotify_rm_watch` without disturbing a newly re-added
                    // watch if the kernel reused `ev.wd`.
                    if let Some(cnt) = table.pending_rm_ignored.get_mut(&ev.wd)
                        && *cnt > 0
                    {
                        *cnt -= 1;
                        if *cnt == 0 {
                            table.pending_rm_ignored.remove(&ev.wd);
                        }
                        off += step;
                        continue;
                    }
                }
                let name_slice = &buf[off + hdr_size..off + step];
                let end = name_slice
                    .iter()
                    .position(|&b| b == 0)
                    .unwrap_or(name_slice.len());
                let ev_name = &name_slice[..end];

                let is_dead = (ev.mask & WATCH_DEAD_MASK) != 0;
                if let Some(slot) = table.slots.get(&ev.wd) {
                    for sub in &slot.subs {
                        let matched = is_dead
                            || sub
                                .filter_name
                                .as_ref()
                                .is_none_or(|want| ev_name == want.as_bytes());
                        if matched {
                            let bits = if is_dead || sub.upgrade_on_match {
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
                    table.slots.remove(&ev.wd);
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
        /// When watching an ancestor of a missing directory, holds the missing
        /// child path so `needs_upgrade()` catches creation that raced ahead of
        /// `inotify_add_watch`.
        fallback_child: Option<PathBuf>,
        #[cfg(test)]
        watched_dir: PathBuf,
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
                fallback_child: None,
                #[cfg(test)]
                watched_dir: PathBuf::new(),
                watch_dead: false,
            })
        }

        fn add(
            &mut self,
            path: &Path,
            mask: u32,
            filter_name: Option<OsString>,
            upgrade_on_match: bool,
        ) -> io::Result<()> {
            let h = self.shared.add_watch(
                path,
                mask,
                filter_name,
                upgrade_on_match,
                Arc::clone(&self.wake_wr),
                Arc::clone(&self.flags),
            )?;
            self.handles.push(h);
            Ok(())
        }

        pub(super) fn watch_dir(dir: &Path, target_name: Option<&OsStr>) -> io::Result<Self> {
            let (watch_dir, filter_name, fallback_child) = resolve_watch_dir(dir, target_name);
            let is_fallback = fallback_child.is_some();
            let mut w = Self::new_empty()?;
            w.fallback_child = fallback_child;
            #[cfg(test)]
            {
                w.watched_dir = watch_dir.to_path_buf();
            }
            w.add(
                watch_dir,
                libc::IN_CREATE
                    | libc::IN_MOVED_TO
                    | libc::IN_MODIFY
                    | libc::IN_CLOSE_WRITE
                    | libc::IN_DELETE_SELF
                    | libc::IN_MOVE_SELF,
                filter_name,
                is_fallback,
            )?;
            Ok(w)
        }

        pub(super) fn watch_file(
            path: &Path,
            _open_file: &std::fs::File,
            aux_path: Option<&Path>,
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
                false,
            )?;
            let md = std::fs::symlink_metadata(path)?;
            if !md.file_type().is_file() {
                return Err(io::Error::from_raw_os_error(libc::ELOOP));
            }
            if let Some(parent) = path.parent() {
                // Include `IN_DELETE` and `IN_MOVED_FROM` (filtered to
                // `path.file_name()`): on Linux, `vfs_unlink` emits `IN_ATTRIB`
                // on the open file inode *before* `d_delete` unhashes the
                // dentry, whereas `IN_DELETE` / `IN_MOVED_FROM` on `parent`
                // fire *after* the directory entry is removed/moved so a wake
                // racing ahead of `d_delete` can never park forever.
                w.add(
                    parent,
                    libc::IN_CREATE
                        | libc::IN_DELETE
                        | libc::IN_MOVED_FROM
                        | libc::IN_MOVED_TO
                        | libc::IN_DELETE_SELF
                        | libc::IN_MOVE_SELF,
                    path.file_name().map(OsStr::to_os_string),
                    false,
                )?;
            }
            // Optional auxiliary file watch (`<log_dir>/<agent>.transcripts`,
            // Claude `<subagent>.meta.json`, or agy subagent descriptor),
            // filtered to the exact filename so unrelated sibling writes never
            // wake parked tailers. If the parent directory does not exist yet,
            // watch its nearest existing ancestor with `upgrade_on_match = true`.
            if let Some(aux_path) = aux_path
                && let Some(aux_dir) = aux_path.parent()
            {
                let (watch_dir, filter_name, fallback_child) =
                    resolve_watch_dir(aux_dir, aux_path.file_name());
                let is_fallback = fallback_child.is_some();
                w.fallback_child = fallback_child;
                w.add(
                    watch_dir,
                    libc::IN_CREATE
                        | libc::IN_MOVED_TO
                        | libc::IN_MODIFY
                        | libc::IN_CLOSE_WRITE
                        | libc::IN_DELETE_SELF
                        | libc::IN_MOVE_SELF,
                    filter_name,
                    is_fallback,
                )?;
            }
            Ok(w)
        }

        pub(super) fn raw_fd(&self) -> RawFd {
            self.wake_rd.as_raw_fd()
        }

        #[cfg(test)]
        pub(super) fn watched_dir(&self) -> &Path {
            &self.watched_dir
        }

        /// True when a fallback ancestor watch's target directory now exists
        /// on disk (e.g., created concurrently with watch installation) and the
        /// watcher must be upgraded onto the real directory.
        pub(super) fn needs_upgrade(&self) -> bool {
            self.fallback_child.as_deref().is_some_and(Path::is_dir)
        }

        /// Drains pending wake notifications. Returns `(relevant, watch_dead)`.
        /// Drains the wake pipe BEFORE swapping `flags` to 0 so concurrent
        /// demux wakes can never be lost.
        pub(super) fn drain(&mut self) -> (bool, bool) {
            drain_fd(self.wake_rd.as_raw_fd());
            let bits = self.flags.swap(0, Ordering::SeqCst);
            if (bits & FLAG_DEAD) != 0
                || self.shared.dead.load(Ordering::Acquire)
                || self.needs_upgrade()
            {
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
    /// Target path watched via directory `watch_dir` (or missing `list_path` /
    /// missing `list_dir` ancestor watched via `list_dir_fd`) so unrelated
    /// writes in `<log_dir>` do not trigger a full cycle.
    pending_target: Option<std::path::PathBuf>,
    /// When true, `pending_target` appearing sets `watch_dead = true` so the
    /// tailer upgrades onto the newly created directory or `<agent>.transcripts`.
    upgrade_on_appear: bool,
    /// Missing directory child being waited on via an ancestor fallback watch.
    fallback_child: Option<std::path::PathBuf>,
    #[cfg(test)]
    watched_dir: std::path::PathBuf,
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
        let (watch_dir, filter_name, fallback_child) = resolve_watch_dir(dir, target_name);
        let pending_target = filter_name.map(|n| watch_dir.join(n));
        let kq_fd = Self::make_kqueue()?;
        // On macOS kqueue, EVFILT_VNODE on a directory fires on `open(O_CREAT)`
        // (entry creation) but NOT on subsequent `write(2)` to that file. When
        // waiting on a target file (e.g., `<log_dir>/<agent>.transcripts`) in an
        // existing directory:
        // - If the file already exists (e.g., created 0-byte before its first
        //   line was written), watch the file vnode directly so `write(2)` wakes
        //   Phase 1 immediately.
        // - Otherwise watch the directory with `upgrade_on_appear = true` so the
        //   moment `open(O_CREAT)` creates the file, Phase 1 upgrades onto the
        //   file vnode if it is still empty.
        let (file_fd, dir_fd, upgrade_on_appear) = if fallback_child.is_none()
            && let Some(ref target) = pending_target
        {
            match Self::open_evtonly(target, false) {
                Ok(ffd) => {
                    Self::register_vnode(kq_fd.as_raw_fd(), ffd.as_raw_fd())?;
                    (Some(ffd), None, false)
                }
                Err(e) if e.kind() == io::ErrorKind::NotFound => {
                    let dfd = Self::open_evtonly(watch_dir, false)?;
                    Self::register_vnode(kq_fd.as_raw_fd(), dfd.as_raw_fd())?;
                    (None, Some(dfd), true)
                }
                Err(e) => return Err(e),
            }
        } else {
            let dfd = Self::open_evtonly(watch_dir, false)?;
            Self::register_vnode(kq_fd.as_raw_fd(), dfd.as_raw_fd())?;
            (None, Some(dfd), fallback_child.is_some())
        };
        Ok(Self {
            file_fd,
            dir_fd,
            list_fd: None,
            list_dir_fd: None,
            kq_fd,
            file_identity: None,
            pending_target,
            upgrade_on_appear,
            fallback_child,
            #[cfg(test)]
            watched_dir: watch_dir.to_path_buf(),
            watch_dead: false,
        })
    }

    fn watch_file(
        path: &Path,
        open_file: &std::fs::File,
        aux_path: Option<&Path>,
    ) -> io::Result<Self> {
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
        // Optional auxiliary file watch (`<agent>.transcripts`, Claude
        // `<subagent>.meta.json`, or agy subagent descriptor). When it exists,
        // watch its own vnode so unrelated sibling writes never fire wakes.
        let (list_fd, list_dir_fd, pending_target, upgrade_on_appear, fallback_child) =
            match aux_path {
                Some(aux_path) => match Self::open_evtonly(aux_path, false) {
                    Ok(lfd) => {
                        Self::register_vnode(kq_fd.as_raw_fd(), lfd.as_raw_fd())?;
                        (Some(lfd), None, None, false, None)
                    }
                    Err(e) if e.kind() == io::ErrorKind::NotFound => {
                        if let Some(aux_dir) = aux_path.parent() {
                            let (watch_dir, filter_name, fb) =
                                resolve_watch_dir(aux_dir, aux_path.file_name());
                            let ldfd = Self::open_evtonly(watch_dir, false)?;
                            Self::register_vnode(kq_fd.as_raw_fd(), ldfd.as_raw_fd())?;
                            let target = filter_name.map(|n| watch_dir.join(n));
                            (None, Some(ldfd), target, true, fb)
                        } else {
                            (None, None, None, false, None)
                        }
                    }
                    Err(e) => return Err(e),
                },
                None => (None, None, None, false, None),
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
            upgrade_on_appear,
            fallback_child,
            #[cfg(test)]
            watched_dir: path
                .parent()
                .unwrap_or_else(|| Path::new("/"))
                .to_path_buf(),
            watch_dead: false,
        })
    }

    fn raw_fd(&self) -> RawFd {
        self.kq_fd.as_raw_fd()
    }

    #[cfg(test)]
    fn watched_dir(&self) -> &Path {
        &self.watched_dir
    }

    fn needs_upgrade(&self) -> bool {
        self.fallback_child.as_deref().is_some_and(Path::is_dir)
            || (self.upgrade_on_appear
                && self.fallback_child.is_none()
                && self
                    .pending_target
                    .as_deref()
                    .is_some_and(|p| std::fs::metadata(p).is_ok()))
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
                                    let can_upgrade = if self.fallback_child.is_some() {
                                        target.is_dir()
                                    } else {
                                        std::fs::metadata(target).is_ok()
                                    };
                                    if self.upgrade_on_appear && can_upgrade {
                                        self.watch_dead = true;
                                    }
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
                                let can_upgrade = if self.fallback_child.is_some() {
                                    target.is_dir()
                                } else {
                                    std::fs::metadata(target).is_ok()
                                };
                                if self.upgrade_on_appear && can_upgrade {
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
        if self.needs_upgrade() {
            self.watch_dead = true;
            relevant = true;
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
    fn watch_file(
        _path: &Path,
        _open_file: &std::fs::File,
        _aux_path: Option<&Path>,
    ) -> io::Result<Self> {
        Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "filesystem watching is not supported on this platform",
        ))
    }
    fn raw_fd(&self) -> RawFd {
        -1
    }
    #[cfg(test)]
    fn watched_dir(&self) -> &Path {
        Path::new("")
    }
    fn needs_upgrade(&self) -> bool {
        false
    }
    fn drain(&mut self) -> (bool, bool) {
        (false, false)
    }
}

// ---------------------------------------------------------------------------
// Serving tailer loop
// ---------------------------------------------------------------------------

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
    label: &str,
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
        anyhow::bail!("can't read transcript for {label}: {}", errno_text(&e));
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
    origin_at: i64,
    head_sample: &[u8],
    tail_sample: &[u8],
    tail_end_at: i64,
) -> bool {
    let origin = origin_at.max(0);
    if !head_sample.is_empty() {
        let mut got = vec![0u8; head_sample.len()];
        let (n, err) = read_at_full(f, &mut got, origin as u64);
        if err.is_some() || n != got.len() || got != head_sample {
            return true;
        }
    }
    if !tail_sample.is_empty() {
        if tail_end_at < origin.saturating_add(tail_sample.len() as i64) {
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
    origin_at: i64,
    up_to: i64,
    head_sample: &mut Vec<u8>,
    tail_sample: &mut Vec<u8>,
    tail_end_at: &mut i64,
) {
    let origin = origin_at.max(0);
    let up_to = up_to.max(origin);
    let avail = (up_to - origin) as usize;
    let want_head = avail.min(TRANSCRIPT_HEAD_SAMPLE);
    if head_sample.len() < want_head {
        let mut buf = vec![0u8; want_head];
        let (n, err) = read_at_full(f, &mut buf, origin as u64);
        if err.is_none() && n == want_head {
            *head_sample = buf;
        }
    }
    let want_tail = avail.min(TRANSCRIPT_TAIL);
    if want_tail > 0 {
        let mut buf = vec![0u8; want_tail];
        let (n, err) = read_at_full(f, &mut buf, (up_to - want_tail as i64) as u64);
        if err.is_none() && n == want_tail {
            *tail_sample = buf;
            *tail_end_at = up_to;
        }
    }
}

fn find_agy_subagent_json(path: &str, session_id: &str, parent_id: &str) -> Option<PathBuf> {
    let conv = transcript::agy_conversation_dir(path);
    if conv.is_empty() || parent_id.is_empty() {
        return None;
    }
    let brain = filepath::dir(&conv);
    let sub_dir = filepath::join(&[&brain, parent_id, ".system_generated", "subagents"]);
    let entries = std::fs::read_dir(&sub_dir).ok()?;
    for entry in entries.flatten() {
        let p = entry.path();
        if p.extension().and_then(OsStr::to_str) != Some("json") {
            continue;
        }
        let p_str = p.to_string_lossy();
        if transcript::read_agy_subagent(&p_str)
            .is_some_and(|sub| sub.conversation_id == session_id)
        {
            return Some(p);
        }
    }
    None
}

#[allow(clippy::too_many_arguments)]
fn quick_switch_frame(
    svc: &AgentService,
    store_owner: &str,
    label: &str,
    path: &str,
    backend: &str,
    indexed: Option<&discovery::Session>,
    containment_roots: Option<&[PathBuf]>,
    fallback_gen: Option<String>,
) -> TranscriptStreamFrame {
    let (status, end_reason, status_at, model) = if !store_owner.is_empty() {
        let (st, er, st_at, m, _) = store_agent_status(svc, store_owner);
        (st, er, st_at, m)
    } else if let Some(s) = indexed {
        let st_at = s
            .status_at
            .map(|dt| agent_bus::Time(dt.fixed_offset()))
            .unwrap_or_else(agent_bus::Time::zero);
        (
            s.status.clone(),
            s.end_reason.clone(),
            st_at,
            s.model.clone(),
        )
    } else {
        (
            discovery::STATUS_UNKNOWN.to_string(),
            String::new(),
            agent_bus::Time::zero(),
            String::new(),
        )
    };
    match open_regular_transcript_checked(label, path, containment_roots) {
        Ok((f, info)) => {
            let end = info.len() as i64;
            let mtime = file_mtime(&info);
            let session_gen = make_session_gen(info.dev(), info.ino());
            let mut boxed = None;
            let harness = resolve_reader(svc, &mut boxed, backend, &f, end, label)
                .map(|r| r.harness().to_string())
                .unwrap_or_else(|_| backend.to_string());
            return TranscriptStreamFrame::SessionChanged(TranscriptStreamSessionChanged {
                session: TranscriptSession {
                    session_id: indexed
                        .filter(|s| !s.session_id.is_empty())
                        .map(|s| s.session_id.clone())
                        .unwrap_or_else(|| transcript::session_id_from_path(path)),
                    harness,
                    size: end,
                    mtime,
                    model,
                    status,
                    end_reason,
                    status_at,
                    parent_session: indexed.and_then(|s| {
                        s.parent_session.clone().map(|ps| TranscriptParentSession {
                            session_id: ps.session_id,
                            tool_id: ps.tool_id,
                        })
                    }),
                    continued_in: indexed.map(|s| s.continued_in.clone()).unwrap_or_default(),
                    ..TranscriptSession::default()
                },
                session_token: session_gen,
                from: TRANSCRIPT_OFFSET_NONE,
                scrubbed: true,
            });
        }
        Err(OpenTranscriptError::Refused(msg)) => {
            return TranscriptStreamFrame::Error(TranscriptStreamError {
                code: "refused".into(),
                message: msg,
            });
        }
        Err(OpenTranscriptError::NotFound(_) | OpenTranscriptError::Io(_)) => {}
    }
    TranscriptStreamFrame::SessionChanged(TranscriptStreamSessionChanged {
        session: TranscriptSession {
            session_id: indexed
                .filter(|s| !s.session_id.is_empty())
                .map(|s| s.session_id.clone())
                .unwrap_or_else(|| transcript::session_id_from_path(path)),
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
fn resolve_live_status(
    svc: &AgentService,
    pinned_session: bool,
    is_subagent: bool,
    allow_provisional: bool,
    replaced: bool,
    store_owner: &str,
    path: &str,
    harness: &str,
    aux_path: Option<&Path>,
    mtime: agent_bus::Time,
    indexed_session: Option<&discovery::Session>,
    status_ended: &AtomicBool,
    lifecycle_removed: &AtomicBool,
    parent_session_ended: &AtomicBool,
    latest_session_ev: &Mutex<Option<SessionEvent>>,
) -> (String, String, agent_bus::Time, String, bool) {
    if !pinned_session {
        let (store_status, store_end_reason, store_status_at, store_model, store_ended) =
            store_agent_status(svc, store_owner);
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
        return (
            eff_status,
            eff_end_reason,
            store_status_at,
            store_model,
            is_ended,
        );
    }

    let (base_status, base_end_reason, base_status_at, base_model) = match indexed_session {
        Some(s) => {
            let st_at = s
                .status_at
                .map(|dt| agent_bus::Time(dt.fixed_offset()))
                .unwrap_or_else(agent_bus::Time::zero);
            (
                if s.status.is_empty() {
                    discovery::STATUS_UNKNOWN.to_string()
                } else {
                    s.status.clone()
                },
                s.end_reason.clone(),
                st_at,
                s.model.clone(),
            )
        }
        None => (
            discovery::STATUS_UNKNOWN.to_string(),
            String::new(),
            agent_bus::Time::zero(),
            String::new(),
        ),
    };

    if replaced {
        return (
            discovery::STATUS_ENDED.to_string(),
            "replaced".to_string(),
            mtime,
            base_model,
            true,
        );
    }

    let sess_ev = latest_session_ev.lock().ok().and_then(|g| g.clone());

    if is_subagent {
        if harness == discovery::HARNESS_CLAUDE
            && transcript::read_claude_subagent_meta(path).is_some_and(|m| m.finished == Some(true))
        {
            return (
                discovery::STATUS_ENDED.to_string(),
                END_FINISHED.as_str().to_string(),
                mtime,
                base_model,
                true,
            );
        }
        if harness == discovery::HARNESS_AGY
            && let Some(ap) = aux_path
            && let Some(sub) = transcript::read_agy_subagent(&ap.to_string_lossy())
            && !sub.state.is_empty()
            && sub.state != "SUBAGENT_STATE_ALIVE"
        {
            return (
                discovery::STATUS_ENDED.to_string(),
                END_FINISHED.as_str().to_string(),
                mtime,
                base_model,
                true,
            );
        }
        if let Some(ref ev) = sess_ev
            && (ev.status == discovery::STATUS_ENDED || ev.event == "SubagentStop")
        {
            let reason = if ev.event == "SubagentStop" {
                END_FINISHED.as_str().to_string()
            } else {
                "ended".to_string()
            };
            return (
                discovery::STATUS_ENDED.to_string(),
                reason,
                ev.at,
                base_model,
                true,
            );
        }
        if base_status == discovery::STATUS_ENDED {
            let reason = if base_end_reason.is_empty() {
                "ended".to_string()
            } else {
                base_end_reason
            };
            return (
                discovery::STATUS_ENDED.to_string(),
                reason,
                base_status_at,
                base_model,
                true,
            );
        }
        let owner_ended = !store_owner.is_empty()
            && (store_agent_status(svc, store_owner).4
                || status_ended.load(Ordering::SeqCst)
                || lifecycle_removed.load(Ordering::SeqCst));
        if parent_session_ended.load(Ordering::SeqCst) || owner_ended {
            return (
                discovery::STATUS_ENDED.to_string(),
                END_PARENT.as_str().to_string(),
                mtime,
                base_model,
                true,
            );
        }
        if let Some(ev) = sess_ev
            && !ev.status.is_empty()
        {
            return (ev.status, String::new(), ev.at, base_model, false);
        }
        return (
            base_status,
            base_end_reason,
            base_status_at,
            base_model,
            false,
        );
    }

    // Pinned top-level session owned by a registered agent on this host.
    if !store_owner.is_empty() {
        if allow_provisional {
            let (store_status, store_end_reason, store_status_at, store_model, store_ended) =
                store_agent_status(svc, store_owner);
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
            let eff_model = if store_model.is_empty() {
                base_model
            } else {
                store_model
            };
            return (
                eff_status,
                eff_end_reason,
                store_status_at,
                eff_model,
                is_ended,
            );
        }
        // Historical (non-current) session of a registered agent.
        let reason = if !base_end_reason.is_empty() {
            base_end_reason
        } else {
            "replaced".to_string()
        };
        let is_ended = base_status == discovery::STATUS_ENDED
            || svc
                .transcripts(store_owner)
                .last()
                .is_some_and(|r| !same_path(&r.path, path));
        let eff_status = if is_ended {
            discovery::STATUS_ENDED.to_string()
        } else {
            base_status
        };
        return (
            eff_status,
            if is_ended { reason } else { String::new() },
            base_status_at,
            base_model,
            is_ended,
        );
    }

    // Unregistered terminal session: prefer live `SessionEvent` updates on the bus.
    if let Some(ev) = sess_ev {
        if ev.status == discovery::STATUS_ENDED || ev.event == "SessionEnd" {
            return (
                discovery::STATUS_ENDED.to_string(),
                "ended".to_string(),
                ev.at,
                base_model,
                true,
            );
        }
        if !ev.status.is_empty() {
            return (ev.status, String::new(), ev.at, base_model, false);
        }
    }
    let is_ended = base_status == discovery::STATUS_ENDED;
    let eff_end_reason = if is_ended && base_end_reason.is_empty() {
        "ended".to_string()
    } else {
        base_end_reason
    };
    (
        base_status,
        eff_end_reason,
        base_status_at,
        base_model,
        is_ended,
    )
}

#[allow(clippy::too_many_arguments)]
fn run_transcript_tailer(
    svc_end: UnixStream,
    stop_rd: OwnedFd,
    stop: Arc<AtomicBool>,
    own_host: String,
    init: TailerInit,
    is_remote: bool,
    svc: Arc<AgentService>,
    ctx_share: Option<CtxShare>,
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
    if start.tail && (start.from >= 0 || start.from_seq >= 0) {
        send_terminal_and_close(
            &svc_end,
            &mut out,
            TranscriptStreamFrame::Error(TranscriptStreamError {
                code: "bad_request".into(),
                message: "transcript stream cannot set both tail and from".into(),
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
    if !start.session_id.is_empty()
        && let Err(e) = validate_transcript_session_id(&start.session_id)
    {
        send_terminal_and_close(
            &svc_end,
            &mut out,
            TranscriptStreamFrame::Error(TranscriptStreamError {
                code: "bad_request".into(),
                message: format!("{e}"),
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
    let (req_gen, req_origin, req_prov) = match parse_session_token_full(&start.session_token) {
        Ok(parsed) => (parsed.file_gen.to_string(), parsed.origin_at, parsed.prov),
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

    // Resolve `TailerInit` + optional `start.session_id` pin.
    let (
        pinned_session,
        store_owner,
        label,
        mut allow_provisional,
        indexed_session,
        initial_pinned_target,
    ) = match init {
        TailerInit::Session { dialed_id, target } => {
            if !start.session_id.is_empty() && start.session_id != dialed_id {
                send_terminal_and_close(
                    &svc_end,
                    &mut out,
                    TranscriptStreamFrame::Error(TranscriptStreamError {
                        code: "bad_request".into(),
                        message: "transcript stream start frame's session_id does not match dialed session".into(),
                    }),
                    stop_rd.as_raw_fd(),
                    &stop,
                );
                return;
            }
            (
                true,
                target.store_owner.clone(),
                target.label.clone(),
                target.allow_provisional,
                target.indexed_session.clone(),
                Some(*target),
            )
        }
        TailerInit::Agent { agent } => {
            if !start.session_id.is_empty() {
                let qctx = make_quiet_ctx(&ctx_share, &svc);
                match resolve_rpc_target(&qctx, &agent, &start.session_id, true, is_remote) {
                    Ok(target) => (
                        true,
                        target.store_owner.clone(),
                        target.label.clone(),
                        target.allow_provisional,
                        target.indexed_session.clone(),
                        Some(target),
                    ),
                    Err(e) => {
                        let (code, message) = match e {
                            SessionResolveError::BadRequest(m) => ("bad_request", m),
                            SessionResolveError::NotFound(m) => ("not_found", m),
                            SessionResolveError::AgentNotFound(err) => {
                                ("not_found", format!("{err:#}"))
                            }
                            SessionResolveError::Refused(m) => ("refused", m),
                            SessionResolveError::Internal(err) => (
                                "io",
                                sanitize_remote_internal(
                                    is_remote,
                                    &format!("agent {agent}"),
                                    format!("{err:#}"),
                                ),
                            ),
                        };
                        send_terminal_and_close(
                            &svc_end,
                            &mut out,
                            TranscriptStreamFrame::Error(TranscriptStreamError {
                                code: code.into(),
                                message,
                            }),
                            stop_rd.as_raw_fd(),
                            &stop,
                        );
                        return;
                    }
                }
            } else {
                (
                    false,
                    agent.clone(),
                    format!("agent {agent}"),
                    true,
                    None,
                    None,
                )
            }
        }
    };

    let is_subagent = indexed_session
        .as_ref()
        .is_some_and(|s| s.parent_session.is_some());
    let target_session_id = indexed_session
        .as_ref()
        .filter(|s| !s.session_id.is_empty())
        .map(|s| s.session_id.clone())
        .or_else(|| {
            initial_pinned_target
                .as_ref()
                .filter(|t| !t.path.is_empty())
                .map(|t| transcript::session_id_from_path(&t.path))
        })
        .unwrap_or_default();
    let parent_session_id = indexed_session
        .as_ref()
        .and_then(|s| s.parent_session.as_ref())
        .map(|p| p.session_id.clone())
        .unwrap_or_default();

    let shape = Shape {
        talk: start.talk,
        results,
        scrub: true,
        rpc_bounded: true,
    };
    let event_cap = MAX_TRANSCRIPT_REPLY.saturating_sub(RPC_WRAPPER_RESERVE);

    // 2. Arm bus status + lifecycle + session wake subscriptions BEFORE
    //    inspecting store or opening the transcript file so no Stop hook,
    //    transcript switch, SessionEnd, or agent-end transition can race setup.
    let Ok((bus_wake_rd, bus_wake_wr)) = nonblocking_pipe() else {
        return;
    };
    let bus_wake_wr = Arc::new(bus_wake_wr);
    let status_ended = Arc::new(AtomicBool::new(false));
    let lifecycle_removed = Arc::new(AtomicBool::new(false));
    let parent_session_ended = Arc::new(AtomicBool::new(false));
    let latest_session_ev: Arc<Mutex<Option<SessionEvent>>> = Arc::new(Mutex::new(None));
    let mut _subs = Vec::new();
    if let Some(nc) = &bus {
        if !store_owner.is_empty() {
            let wr = Arc::clone(&bus_wake_wr);
            let ended = Arc::clone(&status_ended);
            if let Ok(sub) =
                nc.subscribe_callback(&subject_status(&own_host, &store_owner), move |m| {
                    if let Ok(ev) = decode_status_event(&m)
                        && ev.status == discovery::STATUS_ENDED
                    {
                        ended.store(true, Ordering::SeqCst);
                    }
                    wake_fd(wr.as_raw_fd());
                })
            {
                _subs.push(sub);
            }
            let wr = Arc::clone(&bus_wake_wr);
            let removed = Arc::clone(&lifecycle_removed);
            if let Ok(sub) =
                nc.subscribe_callback(&subject_lifecycle(&own_host, &store_owner), move |m| {
                    if let Ok(ev) = decode_agent_change(&m)
                        && ev.change == AGENT_CHANGE_REMOVED
                    {
                        removed.store(true, Ordering::SeqCst);
                    }
                    wake_fd(wr.as_raw_fd());
                })
            {
                _subs.push(sub);
            }
        }
        let watch_session_bus = pinned_session
            && indexed_session
                .as_ref()
                .is_none_or(|s| s.harness.is_empty() || s.harness == discovery::HARNESS_CLAUDE);
        if watch_session_bus && (!target_session_id.is_empty() || !parent_session_id.is_empty()) {
            let wr = Arc::clone(&bus_wake_wr);
            let want_sid = target_session_id.clone();
            let want_pid = parent_session_id.clone();
            let latest_cl = Arc::clone(&latest_session_ev);
            let parent_end_cl = Arc::clone(&parent_session_ended);
            if let Ok(sub) = nc.subscribe_callback(&subject_session(&own_host), move |m| {
                let Ok(ev) = decode_session_event(&m) else {
                    return;
                };
                if !want_sid.is_empty() && ev.session_id == want_sid {
                    if let Ok(mut guard) = latest_cl.lock() {
                        *guard = Some(ev);
                    }
                    wake_fd(wr.as_raw_fd());
                } else if !want_pid.is_empty()
                    && ev.session_id == want_pid
                    && (ev.status == discovery::STATUS_ENDED || ev.event == "SessionEnd")
                {
                    parent_end_cl.store(true, Ordering::SeqCst);
                    wake_fd(wr.as_raw_fd());
                }
            }) {
                _subs.push(sub);
            }
        }
    }

    let mut peer_read_eof = false;

    let containment_roots: Option<Vec<PathBuf>> = initial_pinned_target
        .as_ref()
        .and_then(|t| t.containment_roots.clone());

    // 3. Phase 1: Wait event-driven until the target has a regular transcript
    //    file on disk (or ends before writing one).
    let (f, info, path, backend) = if let Some(target) = initial_pinned_target {
        if !target.unwritten {
            match open_regular_transcript_checked(
                &label,
                &target.path,
                containment_roots.as_deref(),
            ) {
                Ok((f, info)) => (f, info, target.path, target.backend),
                Err(e) => {
                    let (code, message) = match e {
                        OpenTranscriptError::Refused(msg) => ("refused", msg),
                        OpenTranscriptError::NotFound(msg) => ("not_found", msg),
                        OpenTranscriptError::Io(msg) => {
                            ("io", sanitize_remote_internal(is_remote, &label, msg))
                        }
                    };
                    send_terminal_and_close(
                        &svc_end,
                        &mut out,
                        TranscriptStreamFrame::Error(TranscriptStreamError {
                            code: code.into(),
                            message,
                        }),
                        stop_rd.as_raw_fd(),
                        &stop,
                    );
                    return;
                }
            }
        } else {
            let transcripts_list_path = if !store_owner.is_empty() {
                Some(svc.config().transcripts_path(&store_owner))
            } else {
                None
            };
            let mut pending_watcher: Option<(OsString, TranscriptFileWatcher)> = None;
            loop {
                if stop.load(Ordering::SeqCst) {
                    return;
                }
                let candidate: Option<(String, String)> = if !target.path.is_empty() {
                    Some((target.path.clone(), target.backend.clone()))
                } else if !store_owner.is_empty() {
                    svc.transcripts(&store_owner)
                        .last()
                        .map(|r| (r.path.clone(), r.backend.clone()))
                } else {
                    None
                };

                if let Some((cand_path, cand_backend)) = candidate {
                    let cand_roots = if !target.path.is_empty() {
                        containment_roots.as_deref()
                    } else {
                        None
                    };
                    match open_regular_transcript_checked(&label, &cand_path, cand_roots) {
                        Ok((f, info)) => break (f, info, cand_path, cand_backend),
                        Err(OpenTranscriptError::Refused(msg)) => {
                            send_terminal_and_close(
                                &svc_end,
                                &mut out,
                                TranscriptStreamFrame::Error(TranscriptStreamError {
                                    code: "refused".into(),
                                    message: msg,
                                }),
                                stop_rd.as_raw_fd(),
                                &stop,
                            );
                            return;
                        }
                        Err(OpenTranscriptError::NotFound(_)) => {
                            // M1: re-check parent containment while waiting so a
                            // directory swapped for a symlink fails closed immediately.
                            if let Some(roots) = cand_roots
                                && let Err(SessionResolveError::Refused(m)) =
                                    verify_missing_parent_containment(&cand_path, roots, &label)
                            {
                                send_terminal_and_close(
                                    &svc_end,
                                    &mut out,
                                    TranscriptStreamFrame::Error(TranscriptStreamError {
                                        code: "refused".into(),
                                        message: m,
                                    }),
                                    stop_rd.as_raw_fd(),
                                    &stop,
                                );
                                return;
                            }
                            let (_, end_reason, _, _, is_ended) = resolve_live_status(
                                &svc,
                                true,
                                is_subagent,
                                allow_provisional,
                                false,
                                &store_owner,
                                &cand_path,
                                &cand_backend,
                                None,
                                agent_bus::Time::zero(),
                                indexed_session.as_ref(),
                                &status_ended,
                                &lifecycle_removed,
                                &parent_session_ended,
                                &latest_session_ev,
                            );
                            if is_ended {
                                let reason = if end_reason.is_empty() {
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
                            let tpath = Path::new(&cand_path);
                            let pdir = tpath.parent().unwrap_or_else(|| Path::new("/"));
                            let watch_key = tpath.as_os_str().to_os_string();
                            if pending_watcher
                                .as_ref()
                                .is_none_or(|(k, w)| *k != watch_key || w.needs_upgrade())
                            {
                                match TranscriptFileWatcher::watch_dir(pdir, tpath.file_name()) {
                                    Ok(w) => {
                                        pending_watcher = Some((watch_key, w));
                                        continue;
                                    }
                                    Err(we) => {
                                        send_watcher_error_and_close(
                                            &svc_end,
                                            &mut out,
                                            &label,
                                            &we,
                                            is_remote,
                                            stop_rd.as_raw_fd(),
                                            &stop,
                                        );
                                        return;
                                    }
                                }
                            }
                        }
                        Err(OpenTranscriptError::Io(msg)) => {
                            send_terminal_and_close(
                                &svc_end,
                                &mut out,
                                TranscriptStreamFrame::Error(TranscriptStreamError {
                                    code: "io".into(),
                                    message: sanitize_remote_internal(is_remote, &label, msg),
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
                                message: format!("{label} has no transcript yet; start from -1"),
                            }),
                            stop_rd.as_raw_fd(),
                            &stop,
                        );
                        return;
                    }
                    let (_, end_reason, _, _, is_ended) = resolve_live_status(
                        &svc,
                        true,
                        is_subagent,
                        allow_provisional,
                        false,
                        &store_owner,
                        "",
                        &target.backend,
                        None,
                        agent_bus::Time::zero(),
                        indexed_session.as_ref(),
                        &status_ended,
                        &lifecycle_removed,
                        &parent_session_ended,
                        &latest_session_ev,
                    );
                    if is_ended {
                        let reason = if end_reason.is_empty() {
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
                    if let Some(ref lp) = transcripts_list_path {
                        let list_path_ref = Path::new(lp);
                        let list_dir = list_path_ref.parent().unwrap_or_else(|| Path::new("."));
                        let list_name = list_path_ref.file_name();
                        let watch_key = OsString::from(lp);
                        if pending_watcher
                            .as_ref()
                            .is_none_or(|(k, w)| *k != watch_key || w.needs_upgrade())
                        {
                            match TranscriptFileWatcher::watch_dir(list_dir, list_name) {
                                Ok(w) => {
                                    pending_watcher = Some((watch_key, w));
                                    continue;
                                }
                                Err(e) => {
                                    send_watcher_error_and_close(
                                        &svc_end,
                                        &mut out,
                                        &label,
                                        &e,
                                        is_remote,
                                        stop_rd.as_raw_fd(),
                                        &stop,
                                    );
                                    return;
                                }
                            }
                        }
                    } else {
                        send_terminal_and_close(
                            &svc_end,
                            &mut out,
                            TranscriptStreamFrame::Error(TranscriptStreamError {
                                code: "not_found".into(),
                                message: format!("{label} has no transcript yet"),
                            }),
                            stop_rd.as_raw_fd(),
                            &stop,
                        );
                        return;
                    }
                }

                #[cfg(test)]
                if let Some(ref cb) = hooks.on_phase1_park
                    && let Some((_, ref w)) = pending_watcher
                {
                    cb(w.watched_dir());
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
        }
    } else {
        let transcripts_list_path = svc.config().transcripts_path(&store_owner);
        let list_path_ref = Path::new(&transcripts_list_path);
        let list_dir = list_path_ref.parent().unwrap_or_else(|| Path::new("."));
        let list_name = list_path_ref.file_name();
        let mut pending_watcher: Option<(OsString, TranscriptFileWatcher)> = None;

        loop {
            if stop.load(Ordering::SeqCst) {
                return;
            }
            let refs = svc.transcripts(&store_owner);
            if let Some(tref) = refs.last().cloned() {
                match open_regular_transcript_checked(&label, &tref.path, None) {
                    Ok((f, info)) => break (f, info, tref.path, tref.backend),
                    Err(OpenTranscriptError::NotFound(_)) => {
                        let (_, end_reason, _, _, is_ended) =
                            store_agent_status(&svc, &store_owner);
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
                            .is_none_or(|(k, w)| *k != watch_key || w.needs_upgrade())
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
                                        &label,
                                        &e,
                                        is_remote,
                                        stop_rd.as_raw_fd(),
                                        &stop,
                                    );
                                    return;
                                }
                            }
                        }
                    }
                    Err(OpenTranscriptError::Refused(msg)) => {
                        send_terminal_and_close(
                            &svc_end,
                            &mut out,
                            TranscriptStreamFrame::Error(TranscriptStreamError {
                                code: "refused".into(),
                                message: msg,
                            }),
                            stop_rd.as_raw_fd(),
                            &stop,
                        );
                        return;
                    }
                    Err(OpenTranscriptError::Io(msg)) => {
                        send_terminal_and_close(
                            &svc_end,
                            &mut out,
                            TranscriptStreamFrame::Error(TranscriptStreamError {
                                code: "io".into(),
                                message: sanitize_remote_internal(is_remote, &label, msg),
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
                            message: format!("{label} has no transcript yet; start from -1"),
                        }),
                        stop_rd.as_raw_fd(),
                        &stop,
                    );
                    return;
                }
                let (_, end_reason, _, _, is_ended) = store_agent_status(&svc, &store_owner);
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
                    .is_none_or(|(k, w)| *k != watch_key || w.needs_upgrade())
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
                                &label,
                                &e,
                                is_remote,
                                stop_rd.as_raw_fd(),
                                &stop,
                            );
                            return;
                        }
                    }
                }
            }

            #[cfg(test)]
            if let Some(ref cb) = hooks.on_phase1_park
                && let Some((_, ref w)) = pending_watcher
            {
                cb(w.watched_dir());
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
    let session_gen = make_session_gen(dev, ino);

    let mut boxed_reader = None;
    let reader = match resolve_reader(&svc, &mut boxed_reader, &backend, &f, end, &label) {
        Ok(r) => r,
        Err(e) => {
            send_terminal_and_close(
                &svc_end,
                &mut out,
                TranscriptStreamFrame::Error(TranscriptStreamError {
                    code: "io".into(),
                    message: sanitize_remote_internal(is_remote, &label, format!("{e:#}")),
                }),
                stop_rd.as_raw_fd(),
                &stop,
            );
            return;
        }
    };

    let aux_path: Option<PathBuf> = if !pinned_session {
        Some(PathBuf::from(svc.config().transcripts_path(&store_owner)))
    } else if is_subagent {
        if reader.harness() == discovery::HARNESS_CLAUDE {
            Some(PathBuf::from(format!(
                "{}.meta.json",
                path.strip_suffix(".jsonl").unwrap_or(&path)
            )))
        } else if reader.harness() == discovery::HARNESS_AGY {
            find_agy_subagent_json(&path, &target_session_id, &parent_session_id)
        } else {
            None
        }
    } else if !store_owner.is_empty() {
        Some(PathBuf::from(svc.config().transcripts_path(&store_owner)))
    } else {
        None
    };

    // Detect transcript switch BEFORE validating `start.from` against the new file.
    if !req_gen.is_empty() && req_gen != session_gen {
        let (st, er, st_at, model, _) = resolve_live_status(
            &svc,
            pinned_session,
            is_subagent,
            allow_provisional,
            false,
            &store_owner,
            &path,
            reader.harness(),
            aux_path.as_deref(),
            mtime,
            indexed_session.as_ref(),
            &status_ended,
            &lifecycle_removed,
            &parent_session_ended,
            &latest_session_ev,
        );
        send_terminal_and_close(
            &svc_end,
            &mut out,
            TranscriptStreamFrame::SessionChanged(TranscriptStreamSessionChanged {
                session: TranscriptSession {
                    session_id: indexed_session
                        .as_ref()
                        .filter(|s| !s.session_id.is_empty())
                        .map(|s| s.session_id.clone())
                        .unwrap_or_else(|| transcript::session_id_from_path(&path)),
                    harness: reader.harness().to_string(),
                    size: end,
                    mtime,
                    model,
                    status: st,
                    end_reason: er,
                    status_at: st_at,
                    parent_session: indexed_session.as_ref().and_then(|s| {
                        s.parent_session.clone().map(|ps| TranscriptParentSession {
                            session_id: ps.session_id,
                            tool_id: ps.tool_id,
                        })
                    }),
                    continued_in: indexed_session
                        .as_ref()
                        .map(|s| s.continued_in.clone())
                        .unwrap_or_default(),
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

    let (
        mut watcher,
        mut p,
        mut finals,
        mut turn,
        mut turn_at,
        mut stop_at,
        mut active_pending,
        mut off,
        origin_at,
        mut head_sample,
        mut tail_sample,
        mut tail_end_at,
        mut seeded_cursor,
        reader_prov,
        mut initial_tail,
        opening_first_at,
        opening_has_earlier,
    ) = if start.tail {
        // Arm the file watcher BEFORE reading the tail window so no append or
        // switch between `read_tail_window` and the live loop can slip past.
        let watcher =
            match TranscriptFileWatcher::watch_file(Path::new(&path), &f, aux_path.as_deref()) {
                Ok(w) => w,
                Err(e) => {
                    send_watcher_error_and_close(
                        &svc_end,
                        &mut out,
                        &label,
                        &e,
                        is_remote,
                        stop_rd.as_raw_fd(),
                        &stop,
                    );
                    return;
                }
            };
        let tail_budget = if start.max_bytes == 0 {
            DEFAULT_STREAM_TAIL_BYTES.min(event_cap)
        } else {
            start.max_bytes.min(event_cap)
        };
        let tw = match read_tail_window(
            &f,
            end,
            TRANSCRIPT_OFFSET_NONE,
            reader,
            &path,
            &label,
            &shape,
            tail_budget,
            tail_budget,
            max_line_bytes,
            None,
        ) {
            Ok(tw) => tw,
            Err(e) => {
                let msg = format!("{e:#}");
                let (code, message) = if msg.contains("not parseable") {
                    ("bad_request", msg)
                } else {
                    ("io", sanitize_remote_internal(is_remote, &label, msg))
                };
                send_terminal_and_close(
                    &svc_end,
                    &mut out,
                    TranscriptStreamFrame::Error(TranscriptStreamError {
                        code: code.into(),
                        message,
                    }),
                    stop_rd.as_raw_fd(),
                    &stop,
                );
                return;
            }
        };
        let mut head_sample = Vec::new();
        let mut tail_sample = Vec::new();
        let mut tail_end_at = tw.origin_at;
        refresh_head_tail(
            &f,
            tw.origin_at,
            tw.parser.pos().at,
            &mut head_sample,
            &mut tail_sample,
            &mut tail_end_at,
        );
        let mut initial_tail = VecDeque::new();
        for line in tw.committed {
            for ev in line.events {
                if let serde_json::Value::Object(map) = ev.val {
                    initial_tail.push_back(TranscriptStreamFrame::Event(map));
                }
            }
        }
        let off = tw.parser.pos().at;
        (
            watcher,
            tw.parser,
            tw.finals,
            tw.turn,
            tw.turn_at,
            Time::zero(),
            None,
            off,
            tw.origin_at,
            head_sample,
            tail_sample,
            tail_end_at,
            true,
            None,
            initial_tail,
            tw.first_at,
            tw.has_earlier,
        )
    } else {
        let effective_origin = if start.from >= 0 && req_origin > 0 {
            if req_origin > start.from {
                send_terminal_and_close(
                    &svc_end,
                    &mut out,
                    TranscriptStreamFrame::Error(TranscriptStreamError {
                        code: "bad_request".into(),
                        message: "transcript stream's session_token origin is past from".into(),
                    }),
                    stop_rd.as_raw_fd(),
                    &stop,
                );
                return;
            }
            if let Err(e) = check_line_start_with(&f, req_origin, end, "session_token origin", None)
            {
                if !req_gen.is_empty() && e.downcast_ref::<std::io::Error>().is_none() {
                    let frame = quick_switch_frame(
                        &svc,
                        &store_owner,
                        &label,
                        &path,
                        &backend,
                        indexed_session.as_ref(),
                        containment_roots.as_deref(),
                        Some(session_gen.clone()),
                    );
                    send_terminal_and_close(&svc_end, &mut out, frame, stop_rd.as_raw_fd(), &stop);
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
            req_origin
        } else {
            0
        };

        if let Err(e) = check_line_start_with(&f, start.from, end, "from", None) {
            // If the caller holds a matching `session_token` and the cursor is
            // no longer a valid line boundary (in-place truncate/rewrite or
            // mid-line oversized-tail resume), report `session_changed` so the
            // follower restarts cleanly.
            if !req_gen.is_empty() && e.downcast_ref::<std::io::Error>().is_none() {
                let frame = quick_switch_frame(
                    &svc,
                    &store_owner,
                    &label,
                    &path,
                    &backend,
                    indexed_session.as_ref(),
                    containment_roots.as_deref(),
                    Some(session_gen.clone()),
                );
                send_terminal_and_close(&svc_end, &mut out, frame, stop_rd.as_raw_fd(), &stop);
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
        if effective_origin == 0
            && let Err(e) = check_parseable(&f, end)
        {
            send_terminal_and_close(
                &svc_end,
                &mut out,
                TranscriptStreamFrame::Error(TranscriptStreamError {
                    code: "bad_request".into(),
                    message: format!("{label}'s transcript is not parseable: {e:#}"),
                }),
                stop_rd.as_raw_fd(),
                &stop,
            );
            return;
        }

        // Arm the file watcher BEFORE reading so no append or `/clear` switch can
        // slip past catch-up. Fail loudly on watcher setup errors (L2).
        let watcher =
            match TranscriptFileWatcher::watch_file(Path::new(&path), &f, aux_path.as_deref()) {
                Ok(w) => w,
                Err(e) => {
                    send_watcher_error_and_close(
                        &svc_end,
                        &mut out,
                        &label,
                        &e,
                        is_remote,
                        stop_rd.as_raw_fd(),
                        &stop,
                    );
                    return;
                }
            };

        let reader_prov = if start.from >= 0
            && allow_provisional
            && reader.harness() == discovery::HARNESS_CLAUDE
        {
            req_prov
        } else {
            None
        };

        // Reuse a warm `OP_TRANSCRIPT` checkpoint whenever the caller resumes
        // on a whole-line boundary (`from_seq < 0`) OR at/after the last
        // emitted `seq` of the checkpointed line (`from_seq >= last_line_seq`);
        // true mid-line `(at, seq)` resumes fall back to a clean re-parse.
        match if start.from >= 0 {
            take_checkpoint_for_follow(
                dev,
                ino,
                effective_origin,
                start.from,
                start.from_seq,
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
                #[cfg(test)]
                if let Some(ref hit) = hooks.used_checkpoint {
                    hit.store(true, Ordering::SeqCst);
                }
                let after = cp.after_pos_at;
                (
                    watcher,
                    cp.parser,
                    cp.finals,
                    cp.turn,
                    cp.turn_at,
                    cp.stop_at,
                    cp.active_pending,
                    after,
                    cp.origin_at,
                    cp.head,
                    cp.tail,
                    after,
                    true,
                    reader_prov,
                    VecDeque::new(),
                    TRANSCRIPT_OFFSET_NONE,
                    false,
                )
            }
            None => {
                let mut popts = transcript::file_options(reader.harness(), &path);
                popts.requests = false;
                popts.slim_rewind = true;
                popts.start_at = effective_origin;
                (
                    watcher,
                    reader.new_parser(popts),
                    Finals::new(),
                    None,
                    None,
                    Time::zero(),
                    None,
                    effective_origin,
                    effective_origin,
                    Vec::new(),
                    Vec::new(),
                    effective_origin,
                    false,
                    reader_prov,
                    VecDeque::new(),
                    TRANSCRIPT_OFFSET_NONE,
                    false,
                )
            }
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
            format_session_token_at(&session_gen, origin_at, cur.as_ref())
        };

    let mut replaced = false;

    // Emit the opening `"session"` line FIRST before any `"event"` line (required
    // by `docs/EVENTS.md` and `glyph3d-rs` `AgentSession::apply_line`).
    let mut last_session_key = {
        let (st, er, st_at, model, _) = resolve_live_status(
            &svc,
            pinned_session,
            is_subagent,
            allow_provisional,
            replaced,
            &store_owner,
            &path,
            reader.harness(),
            aux_path.as_deref(),
            mtime,
            indexed_session.as_ref(),
            &status_ended,
            &lifecycle_removed,
            &parent_session_ended,
            &latest_session_ev,
        );
        let opening_session = build_transcript_session_with_indexed(
            &p,
            &path,
            reader.harness(),
            end,
            mtime,
            &st,
            &er,
            st_at,
            &model,
            indexed_session.as_ref(),
        );
        let tok = format_session_token_at(&session_gen, origin_at, reader_prov.as_ref());
        let key = session_dedup_key(&opening_session, &tok);
        out.push_frame(&TranscriptStreamFrame::Session(TranscriptStreamSession {
            session: opening_session,
            session_token: tok,
            first_at: opening_first_at,
            has_earlier: opening_has_earlier,
            scrubbed: true,
        }));
        key
    };

    let mut read_buf = vec![0u8; 64 << 10];
    let mut scanner = BoundedLineScanner::new(max_line_bytes);
    let mut need_disk_check = true;
    let mut need_rearm_watch = watcher.needs_upgrade();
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

        // Drain initial tail-window frames under `OUT_HIGH_WATER` backpressure
        // before running live disk checks or terminal `End` emission.
        while out.total_bytes < OUT_HIGH_WATER {
            let Some(frame) = initial_tail.pop_front() else {
                break;
            };
            out.push_frame(&frame);
        }

        let mut more_disk_work = !initial_tail.is_empty();
        if initial_tail.is_empty() && need_disk_check && out.total_bytes < OUT_HIGH_WATER {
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
            if !store_owner.is_empty()
                && !is_subagent
                && let Some(latest_ref) = svc.transcripts(&store_owner).last()
                && !same_path(&latest_ref.path, &path)
            {
                if !pinned_session {
                    let frame = quick_switch_frame(
                        &svc,
                        &store_owner,
                        &label,
                        &latest_ref.path,
                        &latest_ref.backend,
                        None,
                        None,
                        None,
                    );
                    send_terminal_and_close(&svc_end, &mut out, frame, stop_rd.as_raw_fd(), &stop);
                    return;
                }
                replaced = true;
                allow_provisional = false;
            }

            // 5b. Check file existence, regular-file type (no symlinks),
            //     identity `(dev, ino)`, size, and head/tail integrity.
            let md = match std::fs::symlink_metadata(&path) {
                Ok(m) if !m.file_type().is_file() => {
                    send_terminal_and_close(
                        &svc_end,
                        &mut out,
                        TranscriptStreamFrame::Error(TranscriptStreamError {
                            code: "refused".into(),
                            message: format!("transcript for {label} is not a regular file"),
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
                            message: format!("{label}'s transcript file was removed"),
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
                            message: sanitize_remote_internal(
                                is_remote,
                                &label,
                                format!("can't stat transcript for {label}: {}", errno_text(&e)),
                            ),
                        }),
                        stop_rd.as_raw_fd(),
                        &stop,
                    );
                    return;
                }
            };
            if md.dev() != dev || md.ino() != ino {
                let frame = quick_switch_frame(
                    &svc,
                    &store_owner,
                    &label,
                    &path,
                    &backend,
                    indexed_session.as_ref(),
                    containment_roots.as_deref(),
                    None,
                );
                send_terminal_and_close(&svc_end, &mut out, frame, stop_rd.as_raw_fd(), &stop);
                return;
            }
            let mut cur_len = md.len() as i64;
            mtime = file_mtime(&md);
            if need_rearm_watch {
                match TranscriptFileWatcher::watch_file(Path::new(&path), &f, aux_path.as_deref()) {
                    Ok(w) => {
                        let still_needs_upgrade = w.needs_upgrade();
                        watcher = w;
                        need_rearm_watch = still_needs_upgrade;
                        if still_needs_upgrade {
                            need_disk_check = true;
                            more_disk_work = true;
                        }
                    }
                    Err(e) => {
                        send_watcher_error_and_close(
                            &svc_end,
                            &mut out,
                            &label,
                            &e,
                            is_remote,
                            stop_rd.as_raw_fd(),
                            &stop,
                        );
                        return;
                    }
                }
                // Re-check store transcript list and file size after arming the
                // replacement watch so no switch or write between `5a`/`5b` and
                // re-arm can slip past.
                if !store_owner.is_empty()
                    && !is_subagent
                    && let Some(latest_ref) = svc.transcripts(&store_owner).last()
                    && !same_path(&latest_ref.path, &path)
                {
                    if !pinned_session {
                        let frame = quick_switch_frame(
                            &svc,
                            &store_owner,
                            &label,
                            &latest_ref.path,
                            &latest_ref.backend,
                            None,
                            None,
                            None,
                        );
                        send_terminal_and_close(
                            &svc_end,
                            &mut out,
                            frame,
                            stop_rd.as_raw_fd(),
                            &stop,
                        );
                        return;
                    }
                    replaced = true;
                    allow_provisional = false;
                }
                // Re-verify path regular-file type, existence, `(dev, ino)`
                // identity, and size after re-arming so a replacement, removal,
                // or symlink swap across `watch_file` is caught immediately.
                let md2 = match std::fs::symlink_metadata(&path) {
                    Ok(m) if !m.file_type().is_file() => {
                        send_terminal_and_close(
                            &svc_end,
                            &mut out,
                            TranscriptStreamFrame::Error(TranscriptStreamError {
                                code: "refused".into(),
                                message: format!("{label}'s transcript is not a regular file"),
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
                                message: format!("{label}'s transcript file was removed"),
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
                                message: sanitize_remote_internal(
                                    is_remote,
                                    &label,
                                    format!(
                                        "can't stat transcript for {label}: {}",
                                        errno_text(&e)
                                    ),
                                ),
                            }),
                            stop_rd.as_raw_fd(),
                            &stop,
                        );
                        return;
                    }
                };
                if md2.dev() != dev || md2.ino() != ino {
                    let frame = quick_switch_frame(
                        &svc,
                        &store_owner,
                        &label,
                        &path,
                        &backend,
                        indexed_session.as_ref(),
                        containment_roots.as_deref(),
                        None,
                    );
                    send_terminal_and_close(&svc_end, &mut out, frame, stop_rd.as_raw_fd(), &stop);
                    return;
                }
                cur_len = md2.len() as i64;
                mtime = file_mtime(&md2);
                #[cfg(test)]
                if let Some(ref cb) = hooks.on_rearm {
                    cb();
                }
            }
            let read_to = p.pos().at + scanner.buffered_bytes() as i64;
            if cur_len < read_to
                || head_tail_mutated(&f, origin_at, &head_sample, &tail_sample, tail_end_at)
            {
                let frame = quick_switch_frame(
                    &svc,
                    &store_owner,
                    &label,
                    &path,
                    &backend,
                    indexed_session.as_ref(),
                    containment_roots.as_deref(),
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
                            message: sanitize_remote_internal(
                                is_remote,
                                &label,
                                format!("can't read transcript for {label}: {}", errno_text(&e)),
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
                        ScannedLine::Oversized { total_bytes, .. } => {
                            let pos = p.skip_raw_line(total_bytes);
                            refresh_head_tail(
                                &f,
                                origin_at,
                                p.pos().at,
                                &mut head_sample,
                                &mut tail_sample,
                                &mut tail_end_at,
                            );
                            if !should_skip_event(start.from, start.from_seq, pos.at, pos.seq) {
                                let map = omitted_raw_line_marker(
                                    pos,
                                    total_bytes,
                                    turn.as_ref(),
                                    p.is_mid_file(),
                                );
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
                                origin_at,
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
                if allow_provisional
                    && !store_owner.is_empty()
                    && !replaced
                    && reader.harness() == discovery::HARNESS_CLAUDE
                    && let Some((prov, raw_text, prompt_id, updated_at)) =
                        provisional_event_for_store(
                            svc.storage(),
                            &store_owner,
                            &path,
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
                let (eff_status, eff_end_reason, eff_status_at, eff_model, is_ended) =
                    resolve_live_status(
                        &svc,
                        pinned_session,
                        is_subagent,
                        allow_provisional,
                        replaced,
                        &store_owner,
                        &path,
                        reader.harness(),
                        aux_path.as_deref(),
                        mtime,
                        indexed_session.as_ref(),
                        &status_ended,
                        &lifecycle_removed,
                        &parent_session_ended,
                        &latest_session_ev,
                    );
                let cur_session = build_transcript_session_with_indexed(
                    &p,
                    &path,
                    reader.harness(),
                    cur_len,
                    mtime,
                    &eff_status,
                    &eff_end_reason,
                    eff_status_at,
                    &eff_model,
                    indexed_session.as_ref(),
                );
                let tok = current_token(&active_pending, stop_at);
                let key = session_dedup_key(&cur_session, &tok);
                if key != last_session_key {
                    last_session_key = key;
                    out.push_frame(&TranscriptStreamFrame::Session(TranscriptStreamSession {
                        session: cur_session,
                        session_token: tok,
                        first_at: TRANSCRIPT_OFFSET_NONE,
                        has_earlier: false,
                        scrubbed: true,
                    }));
                }

                // If the session/agent ended, was removed, or was replaced,
                // double-check file length once so a concurrent final write is
                // never clipped, then emit explicit `{"type":"end"}` and flush
                // cleanly to EOF (`FIN`).
                if is_ended {
                    let grew = std::fs::symlink_metadata(&path).is_ok_and(|m| {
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
