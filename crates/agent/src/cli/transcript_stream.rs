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
use agent_transcript::{self as transcript, Finals, Reader, TurnRef};
use chrono::{DateTime, Utc};

use super::bus_sock::{
    HeaderRead, configure_nosigpipe, drain_fd, is_peer_write_closed, read_header_line,
    send_nosigpipe, wake_fd,
};
use super::transcript::{
    PendingProvisional, ProvisionalCursor, RPC_WRAPPER_RESERVE, Results, Shape, TRANSCRIPT_HEAD,
    TRANSCRIPT_HEAD_SAMPLE, TRANSCRIPT_TAIL, build_transcript_session, check_line_start_with,
    check_parseable, event_to_bounded_map, format_session_token, harness_reader, make_session_gen,
    omitted_raw_line_marker, open_regular_transcript, parse_session_token,
    provisional_event_for_store, read_at_full, slim_abandon_event, store_agent_status,
    take_checkpoint_for_follow, time_from_unix_nanos, time_to_unix_nanos,
};
use super::watch::nonblocking_pipe;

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
) -> Result<ResolvedService, StreamDialError> {
    if let Err(e) = agent_service::validate_agent_name(&agent) {
        return Err(StreamDialError::new(
            StreamErrorCode::Refused,
            format!("{e:#}"),
        ));
    }

    // Store-only lookup: accept live agents (even before their first prompt
    // writes a transcript) and cleaned-up agents whose registered transcripts
    // remain in `<name>.transcripts` (consistent with `OP_LOGS` / `OP_TRANSCRIPT`).
    let has_refs = !svc.transcripts(&agent).is_empty();
    let live_agent = svc.agent(&agent).is_ok();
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
            run_transcript_tailer(
                svc_end,
                stop_rd,
                stop_cl,
                own_host,
                agent,
                svc,
                bus,
                max_line_bytes,
            );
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
            return;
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

// ---------------------------------------------------------------------------
// OS filesystem watcher (Linux inotify / macOS kqueue, zero timers)
// ---------------------------------------------------------------------------

#[cfg(target_os = "linux")]
struct TranscriptFileWatcher {
    inotify_fd: Option<OwnedFd>,
    file_wd: libc::c_int,
    dir_wd: libc::c_int,
    target_name: Option<OsString>,
    list_dir_wd: libc::c_int,
    list_name: Option<OsString>,
    watch_dead: bool,
}

#[cfg(target_os = "linux")]
impl TranscriptFileWatcher {
    fn none() -> Self {
        Self {
            inotify_fd: None,
            file_wd: -1,
            dir_wd: -1,
            target_name: None,
            list_dir_wd: -1,
            list_name: None,
            watch_dead: true,
        }
    }

    fn watch_dir(dir: &Path, target_name: Option<&OsStr>) -> Self {
        use std::ffi::CString;
        use std::os::fd::FromRawFd;
        use std::os::unix::ffi::OsStrExt;

        let (watch_dir, filter_name) = if dir.is_dir() {
            (dir, target_name.map(OsStr::to_os_string))
        } else {
            let parent = dir.parent().unwrap_or_else(|| Path::new("/"));
            (parent, dir.file_name().map(OsStr::to_os_string))
        };
        // SAFETY: Linux inotify_init1 with valid flags.
        let ifd = unsafe { libc::inotify_init1(libc::IN_NONBLOCK | libc::IN_CLOEXEC) };
        if ifd < 0 {
            return Self::none();
        }
        // SAFETY: fresh fd from inotify_init1.
        let inotify_fd = unsafe { OwnedFd::from_raw_fd(ifd) };
        let Ok(cpath) = CString::new(watch_dir.as_os_str().as_bytes()) else {
            return Self::none();
        };
        // SAFETY: valid open inotify fd and NUL-terminated path.
        let dir_wd = unsafe {
            libc::inotify_add_watch(
                inotify_fd.as_raw_fd(),
                cpath.as_ptr(),
                libc::IN_CREATE
                    | libc::IN_MOVED_TO
                    | libc::IN_MODIFY
                    | libc::IN_CLOSE_WRITE
                    | libc::IN_DELETE_SELF
                    | libc::IN_MOVE_SELF,
            )
        };
        if dir_wd < 0 {
            return Self::none();
        }
        Self {
            inotify_fd: Some(inotify_fd),
            file_wd: -1,
            dir_wd,
            target_name: filter_name,
            list_dir_wd: -1,
            list_name: None,
            watch_dead: false,
        }
    }

    fn watch_file(path: &Path, _open_file: &std::fs::File, list_path: &Path) -> Self {
        use std::ffi::CString;
        use std::os::fd::FromRawFd;
        use std::os::unix::ffi::OsStrExt;

        // SAFETY: Linux inotify_init1 with valid flags.
        let ifd = unsafe { libc::inotify_init1(libc::IN_NONBLOCK | libc::IN_CLOEXEC) };
        if ifd < 0 {
            return Self::none();
        }
        // SAFETY: fresh fd from inotify_init1.
        let inotify_fd = unsafe { OwnedFd::from_raw_fd(ifd) };
        let Ok(cfile) = CString::new(path.as_os_str().as_bytes()) else {
            return Self::none();
        };
        // SAFETY: valid open inotify fd and NUL-terminated path.
        let file_wd = unsafe {
            libc::inotify_add_watch(
                inotify_fd.as_raw_fd(),
                cfile.as_ptr(),
                libc::IN_MODIFY | libc::IN_ATTRIB | libc::IN_DELETE_SELF | libc::IN_MOVE_SELF,
            )
        };
        if file_wd < 0 {
            return Self::none();
        }
        let dir_wd = path
            .parent()
            .and_then(|p| CString::new(p.as_os_str().as_bytes()).ok())
            .map_or(-1, |cdir| {
                // SAFETY: valid open inotify fd and NUL-terminated parent dir path.
                unsafe {
                    libc::inotify_add_watch(
                        inotify_fd.as_raw_fd(),
                        cdir.as_ptr(),
                        libc::IN_CREATE | libc::IN_MOVED_TO,
                    )
                }
            });
        // Also watch `<log_dir>/<agent>.transcripts` so mid-stream `/clear` or
        // respawn transcript switches wake immediately even without bus traffic.
        let list_dir_wd = list_path
            .parent()
            .filter(|p| p.is_dir())
            .and_then(|p| CString::new(p.as_os_str().as_bytes()).ok())
            .map_or(-1, |cdir| {
                // SAFETY: valid open inotify fd and NUL-terminated list dir path.
                unsafe {
                    libc::inotify_add_watch(
                        inotify_fd.as_raw_fd(),
                        cdir.as_ptr(),
                        libc::IN_CREATE
                            | libc::IN_MOVED_TO
                            | libc::IN_MODIFY
                            | libc::IN_CLOSE_WRITE
                            | libc::IN_MASK_ADD,
                    )
                }
            });
        Self {
            inotify_fd: Some(inotify_fd),
            file_wd,
            dir_wd,
            target_name: path.file_name().map(OsStr::to_os_string),
            list_dir_wd,
            list_name: list_path.file_name().map(OsStr::to_os_string),
            watch_dead: false,
        }
    }

    fn raw_fd(&self) -> RawFd {
        self.inotify_fd.as_ref().map_or(-1, AsRawFd::as_raw_fd)
    }

    /// Drains queued inotify events. Returns `(relevant, watch_dead)` where
    /// `relevant` is false when only unrelated sibling filenames fired on the
    /// parent directory watch.
    fn drain(&mut self) -> (bool, bool) {
        use std::os::unix::ffi::OsStrExt;

        let Some(fd) = self.inotify_fd.as_ref().map(AsRawFd::as_raw_fd) else {
            return (false, true);
        };
        const WATCH_DEAD_MASK: u32 =
            libc::IN_IGNORED | libc::IN_DELETE_SELF | libc::IN_MOVE_SELF | libc::IN_Q_OVERFLOW;
        let mut buf = [0u8; 4096];
        let hdr_size = std::mem::size_of::<libc::inotify_event>();
        let mut relevant = false;
        loop {
            // SAFETY: non-blocking read into stack buffer from owned inotify fd.
            let n = unsafe { libc::read(fd, buf.as_mut_ptr().cast(), buf.len()) };
            if n < 0 {
                let err = io::Error::last_os_error();
                if err.kind() == io::ErrorKind::Interrupted {
                    continue;
                }
                if err.kind() != io::ErrorKind::WouldBlock {
                    self.watch_dead = true;
                    relevant = true;
                }
                break;
            }
            if n == 0 {
                break;
            }
            let n = n as usize;
            let mut off = 0usize;
            while off + hdr_size <= n {
                // SAFETY: `off + hdr_size <= n <= buf.len()`; `read_unaligned` avoids alignment UB.
                let ev = unsafe {
                    std::ptr::read_unaligned(buf.as_ptr().add(off).cast::<libc::inotify_event>())
                };
                let Some(step) = hdr_size.checked_add(ev.len as usize) else {
                    self.watch_dead = true;
                    relevant = true;
                    break;
                };
                if step == 0 || off + step > n {
                    break;
                }
                if (ev.mask & WATCH_DEAD_MASK) != 0 {
                    self.watch_dead = true;
                    relevant = true;
                } else if ev.wd == self.file_wd {
                    relevant = true;
                } else {
                    let name_slice = &buf[off + hdr_size..off + step];
                    let end = name_slice
                        .iter()
                        .position(|&b| b == 0)
                        .unwrap_or(name_slice.len());
                    let ev_name = &name_slice[..end];
                    if ev.wd == self.dir_wd
                        && self
                            .target_name
                            .as_ref()
                            .is_none_or(|want| ev_name == want.as_bytes())
                    {
                        relevant = true;
                    }
                    if ev.wd == self.list_dir_wd
                        && self
                            .list_name
                            .as_ref()
                            .is_none_or(|want| ev_name == want.as_bytes())
                    {
                        relevant = true;
                    }
                }
                off += step;
            }
        }
        (relevant, self.watch_dead)
    }
}

#[cfg(target_os = "macos")]
struct TranscriptFileWatcher {
    _file_fd: Option<OwnedFd>,
    _dir_fd: Option<OwnedFd>,
    _list_fd: Option<OwnedFd>,
    _list_dir_fd: Option<OwnedFd>,
    kq_fd: Option<OwnedFd>,
    watch_dead: bool,
}

#[cfg(target_os = "macos")]
impl TranscriptFileWatcher {
    fn none() -> Self {
        Self {
            _file_fd: None,
            _dir_fd: None,
            _list_fd: None,
            _list_dir_fd: None,
            kq_fd: None,
            watch_dead: true,
        }
    }

    fn open_evtonly(path: &Path) -> Option<OwnedFd> {
        use std::ffi::CString;
        use std::os::fd::FromRawFd;
        use std::os::unix::ffi::OsStrExt;

        let cpath = CString::new(path.as_os_str().as_bytes()).ok()?;
        // SAFETY: open path with O_RDONLY | O_EVTONLY | O_CLOEXEC on macOS.
        let fd = unsafe {
            libc::open(
                cpath.as_ptr(),
                libc::O_RDONLY | libc::O_EVTONLY | libc::O_CLOEXEC,
            )
        };
        if fd < 0 {
            None
        } else {
            // SAFETY: fresh fd from open(2).
            Some(unsafe { OwnedFd::from_raw_fd(fd) })
        }
    }

    fn make_kqueue() -> Option<OwnedFd> {
        use std::os::fd::FromRawFd;
        // SAFETY: kqueue(2).
        let kq = unsafe { libc::kqueue() };
        if kq < 0 {
            return None;
        }
        // SAFETY: fresh fd from kqueue(2).
        let kq_fd = unsafe { OwnedFd::from_raw_fd(kq) };
        let flags = unsafe { libc::fcntl(kq_fd.as_raw_fd(), libc::F_GETFD) };
        if flags >= 0 {
            let _ =
                unsafe { libc::fcntl(kq_fd.as_raw_fd(), libc::F_SETFD, flags | libc::FD_CLOEXEC) };
        }
        Some(kq_fd)
    }

    fn register_vnode(kq: RawFd, fd: RawFd) -> bool {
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
        unsafe { libc::kevent(kq, &kev, 1, std::ptr::null_mut(), 0, std::ptr::null()) >= 0 }
    }

    fn watch_dir(dir: &Path, _target_name: Option<&OsStr>) -> Self {
        let watch_dir = if dir.is_dir() {
            dir
        } else {
            dir.parent().unwrap_or_else(|| Path::new("/"))
        };
        let Some(dir_fd) = Self::open_evtonly(watch_dir) else {
            return Self::none();
        };
        let Some(kq_fd) = Self::make_kqueue() else {
            return Self::none();
        };
        if !Self::register_vnode(kq_fd.as_raw_fd(), dir_fd.as_raw_fd()) {
            return Self::none();
        }
        Self {
            _file_fd: None,
            _dir_fd: Some(dir_fd),
            _list_fd: None,
            _list_dir_fd: None,
            kq_fd: Some(kq_fd),
            watch_dead: false,
        }
    }

    fn watch_file(path: &Path, _open_file: &std::fs::File, list_path: &Path) -> Self {
        let Some(file_fd) = Self::open_evtonly(path) else {
            return Self::none();
        };
        let Some(kq_fd) = Self::make_kqueue() else {
            return Self::none();
        };
        if !Self::register_vnode(kq_fd.as_raw_fd(), file_fd.as_raw_fd()) {
            return Self::none();
        }
        let dir_fd = path.parent().and_then(Self::open_evtonly);
        if let Some(ref dfd) = dir_fd {
            let _ = Self::register_vnode(kq_fd.as_raw_fd(), dfd.as_raw_fd());
        }
        let list_fd = Self::open_evtonly(list_path);
        if let Some(ref lfd) = list_fd {
            let _ = Self::register_vnode(kq_fd.as_raw_fd(), lfd.as_raw_fd());
        }
        let list_dir_fd = list_path.parent().and_then(Self::open_evtonly);
        if let Some(ref ldfd) = list_dir_fd {
            let _ = Self::register_vnode(kq_fd.as_raw_fd(), ldfd.as_raw_fd());
        }
        Self {
            _file_fd: Some(file_fd),
            _dir_fd: dir_fd,
            _list_fd: list_fd,
            _list_dir_fd: list_dir_fd,
            kq_fd: Some(kq_fd),
            watch_dead: false,
        }
    }

    fn raw_fd(&self) -> RawFd {
        self.kq_fd.as_ref().map_or(-1, AsRawFd::as_raw_fd)
    }

    fn drain(&mut self) -> (bool, bool) {
        let Some(kq) = self.kq_fd.as_ref().map(AsRawFd::as_raw_fd) else {
            return (false, true);
        };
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
            relevant = true;
            for ev in &evs[..rc as usize] {
                if (ev.fflags & (libc::NOTE_DELETE | libc::NOTE_RENAME | libc::NOTE_REVOKE)) != 0 {
                    self.watch_dead = true;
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
    fn watch_dir(_dir: &Path, _target_name: Option<&OsStr>) -> Self {
        Self
    }
    fn watch_file(_path: &Path, _open_file: &std::fs::File, _list_path: &Path) -> Self {
        Self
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

struct DiscardingLine {
    total_bytes: usize,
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
        let mut scratch = [0u8; 64];
        // SAFETY: non-blocking recv on owned socket fd.
        let n = unsafe {
            libc::recv(
                svc_end.as_raw_fd(),
                scratch.as_mut_ptr().cast(),
                scratch.len(),
                libc::MSG_DONTWAIT,
            )
        };
        if n == 0 {
            if is_peer_write_closed(svc_end) {
                return PollWake::Stop;
            }
            *peer_read_eof = true;
        } else if n < 0 {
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
) {
    let mut out = OutQueue::default();

    // 1. Read and validate the 1-line JSON `TranscriptStreamStart` frame.
    let start_line = match read_header_line(&svc_end, MAX_START_LINE, stop_rd.as_raw_fd(), &stop) {
        HeaderRead::Line { line, .. } => line,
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
                            pending_watcher = Some((
                                watch_key,
                                TranscriptFileWatcher::watch_dir(pdir, tpath.file_name()),
                            ));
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
                    pending_watcher = Some((
                        watch_key,
                        TranscriptFileWatcher::watch_dir(list_dir, list_name),
                    ));
                }
            }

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
                PollWake::Continue => {}
                PollWake::Events {
                    fs_ready,
                    bus_ready,
                } => {
                    if fs_ready
                        && let Some((_, w)) = pending_watcher.as_mut()
                        && w.drain().1
                    {
                        pending_watcher = None;
                    }
                    if bus_ready {
                        drain_fd(bus_wake_rd.as_raw_fd());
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
    // slip past catch-up.
    let list_path_buf = std::path::PathBuf::from(svc.config().transcripts_path(&agent));
    let mut watcher = TranscriptFileWatcher::watch_file(Path::new(&tref.path), &f, &list_path_buf);

    let reader_prov = if start.from >= 0 && reader.harness() == discovery::HARNESS_CLAUDE {
        req_prov
    } else {
        None
    };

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
    ) = match if start.from >= 0 {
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

    let mut seed_cursor_at =
        |pos_at: i64,
         turn: Option<&TurnRef>,
         finals: &mut Finals,
         stop_at: &mut Time,
         active_pending: &mut Option<(String, String, PendingProvisional)>| {
            if seeded_cursor {
                return;
            }
            let Some(ref rp) = reader_prov else {
                seeded_cursor = true;
                return;
            };
            match &rp.pending {
                Some(pend) => {
                    if pos_at < pend.pos_at {
                        return;
                    }
                    seeded_cursor = true;
                    if let Some(t) = turn
                        && let Some(id) = finals.seed_waiting_hash(&t.id, pend.n, pend.text_hash)
                    {
                        *active_pending = Some((t.id.clone(), id, pend.clone()));
                    }
                    let t_stop = time_from_unix_nanos(rp.stop_ns);
                    if t_stop.after(stop_at) {
                        *stop_at = t_stop;
                    }
                }
                None => {
                    seeded_cursor = true;
                    let t_stop = time_from_unix_nanos(rp.stop_ns);
                    if t_stop.after(stop_at) {
                        *stop_at = t_stop;
                    }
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
    let mut pending: Vec<u8> = Vec::new();
    let mut discarding: Option<DiscardingLine> = None;

    // 5. Event-driven tail loop (zero poll intervals, zero sleeps).
    loop {
        if stop.load(Ordering::SeqCst) {
            return;
        }
        if matches!(flush_out(&svc_end, &mut out), FlushStatus::Closed) {
            return;
        }

        let mut more_disk_work = false;
        if out.total_bytes < OUT_HIGH_WATER {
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
            let cur_len = md.len() as i64;
            mtime = file_mtime(&md);
            let read_to = p.pos().at
                + pending.len() as i64
                + discarding.as_ref().map_or(0, |d| d.total_bytes as i64);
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
                while !slice.is_empty() {
                    if let Some(d) = &mut discarding {
                        match slice.iter().position(|&b| b == b'\n') {
                            None => {
                                d.total_bytes = d.total_bytes.saturating_add(slice.len());
                                slice = &[];
                            }
                            Some(nl) => {
                                let consume = nl + 1;
                                d.total_bytes = d.total_bytes.saturating_add(consume);
                                slice = &slice[consume..];
                                let finished = discarding.take().unwrap();
                                let pos = p.skip_raw_line(finished.total_bytes);
                                refresh_head_tail(
                                    &f,
                                    p.pos().at,
                                    &mut head_sample,
                                    &mut tail_sample,
                                    &mut tail_end_at,
                                );
                                if start.from < 0 || pos.at > start.from {
                                    let map = omitted_raw_line_marker(
                                        pos,
                                        finished.total_bytes,
                                        turn.as_ref(),
                                    );
                                    out.push_frame(&TranscriptStreamFrame::Event(map));
                                }
                            }
                        }
                        continue;
                    }

                    match slice.iter().position(|&b| b == b'\n') {
                        None => {
                            let next_len = pending.len().saturating_add(slice.len());
                            if next_len > max_line_bytes {
                                pending.clear();
                                pending.shrink_to_fit();
                                discarding = Some(DiscardingLine {
                                    total_bytes: next_len,
                                });
                            } else {
                                pending.extend_from_slice(slice);
                            }
                            slice = &[];
                        }
                        Some(nl) => {
                            let consume = nl + 1;
                            let line_len = pending.len().saturating_add(consume);
                            if line_len > max_line_bytes {
                                pending.clear();
                                pending.shrink_to_fit();
                                slice = &slice[consume..];
                                let pos = p.skip_raw_line(line_len);
                                refresh_head_tail(
                                    &f,
                                    p.pos().at,
                                    &mut head_sample,
                                    &mut tail_sample,
                                    &mut tail_end_at,
                                );
                                if start.from < 0 || pos.at > start.from {
                                    let map = omitted_raw_line_marker(pos, line_len, turn.as_ref());
                                    out.push_frame(&TranscriptStreamFrame::Event(map));
                                }
                                continue;
                            }

                            let line_start_at = p.pos().at;
                            seed_cursor_at(
                                line_start_at,
                                turn.as_ref(),
                                &mut finals,
                                &mut stop_at,
                                &mut active_pending,
                            );

                            let events = if pending.is_empty() {
                                p.feed(&slice[..consume])
                            } else {
                                pending.extend_from_slice(&slice[..consume]);
                                let evs = p.feed(&pending);
                                pending.clear();
                                evs
                            };
                            slice = &slice[consume..];
                            refresh_head_tail(
                                &f,
                                p.pos().at,
                                &mut head_sample,
                                &mut tail_sample,
                                &mut tail_end_at,
                            );

                            let has_prompt_add = events.iter().any(|e| {
                                e.op == transcript::OP_ADD && e.kind == transcript::KIND_PROMPT
                            });
                            let abandon_suffix_start = if has_prompt_add {
                                events.iter().position(|e| {
                                    e.op == transcript::OP_UPDATE
                                        && e.abandoned
                                        && e.kind == transcript::KIND_PROMPT
                                })
                            } else {
                                None
                            };

                            for (idx, raw) in events.into_iter().enumerate() {
                                let e = finals.merge(raw);
                                if e.kind != transcript::KIND_REQUEST
                                    && let Some(t) = &e.turn
                                    && turn.as_ref().is_none_or(|prev| prev.id != t.id)
                                {
                                    turn = Some(t.clone());
                                    turn_at = e.time();
                                }
                                if start.from >= 0 && e.at <= start.from {
                                    continue;
                                }
                                let is_slim_abandon = abandon_suffix_start
                                    .is_some_and(|s| idx >= s)
                                    && e.op == transcript::OP_UPDATE
                                    && e.abandoned;
                                let shaped = if is_slim_abandon {
                                    slim_abandon_event(e, shape.talk)
                                } else {
                                    shape.apply(e)
                                };
                                if let Some(ev) = shaped
                                    && let Ok(map) = event_to_bounded_map(ev, event_cap)
                                {
                                    out.push_frame(&TranscriptStreamFrame::Event(map));
                                }
                            }
                        }
                    }
                }
            }

            if off < cur_len {
                more_disk_work = true;
            } else {
                // Reached current EOF: apply deferred idle cursor seeding and
                // clear `active_pending` once confirmed.
                seed_cursor_at(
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
                    if let Some(shaped) = shape.apply(prov)
                        && let Ok(map) = event_to_bounded_map(shaped, event_cap)
                    {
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
            PollWake::Continue => {}
            PollWake::Events {
                fs_ready,
                bus_ready,
            } => {
                if fs_ready {
                    let (_, watch_dead) = watcher.drain();
                    if watch_dead {
                        watcher = TranscriptFileWatcher::watch_file(
                            Path::new(&tref.path),
                            &f,
                            &list_path_buf,
                        );
                    }
                }
                if bus_ready {
                    drain_fd(bus_wake_rd.as_raw_fd());
                }
            }
        }
    }
}

#[cfg(test)]
#[path = "transcript_stream_test.rs"]
mod tests;
