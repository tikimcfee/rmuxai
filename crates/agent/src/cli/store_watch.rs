//! Zero-timer OS file watcher for SQLite store writes (`inotify` on Linux,
//! `kqueue` on macOS).
//!
//! Feeds [`agent_bus::StoreWake`] whenever `<db_name>` or `<db_name>-wal` is
//! modified, created, replaced, or (on Linux) closed after write so
//! [`agent_bus::HostVersionFunnel`] re-reads `store_meta.seq` without timers
//! or polling.
//!
//! On write notifications (`IN_MODIFY` / `NOTE_WRITE`), the watcher runs a
//! dedicated [`agent_store::StoreWriteBarrier`] (`BEGIN IMMEDIATE; ROLLBACK;`,
//! bounded by 200 ms) **on this watcher thread** before waking the funnel.
//! That waits out SQLite's window between writing `-wal` frames and publishing
//! the `-shm` wal-index header on both Linux and macOS without ever stalling
//! `HostVersionFunnel`'s Zenoh loop.

use std::ffi::OsString;
use std::io;
use std::os::fd::{AsRawFd, OwnedFd, RawFd};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;

use anyhow::Context as _;

#[cfg(any(target_os = "linux", target_os = "macos"))]
use super::bus_sock::drain_fd;
use super::watch::nonblocking_pipe;

struct StatusState {
    watcher_stopped: Option<String>,
    reader_state: agent_bus::StoreReaderState,
}

/// Live health of the store-level version backstop (both the OS file watcher
/// and the `store_meta.seq` reader), surfaced in `agent bus status`.
#[derive(Clone)]
pub struct StoreBackstopStatus {
    inner: Arc<Mutex<StatusState>>,
}

impl StoreBackstopStatus {
    fn new_running() -> Self {
        Self {
            inner: Arc::new(Mutex::new(StatusState {
                watcher_stopped: None,
                reader_state: agent_bus::StoreReaderState::Running,
            })),
        }
    }

    /// Creates a status handle already marked `"stopped: <reason>"` (for when
    /// backstop initialization itself fails during `serve_bus`).
    pub fn stopped(reason: impl Into<String>) -> Self {
        Self {
            inner: Arc::new(Mutex::new(StatusState {
                watcher_stopped: Some(reason.into()),
                reader_state: agent_bus::StoreReaderState::Running,
            })),
        }
    }

    #[cfg(any(target_os = "linux", target_os = "macos"))]
    fn set_watcher_stopped(&self, reason: String) {
        self.inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .watcher_stopped = Some(reason);
    }

    /// Records the latest `store_meta.seq` reader health reported by
    /// [`agent_bus::HostVersionFunnel`].
    pub fn set_reader_state(&self, state: agent_bus::StoreReaderState) {
        self.inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .reader_state = state;
    }

    /// `"running"` while both watcher and reader are healthy, `"inert: store_meta missing"`
    /// when reading a pre-migration store lacking `store_meta`, `"error: <reason>"`
    /// while `read_seq` is failing, or `"stopped: <reason>"` if the OS watcher
    /// failed to initialize or re-arm.
    pub fn label(&self) -> String {
        let g = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(reason) = g.watcher_stopped.as_deref() {
            return format!("stopped: {reason}");
        }
        match &g.reader_state {
            agent_bus::StoreReaderState::Running => "running".to_string(),
            agent_bus::StoreReaderState::Inert => "inert: store_meta missing".to_string(),
            agent_bus::StoreReaderState::Error(reason) => format!("error: {reason}"),
        }
    }

    /// True while both watcher and reader are healthy.
    #[allow(dead_code)]
    pub fn is_running(&self) -> bool {
        let g = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        g.watcher_stopped.is_none()
            && matches!(g.reader_state, agent_bus::StoreReaderState::Running)
    }
}

/// Optional write-visibility barrier callback executed on the watcher thread
/// before notifying the funnel on write events.
pub type WriteBarrierHook = Arc<dyn Fn() + Send + Sync>;

/// Background OS watcher thread that wakes [`agent_bus::HostVersionFunnel`] on
/// writes to a SQLite database or its `-wal` sidecar.
///
/// `db_path` is canonicalized (resolving symlinked DBs) and the OS watch is
/// armed synchronously inside [`StoreFileWatcher::start`] before returning, so
/// callers can snapshot `store_meta.seq` immediately afterwards without missing
/// a commit in the startup window.
pub struct StoreFileWatcher {
    stop_flag: Arc<AtomicBool>,
    stop_wr: OwnedFd,
    stopped: AtomicBool,
    thread: Mutex<Option<JoinHandle<()>>>,
    status: StoreBackstopStatus,
}

impl StoreFileWatcher {
    /// Canonicalizes `db_path`, opens a dedicated [`agent_store::StoreWriteBarrier`]
    /// (best-effort if the store is read-only), arms the OS watch synchronously,
    /// and spawns the blocking watcher thread. Zero timers, zero polling.
    pub fn start(db_path: impl AsRef<Path>, wake: agent_bus::StoreWake) -> anyhow::Result<Self> {
        let canon = agent_store::canonicalize_db_path(db_path);
        let barrier: Option<WriteBarrierHook> = match agent_store::StoreWriteBarrier::open(&canon) {
            Ok(b) => {
                let b = Arc::new(b);
                Some(Arc::new(move || {
                    // Best-effort bounded (200 ms) commit-visibility barrier:
                    // if a writer stalls beyond the timeout, we still wake the
                    // funnel (and on Linux IN_CLOSE_WRITE gives a second wake).
                    let _ = b.wait();
                }))
            }
            Err(e) => {
                eprintln!(
                    "agent bus: store write barrier unavailable for {} (continuing without barrier): {e:#}",
                    canon.display()
                );
                None
            }
        };
        Self::start_with_barrier(&canon, wake, barrier)
    }

    /// Like [`Self::start`], allowing callers/tests to supply an explicit
    /// write-barrier hook (or `None` when testing `-wal` unlink/recreate with
    /// zero open read-write handles).
    pub fn start_with_barrier(
        db_path: impl AsRef<Path>,
        wake: agent_bus::StoreWake,
        barrier: Option<WriteBarrierHook>,
    ) -> anyhow::Result<Self> {
        let canon = agent_store::canonicalize_db_path(db_path);
        let (stop_rd, stop_wr) = nonblocking_pipe().context("creating store watcher stop pipe")?;
        let stop_flag = Arc::new(AtomicBool::new(false));
        let status = StoreBackstopStatus::new_running();

        let state = platform::WatchState::arm(&canon, stop_rd.as_raw_fd())?;

        let stop_bg = Arc::clone(&stop_flag);
        let status_bg = status.clone();
        let thread = std::thread::Builder::new()
            .name("agent-bus-store-watch".to_string())
            .spawn(move || {
                platform::run_loop(state, stop_rd, stop_bg, wake, barrier, status_bg);
            })
            .context("spawning store watcher thread")?;

        Ok(Self {
            stop_flag,
            stop_wr,
            stopped: AtomicBool::new(false),
            thread: Mutex::new(Some(thread)),
            status,
        })
    }

    /// Cloneable handle reporting watcher and seq-reader health.
    pub fn status_handle(&self) -> StoreBackstopStatus {
        self.status.clone()
    }

    /// Signals the watcher thread via its stop pipe and joins it cleanly.
    /// Idempotent.
    pub fn stop(&self) {
        if self.stopped.swap(true, Ordering::AcqRel) {
            return;
        }
        self.stop_flag.store(true, Ordering::Release);
        write_stop_byte(self.stop_wr.as_raw_fd());
        if let Some(handle) = self.thread.lock().unwrap_or_else(|e| e.into_inner()).take() {
            let _ = handle.join();
        }
    }
}

impl Drop for StoreFileWatcher {
    fn drop(&mut self) {
        self.stop();
    }
}

fn write_stop_byte(fd: RawFd) {
    let b = [1u8; 1];
    loop {
        // SAFETY: writing one byte to owned non-blocking self-pipe.
        let n = unsafe { libc::write(fd, b.as_ptr().cast(), 1) };
        if n >= 0 {
            break;
        }
        let err = io::Error::last_os_error();
        if err.kind() == io::ErrorKind::Interrupted {
            continue;
        }
        break;
    }
}

fn wal_path_for(db_path: &Path) -> PathBuf {
    let mut os: OsString = db_path.as_os_str().to_os_string();
    os.push("-wal");
    PathBuf::from(os)
}

fn watch_dir_for(db_path: &Path) -> PathBuf {
    match db_path.parent() {
        Some(p) if !p.as_os_str().is_empty() => p.to_path_buf(),
        _ => PathBuf::from("."),
    }
}

#[cfg(target_os = "linux")]
mod platform {
    use std::ffi::CString;
    use std::os::fd::FromRawFd;
    use std::os::unix::ffi::OsStrExt;

    use super::*;

    /// Watch write/create/rename, close-after-write, and directory invalidation.
    ///
    /// - `IN_MODIFY | IN_CREATE | IN_MOVED_TO` catch active WAL/DB writes and
    ///   atomic DB renames, triggering the bounded write barrier before waking
    ///   the funnel.
    /// - `IN_CLOSE_WRITE` catches a short-lived CLI closing or dying after its
    ///   `-shm` wal-index header write, giving a second guaranteed wake if an
    ///   earlier `IN_MODIFY` raced a stalled commit. A read-only close wakes
    ///   without running the write barrier and costs one no-op `read_seq`.
    const WATCH_MASK: u32 = libc::IN_MODIFY
        | libc::IN_CLOSE_WRITE
        | libc::IN_CREATE
        | libc::IN_MOVED_TO
        | libc::IN_DELETE_SELF
        | libc::IN_MOVE_SELF;

    const WRITE_MASK: u32 = libc::IN_MODIFY | libc::IN_CREATE | libc::IN_MOVED_TO;
    const REARM_MASK: u32 =
        libc::IN_Q_OVERFLOW | libc::IN_DELETE_SELF | libc::IN_MOVE_SELF | libc::IN_IGNORED;

    pub(super) struct WatchState {
        pub(super) dir: PathBuf,
        pub(super) db_name: Vec<u8>,
        pub(super) wal_name: Vec<u8>,
        pub(super) inotify_fd: OwnedFd,
    }

    pub(super) fn open_inotify_dir(dir: &Path) -> anyhow::Result<OwnedFd> {
        // SAFETY: `inotify_init1` with valid flags returns a new owned fd.
        let fd = unsafe { libc::inotify_init1(libc::IN_NONBLOCK | libc::IN_CLOEXEC) };
        if fd < 0 {
            return Err(io::Error::last_os_error()).context("inotify_init1");
        }
        // SAFETY: `fd >= 0` is a freshly created owned descriptor.
        let inotify_fd = unsafe { OwnedFd::from_raw_fd(fd) };
        let cdir = CString::new(dir.as_os_str().as_bytes())
            .with_context(|| format!("invalid watch directory path {}", dir.display()))?;
        // SAFETY: valid owned inotify fd and NUL-terminated path.
        let wd =
            unsafe { libc::inotify_add_watch(inotify_fd.as_raw_fd(), cdir.as_ptr(), WATCH_MASK) };
        if wd < 0 {
            return Err(io::Error::last_os_error())
                .with_context(|| format!("inotify_add_watch({})", dir.display()));
        }
        Ok(inotify_fd)
    }

    impl WatchState {
        pub(super) fn arm(db_path: &Path, _stop_rd: RawFd) -> anyhow::Result<Self> {
            let dir = watch_dir_for(db_path);
            let db_name = db_path
                .file_name()
                .ok_or_else(|| {
                    anyhow::anyhow!("store path {} has no file name", db_path.display())
                })?
                .as_bytes()
                .to_vec();
            let wal_path = wal_path_for(db_path);
            let wal_name = wal_path
                .file_name()
                .expect("wal path has file name")
                .as_bytes()
                .to_vec();
            let inotify_fd = open_inotify_dir(&dir)?;
            Ok(Self {
                dir,
                db_name,
                wal_name,
                inotify_fd,
            })
        }
    }

    struct DrainResult {
        saw_write: bool,
        saw_close_write: bool,
        needs_rearm: bool,
    }

    fn drain_inotify(fd: RawFd, db_name: &[u8], wal_name: &[u8]) -> DrainResult {
        let mut buf = [0u8; 4096];
        let hdr_size = std::mem::size_of::<libc::inotify_event>();
        let mut out = DrainResult {
            saw_write: false,
            saw_close_write: false,
            needs_rearm: false,
        };
        loop {
            // SAFETY: non-blocking read into stack buffer from owned inotify fd.
            let n = unsafe { libc::read(fd, buf.as_mut_ptr().cast(), buf.len()) };
            if n < 0 {
                let err = io::Error::last_os_error();
                if err.kind() == io::ErrorKind::Interrupted {
                    continue;
                }
                if err.kind() != io::ErrorKind::WouldBlock {
                    out.needs_rearm = true;
                }
                break;
            }
            if n == 0 {
                break;
            }
            let n = n as usize;
            let mut off = 0usize;
            while off + hdr_size <= n {
                // SAFETY: `off + hdr_size <= n <= buf.len()`; `read_unaligned`
                // handles arbitrary byte offsets inside the read buffer.
                let ev = unsafe {
                    std::ptr::read_unaligned(buf.as_ptr().add(off).cast::<libc::inotify_event>())
                };
                if (ev.mask & REARM_MASK) != 0 {
                    out.needs_rearm = true;
                }
                let name_len = ev.len as usize;
                let Some(step) = hdr_size.checked_add(name_len) else {
                    out.needs_rearm = true;
                    break;
                };
                if step == 0 || off + step > n {
                    break;
                }
                if name_len > 0 {
                    let raw_name = &buf[off + hdr_size..off + step];
                    let name = raw_name.split(|&b| b == 0).next().unwrap_or(&[]);
                    if name == db_name || name == wal_name {
                        if (ev.mask & WRITE_MASK) != 0 {
                            out.saw_write = true;
                        }
                        if (ev.mask & libc::IN_CLOSE_WRITE) != 0 {
                            out.saw_close_write = true;
                        }
                    }
                }
                off += step;
            }
        }
        out
    }

    pub(super) fn run_loop(
        mut state: WatchState,
        stop_rd: OwnedFd,
        stop_flag: Arc<AtomicBool>,
        wake: agent_bus::StoreWake,
        barrier: Option<WriteBarrierHook>,
        status: StoreBackstopStatus,
    ) {
        while !stop_flag.load(Ordering::Acquire) {
            let mut fds = [
                libc::pollfd {
                    fd: state.inotify_fd.as_raw_fd(),
                    events: libc::POLLIN,
                    revents: 0,
                },
                libc::pollfd {
                    fd: stop_rd.as_raw_fd(),
                    events: libc::POLLIN,
                    revents: 0,
                },
            ];
            // SAFETY: valid 2-element pollfd array of owned fds; infinite wait (-1).
            let rc = unsafe { libc::poll(fds.as_mut_ptr(), fds.len() as libc::nfds_t, -1) };
            if rc < 0 {
                let err = io::Error::last_os_error();
                if err.kind() == io::ErrorKind::Interrupted {
                    continue;
                }
                let reason = format!("poll failed: {err}");
                eprintln!("agent bus: store backstop watcher stopped: {reason}");
                status.set_watcher_stopped(reason);
                break;
            }
            if fds[1].revents != 0 {
                drain_fd(stop_rd.as_raw_fd());
                if stop_flag.load(Ordering::Acquire) {
                    break;
                }
            }
            if fds[0].revents != 0 {
                let drained = drain_inotify(
                    state.inotify_fd.as_raw_fd(),
                    &state.db_name,
                    &state.wal_name,
                );
                if drained.needs_rearm {
                    match open_inotify_dir(&state.dir) {
                        Ok(new_fd) => {
                            state.inotify_fd = new_fd;
                            if let Some(b) = barrier.as_ref() {
                                b();
                            }
                            // Notify once after re-arming to close any overflow/re-arm gap.
                            wake.notify();
                        }
                        Err(e) => {
                            let reason = format!("{e:#}");
                            eprintln!("agent bus: store backstop watcher stopped: {reason}");
                            status.set_watcher_stopped(reason);
                            break;
                        }
                    }
                } else if drained.saw_write {
                    // Run the bounded WAL commit barrier on the watcher thread so
                    // an in-flight `-wal` -> `-shm` header commit finishes before
                    // HostVersionFunnel reads `store_meta.seq`.
                    if let Some(b) = barrier.as_ref() {
                        b();
                    }
                    wake.notify();
                } else if drained.saw_close_write {
                    // Writer already closed its fd and released SQLite locks; wake
                    // directly without touching the write lock.
                    wake.notify();
                }
            }
        }
    }
}

#[cfg(target_os = "macos")]
mod platform {
    use std::ffi::CString;
    use std::os::fd::FromRawFd;
    use std::os::unix::ffi::OsStrExt;
    use std::os::unix::fs::MetadataExt;

    use super::*;

    /// Vnode event mask verified on macOS APFS:
    /// - `NOTE_WRITE` fires for WAL extension and same-size in-place `pwrite`
    ///   after a `PASSIVE` checkpoint;
    /// - `NOTE_ATTRIB` fires for WAL `TRUNCATE` checkpoints;
    /// - `NOTE_DELETE | NOTE_RENAME | NOTE_REVOKE` detect unlink/recreate so we
    ///   reopen the new vnode immediately.
    const VNODE_FFLAGS: u32 = libc::NOTE_WRITE
        | libc::NOTE_EXTEND
        | libc::NOTE_ATTRIB
        | libc::NOTE_DELETE
        | libc::NOTE_RENAME
        | libc::NOTE_REVOKE;

    const WAKE_FFLAGS: u32 = libc::NOTE_WRITE | libc::NOTE_EXTEND | libc::NOTE_ATTRIB;
    const DEAD_FFLAGS: u32 = libc::NOTE_DELETE | libc::NOTE_RENAME | libc::NOTE_REVOKE;

    const TAG_STOP: usize = 1;
    const TAG_DIR: usize = 2;
    const TAG_DB: usize = 3;
    const TAG_WAL: usize = 4;

    struct WatchedVnode {
        _fd: OwnedFd,
        ino: (u64, u64),
    }

    pub(super) struct WatchState {
        dir: PathBuf,
        db_path: PathBuf,
        wal_path: PathBuf,
        kq: OwnedFd,
        _dir_vnode: WatchedVnode,
        db_vnode: Option<WatchedVnode>,
        wal_vnode: Option<WatchedVnode>,
    }

    fn path_ino(path: &Path) -> Option<(u64, u64)> {
        std::fs::metadata(path).ok().map(|m| (m.dev(), m.ino()))
    }

    #[allow(clippy::unnecessary_cast)]
    fn fd_ino(fd: RawFd) -> io::Result<(u64, u64)> {
        let mut st: libc::stat = unsafe { std::mem::zeroed() };
        // SAFETY: `fd` is open and `st` is valid writable storage.
        let rc = unsafe { libc::fstat(fd, &mut st) };
        if rc < 0 {
            return Err(io::Error::last_os_error());
        }
        Ok((st.st_dev as u64, st.st_ino as u64))
    }

    fn open_evtonly(path: &Path) -> io::Result<OwnedFd> {
        let cpath = CString::new(path.as_os_str().as_bytes())
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "NUL byte in path"))?;
        // SAFETY: NUL-terminated path with O_EVTONLY|O_CLOEXEC.
        let fd = unsafe {
            libc::open(
                cpath.as_ptr(),
                libc::O_RDONLY | libc::O_EVTONLY | libc::O_CLOEXEC,
            )
        };
        if fd < 0 {
            return Err(io::Error::last_os_error());
        }
        // SAFETY: `fd >= 0` is a newly opened owned descriptor.
        Ok(unsafe { OwnedFd::from_raw_fd(fd) })
    }

    fn register_vnode(kq: RawFd, fd: RawFd, tag: usize) -> io::Result<()> {
        let kev = libc::kevent {
            ident: fd as usize,
            filter: libc::EVFILT_VNODE,
            flags: libc::EV_ADD | libc::EV_CLEAR,
            fflags: VNODE_FFLAGS,
            data: 0,
            udata: std::ptr::without_provenance_mut(tag),
        };
        // SAFETY: valid kqueue fd and single kevent change.
        let rc = unsafe { libc::kevent(kq, &kev, 1, std::ptr::null_mut(), 0, std::ptr::null()) };
        if rc < 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(())
    }

    fn register_stop_pipe(kq: RawFd, stop_rd: RawFd) -> io::Result<()> {
        let kev = libc::kevent {
            ident: stop_rd as usize,
            filter: libc::EVFILT_READ,
            flags: libc::EV_ADD | libc::EV_CLEAR,
            fflags: 0,
            data: 0,
            udata: std::ptr::without_provenance_mut(TAG_STOP),
        };
        // SAFETY: valid kqueue fd and single kevent change.
        let rc = unsafe { libc::kevent(kq, &kev, 1, std::ptr::null_mut(), 0, std::ptr::null()) };
        if rc < 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(())
    }

    fn open_and_register(kq: RawFd, path: &Path, tag: usize) -> io::Result<WatchedVnode> {
        let fd = open_evtonly(path)?;
        let ino = fd_ino(fd.as_raw_fd())?;
        register_vnode(kq, fd.as_raw_fd(), tag)?;
        Ok(WatchedVnode { _fd: fd, ino })
    }

    fn try_open_and_register(kq: RawFd, path: &Path, tag: usize) -> Option<WatchedVnode> {
        open_and_register(kq, path, tag).ok()
    }

    /// Synchronizes an optional file vnode with the path currently on disk.
    /// Returns `true` if a new vnode was opened and registered (so callers
    /// should emit a post-arm wake to cover commits made before registration).
    fn sync_file_vnode(
        kq: RawFd,
        path: &Path,
        tag: usize,
        slot: &mut Option<WatchedVnode>,
        force_reopen: bool,
    ) -> bool {
        let cur_ino = path_ino(path);
        match (cur_ino, slot.as_ref().map(|v| v.ino)) {
            (None, None) => false,
            (None, Some(_)) => {
                // Closing the OwnedFd removes its EVFILT_VNODE from kqueue.
                *slot = None;
                false
            }
            (Some(disk_ino), Some(watched_ino)) if !force_reopen && disk_ino == watched_ino => {
                false
            }
            (Some(_), _) => {
                // Close any stale fd before opening/registering the new vnode.
                *slot = None;
                *slot = try_open_and_register(kq, path, tag);
                slot.is_some()
            }
        }
    }

    impl WatchState {
        pub(super) fn arm(db_path: &Path, stop_rd: RawFd) -> anyhow::Result<Self> {
            let dir = watch_dir_for(db_path);
            let wal_path = wal_path_for(db_path);

            // SAFETY: `kqueue()` allocates a new owned descriptor.
            let kq_raw = unsafe { libc::kqueue() };
            if kq_raw < 0 {
                return Err(io::Error::last_os_error()).context("kqueue");
            }
            // SAFETY: `kq_raw >= 0` is a freshly created owned descriptor.
            let kq = unsafe { OwnedFd::from_raw_fd(kq_raw) };
            let flags = unsafe { libc::fcntl(kq.as_raw_fd(), libc::F_GETFD) };
            if flags >= 0 {
                let _ =
                    unsafe { libc::fcntl(kq.as_raw_fd(), libc::F_SETFD, flags | libc::FD_CLOEXEC) };
            }

            register_stop_pipe(kq.as_raw_fd(), stop_rd)
                .context("registering stop pipe on kqueue")?;
            let dir_vnode = open_and_register(kq.as_raw_fd(), &dir, TAG_DIR)
                .with_context(|| format!("watching store directory {}", dir.display()))?;
            let db_vnode = try_open_and_register(kq.as_raw_fd(), db_path, TAG_DB);
            let wal_vnode = try_open_and_register(kq.as_raw_fd(), &wal_path, TAG_WAL);

            Ok(Self {
                dir,
                db_path: db_path.to_path_buf(),
                wal_path,
                kq,
                _dir_vnode: dir_vnode,
                db_vnode,
                wal_vnode,
            })
        }
    }

    pub(super) fn run_loop(
        mut state: WatchState,
        stop_rd: OwnedFd,
        stop_flag: Arc<AtomicBool>,
        wake: agent_bus::StoreWake,
        barrier: Option<WriteBarrierHook>,
        status: StoreBackstopStatus,
    ) {
        let mut events = [libc::kevent {
            ident: 0,
            filter: 0,
            flags: 0,
            fflags: 0,
            data: 0,
            udata: std::ptr::null_mut(),
        }; 16];

        while !stop_flag.load(Ordering::Acquire) {
            // SAFETY: blocking `kevent` wait on owned kqueue with no timeout (NULL).
            let n = unsafe {
                libc::kevent(
                    state.kq.as_raw_fd(),
                    std::ptr::null(),
                    0,
                    events.as_mut_ptr(),
                    events.len() as libc::c_int,
                    std::ptr::null(),
                )
            };
            if n < 0 {
                let err = io::Error::last_os_error();
                if err.kind() == io::ErrorKind::Interrupted {
                    continue;
                }
                let reason = format!("kevent failed: {err}");
                eprintln!("agent bus: store backstop watcher stopped: {reason}");
                status.set_watcher_stopped(reason);
                break;
            }

            let mut should_wake = false;
            let mut rearm_dir = false;
            let mut check_db = false;
            let mut force_db = false;
            let mut check_wal = false;
            let mut force_wal = false;

            for ev in &events[..n as usize] {
                match ev.udata as usize {
                    TAG_STOP => {
                        drain_fd(stop_rd.as_raw_fd());
                        if stop_flag.load(Ordering::Acquire) {
                            return;
                        }
                    }
                    TAG_DIR => {
                        if (ev.fflags & DEAD_FFLAGS) != 0 {
                            rearm_dir = true;
                        }
                        // Directory NOTE_WRITE is how macOS reports `-wal` creation
                        // or `.db` replacement after unlink.
                        check_db = true;
                        check_wal = true;
                    }
                    TAG_DB => {
                        if (ev.fflags & WAKE_FFLAGS) != 0 {
                            should_wake = true;
                        }
                        if (ev.fflags & DEAD_FFLAGS) != 0 {
                            check_db = true;
                            force_db = true;
                        }
                    }
                    TAG_WAL => {
                        if (ev.fflags & WAKE_FFLAGS) != 0 {
                            should_wake = true;
                        }
                        if (ev.fflags & DEAD_FFLAGS) != 0 {
                            check_wal = true;
                            force_wal = true;
                        }
                    }
                    _ => {}
                }
            }

            if rearm_dir {
                match open_and_register(state.kq.as_raw_fd(), &state.dir, TAG_DIR) {
                    Ok(new_dir) => {
                        state._dir_vnode = new_dir;
                        check_db = true;
                        check_wal = true;
                        should_wake = true;
                    }
                    Err(e) => {
                        let reason = format!("re-arming store directory kqueue watch: {e}");
                        eprintln!("agent bus: store backstop watcher stopped: {reason}");
                        status.set_watcher_stopped(reason);
                        break;
                    }
                }
            }

            if (check_db || state.db_vnode.is_none())
                && sync_file_vnode(
                    state.kq.as_raw_fd(),
                    &state.db_path,
                    TAG_DB,
                    &mut state.db_vnode,
                    force_db,
                )
            {
                should_wake = true;
            }
            if (check_wal || state.wal_vnode.is_none())
                && sync_file_vnode(
                    state.kq.as_raw_fd(),
                    &state.wal_path,
                    TAG_WAL,
                    &mut state.wal_vnode,
                    force_wal,
                )
            {
                should_wake = true;
            }

            if should_wake {
                // Run the bounded WAL commit barrier on the watcher thread so
                // `-wal` pwrite -> `-shm` header publication completes before
                // HostVersionFunnel reads `store_meta.seq` (covers macOS where
                // there is no IN_CLOSE_WRITE).
                if let Some(b) = barrier.as_ref() {
                    b();
                }
                wake.notify();
            }
        }
    }
}

#[cfg(not(any(target_os = "linux", target_os = "macos")))]
mod platform {
    use super::*;

    pub(super) struct WatchState;

    impl WatchState {
        pub(super) fn arm(_db_path: &Path, _stop_rd: RawFd) -> anyhow::Result<Self> {
            anyhow::bail!("OS store file watcher is not supported on this platform")
        }
    }

    pub(super) fn run_loop(
        _state: WatchState,
        _stop_rd: OwnedFd,
        _stop_flag: Arc<AtomicBool>,
        _wake: agent_bus::StoreWake,
        _barrier: Option<WriteBarrierHook>,
        _status: StoreBackstopStatus,
    ) {
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicI64, Ordering};
    use std::sync::{Arc, Condvar, Mutex};
    use std::time::{Duration, Instant};

    use agent_store::{Friction, Store, StoreSeqReader, Time};

    use super::{StoreBackstopStatus, StoreFileWatcher, wal_path_for};

    const WAIT: Duration = Duration::from_secs(5);

    fn wait_counter(counter: &(Mutex<usize>, Condvar), min: usize) -> usize {
        let deadline = Instant::now() + WAIT;
        let mut g = counter.0.lock().unwrap();
        while *g < min {
            let Some(rem) = deadline.checked_duration_since(Instant::now()) else {
                break;
            };
            let (next, res) = counter.1.wait_timeout(g, rem).unwrap();
            g = next;
            if res.timed_out() {
                break;
            }
        }
        *g
    }

    fn add_friction(store: &Store, uid: &str) {
        let mut f = Friction {
            uid: uid.into(),
            host: "workstation".into(),
            filed_by: "worker".into(),
            summary: format!("item-{uid}"),
            kind: "bug".into(),
            status: "open".into(),
            created_at: Time::now(),
            updated_at: Time::now(),
            ..Default::default()
        };
        store.add_friction(&mut f).unwrap();
    }

    #[test]
    fn status_reports_running_inert_error_and_stopped() {
        let st = StoreBackstopStatus::new_running();
        assert_eq!(st.label(), "running");
        assert!(st.is_running());

        st.set_reader_state(agent_bus::StoreReaderState::Inert);
        assert_eq!(st.label(), "inert: store_meta missing");
        assert!(!st.is_running());

        st.set_reader_state(agent_bus::StoreReaderState::Error("busy".into()));
        assert_eq!(st.label(), "error: busy");
        assert!(!st.is_running());

        st.set_reader_state(agent_bus::StoreReaderState::Running);
        assert_eq!(st.label(), "running");
        assert!(st.is_running());

        let stopped = StoreBackstopStatus::stopped("emfile");
        assert_eq!(stopped.label(), "stopped: emfile");
        assert!(!stopped.is_running());
    }

    #[test]
    fn watcher_handles_passive_checkpoint_wal_unlink_recreate_and_stop() {
        let bus = crate::require_bus!(super::super::testenv::TestBus::start_as("local"));
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("rmuxai.db");
        let wal_path = wal_path_for(&db_path);

        let store = Store::open(&db_path).unwrap();
        for i in 0..8 {
            add_friction(&store, &format!("seed-{i}"));
        }

        let wake_count = Arc::new((Mutex::new(0usize), Condvar::new()));
        let wake_count_cb = Arc::clone(&wake_count);
        let latest_seq = Arc::new(AtomicI64::new(0));
        let latest_seq_cb = Arc::clone(&latest_seq);
        let db_for_reader = db_path.clone();
        // Serializes the test's on-demand StoreSeqReader against `drop(store)`
        // in step 2 so SQLite deterministically sees zero other connections and
        // unlinks `-wal`.
        let reader_gate = Arc::new(Mutex::new(()));
        let reader_gate_cb = Arc::clone(&reader_gate);

        let (backstop, wake) = agent_bus::StoreBackstop::new(Arc::new(move || {
            let _g = reader_gate_cb.lock().unwrap();
            let reader = StoreSeqReader::open(&db_for_reader)?;
            let seq = reader.read_seq()?;
            if let Some(s) = seq {
                latest_seq_cb.store(s, Ordering::SeqCst);
            }
            let (lock, cvar) = &*wake_count_cb;
            let mut g = lock.lock().unwrap();
            *g += 1;
            cvar.notify_all();
            Ok(seq)
        }));

        // Use `start_with_barrier(..., None)` here specifically so no persistent
        // barrier handle keeps `-wal` pinned open when step 2 unlinks `-wal`.
        let watcher = StoreFileWatcher::start_with_barrier(&db_path, wake, None).unwrap();
        assert_eq!(watcher.status_handle().label(), "running");

        let host_ver = Arc::new(agent_bus::HostVersionState::new());
        let funnel = agent_bus::HostVersionFunnel::start_with_backstop(
            &bus.conn,
            "local",
            Arc::clone(&host_ver),
            None,
            Some(backstop),
        )
        .unwrap();
        assert_eq!(host_ver.host_ver(), 1);

        // 1. PASSIVE checkpoint resets WAL frame counter without shrinking -wal;
        //    the next commit overwrites frame 1 in-place (same file size on APFS/ext4).
        let wal_size_before = {
            let _g = reader_gate.lock().unwrap();
            store.wal_checkpoint("PASSIVE").unwrap();
            std::fs::metadata(&wal_path).unwrap().len()
        };
        add_friction(&store, "inplace-1");
        let wal_size_after = std::fs::metadata(&wal_path).unwrap().len();
        assert_eq!(
            wal_size_before, wal_size_after,
            "PASSIVE checkpoint + single row should overwrite -wal in place"
        );
        assert_eq!(
            host_ver.wait_ver(2, WAIT),
            2,
            "watcher must wake funnel on same-size in-place WAL pwrite"
        );

        // 2. Close ALL SQLite connections under `reader_gate` so SQLite unlinks
        //    `-wal`, then reopen and commit so `-wal` is recreated with a new inode.
        {
            let _g = reader_gate.lock().unwrap();
            drop(store);
            assert!(
                !wal_path.exists(),
                "closing the last SQLite connection must unlink -wal"
            );
        }
        let calls_before = *wake_count.0.lock().unwrap();
        let reopened = Store::open(&db_path).unwrap();
        add_friction(&reopened, "after-recreate");
        assert!(
            wait_counter(&wake_count, calls_before + 1) > calls_before,
            "watcher must wake after -wal unlink and recreate"
        );
        assert_eq!(
            host_ver.wait_ver(3, WAIT),
            3,
            "funnel must bump host_ver after -wal recreate"
        );

        // 3. Subsequent write on the newly created `-wal` inode must ALSO wake.
        add_friction(&reopened, "second-after-recreate");
        assert_eq!(
            host_ver.wait_ver(4, WAIT),
            4,
            "re-armed watcher must keep observing writes on recreated -wal"
        );
        assert!(latest_seq.load(Ordering::SeqCst) >= 11);

        // 4. Clean stop joins watcher thread promptly and is idempotent.
        watcher.stop();
        watcher.stop();
        funnel.stop();
    }

    #[test]
    fn watcher_handles_symlinked_db_and_atomic_db_rename() {
        let bus = crate::require_bus!(super::super::testenv::TestBus::start_as("local"));
        let real_dir = tempfile::tempdir().unwrap();
        let link_dir = tempfile::tempdir().unwrap();
        let real_db = real_dir.path().join("rmuxai.db");
        let link_db = link_dir.path().join("linked.db");

        let store = Store::open(&real_db).unwrap();
        std::os::unix::fs::symlink(&real_db, &link_db).unwrap();

        // Arm via the symlink path: watcher + reader must canonicalize to real_dir/rmuxai.db.
        let seq_reader = Arc::new(StoreSeqReader::open(&link_db).unwrap());
        let (backstop, wake) =
            agent_bus::StoreBackstop::new(Arc::new(move || seq_reader.read_seq()));
        let watcher = StoreFileWatcher::start(&link_db, wake).unwrap();

        let host_ver = Arc::new(agent_bus::HostVersionState::new());
        let funnel = agent_bus::HostVersionFunnel::start_with_backstop(
            &bus.conn,
            "local",
            Arc::clone(&host_ver),
            None,
            Some(backstop),
        )
        .unwrap();

        // 1. Write via the real target file -> watcher watching canonical target wakes!
        add_friction(&store, "via-symlink");
        assert_eq!(
            host_ver.wait_ver(2, WAIT),
            2,
            "watcher armed on symlinked db_path must catch writes to canonical target"
        );

        // 2. Atomic DB rename replacing real_db with a new DB containing higher seq.
        let alt_db = real_dir.path().join("restored.db");
        {
            let alt = Store::open(&alt_db).unwrap();
            for i in 0..5 {
                add_friction(&alt, &format!("restored-{i}"));
            }
        }
        drop(store);
        let _ = std::fs::remove_file(wal_path_for(&real_db));
        let _ = std::fs::remove_file(format!("{}-shm", real_db.display()));
        std::fs::rename(&alt_db, &real_db).unwrap();

        assert_eq!(
            host_ver.wait_ver(3, WAIT),
            3,
            "watcher + StoreSeqReader must catch atomic DB rename replacement"
        );

        watcher.stop();
        funnel.stop();
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn watcher_rearms_and_wakes_on_in_q_overflow() {
        use std::os::fd::AsRawFd;
        use std::sync::atomic::AtomicBool;

        let bus = crate::require_bus!(super::super::testenv::TestBus::start_as("local"));
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("rmuxai.db");
        let store = Store::open(&db_path).unwrap();

        let seq_reader = Arc::new(StoreSeqReader::open(&db_path).unwrap());
        let (backstop, wake) =
            agent_bus::StoreBackstop::new(Arc::new(move || seq_reader.read_seq()));

        let host_ver = Arc::new(agent_bus::HostVersionState::new());
        let funnel = agent_bus::HostVersionFunnel::start_with_backstop(
            &bus.conn,
            "local",
            Arc::clone(&host_ver),
            None,
            Some(backstop),
        )
        .unwrap();

        // Inject a synthetic inotify fd (pipe) into the real `platform::run_loop`
        // so we can deliver an exact `IN_Q_OVERFLOW` event with zero kernel flooding.
        let (fake_rd, fake_wr) = super::super::watch::nonblocking_pipe().unwrap();
        let (stop_rd, stop_wr) = super::super::watch::nonblocking_pipe().unwrap();
        let stop_flag = Arc::new(AtomicBool::new(false));
        let status = StoreBackstopStatus::new_running();
        let state = super::platform::WatchState {
            dir: dir.path().to_path_buf(),
            db_name: b"rmuxai.db".to_vec(),
            wal_name: b"rmuxai.db-wal".to_vec(),
            inotify_fd: fake_rd,
        };
        let stop_bg = Arc::clone(&stop_flag);
        let status_bg = status.clone();
        let handle = std::thread::spawn(move || {
            super::platform::run_loop(state, stop_rd, stop_bg, wake, None, status_bg);
        });

        // Commit a row while the fake pipe (not watching the dir) is active, then
        // inject `IN_Q_OVERFLOW`. The loop MUST re-arm a real inotify watch on
        // `dir` and wake the funnel to catch the commit!
        add_friction(&store, "during-overflow");
        let ev = libc::inotify_event {
            wd: -1,
            mask: libc::IN_Q_OVERFLOW,
            cookie: 0,
            len: 0,
        };
        let bytes = unsafe {
            std::slice::from_raw_parts(
                (&ev as *const libc::inotify_event).cast::<u8>(),
                std::mem::size_of::<libc::inotify_event>(),
            )
        };
        let n = unsafe { libc::write(fake_wr.as_raw_fd(), bytes.as_ptr().cast(), bytes.len()) };
        assert_eq!(n as usize, bytes.len());
        drop(fake_wr);

        assert_eq!(
            host_ver.wait_ver(2, WAIT),
            2,
            "IN_Q_OVERFLOW must trigger re-arm + post-rearm wake catching missed commit"
        );

        // Now verify the freshly re-armed REAL inotify watch catches a new commit!
        add_friction(&store, "after-overflow-rearm");
        assert_eq!(
            host_ver.wait_ver(3, WAIT),
            3,
            "re-armed real inotify watch after IN_Q_OVERFLOW must catch subsequent commits"
        );
        assert_eq!(status.label(), "running");

        stop_flag.store(true, Ordering::Release);
        super::write_stop_byte(stop_wr.as_raw_fd());
        handle.join().unwrap();
        funnel.stop();
    }
}
