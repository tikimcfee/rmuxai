//! Zero-timer OS file watcher for SQLite store writes (`inotify` on Linux,
//! `kqueue` on macOS).
//!
//! Feeds [`agent_bus::StoreWake`] whenever `<db_name>` or `<db_name>-wal` is
//! modified, created, replaced, or (on Linux) closed after write so
//! [`agent_bus::HostVersionFunnel`] re-reads `store_meta.seq` /
//! `store_slice_seq` without timers or polling.
//!
//! On every write notification (`IN_MODIFY` / `IN_CREATE` / `IN_MOVED_TO` on
//! Linux; `NOTE_WRITE` / `NOTE_EXTEND` / `NOTE_ATTRIB` on macOS), the watcher
//! runs a dedicated [`agent_store::StoreWriteBarrier`] (`BEGIN IMMEDIATE;
//! ROLLBACK;`, bounded by 200 ms, zero WAL writes) **on this watcher thread**
//! before waking the funnel. Because all write transactions in `agent-store`
//! use `BEGIN IMMEDIATE`, writers honor `busy_timeout` cleanly under WAL
//! contention and never hit immediate deferred-upgrade `SQLITE_BUSY`. If the
//! barrier times out with `store_meta.seq` still unchanged, the watcher sets a
//! fail-safe `barrier_pending` flag, surfaces `"degraded: barrier timeout: ..."`
//! in [`StoreBackstopStatus`], and retries on the next OS or Zenoh event (zero
//! timers).

use std::ffi::OsString;
use std::io;
use std::os::fd::{AsRawFd, OwnedFd, RawFd};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::thread::JoinHandle;

use anyhow::Context as _;

#[cfg(any(target_os = "linux", target_os = "macos"))]
use super::bus_sock::drain_fd;
use super::watch::nonblocking_pipe;

/// Reads an atomic per-slice sequence snapshot from [`agent_store::StoreSeqReader`]
/// and converts it into [`agent_bus::StoreSeqSnapshot`] without coupling
/// `agent-bus` to `agent-store`.
pub fn read_bus_snapshot(
    reader: &agent_store::StoreSeqReader,
) -> anyhow::Result<Option<agent_bus::StoreSeqSnapshot>> {
    Ok(reader
        .read_snapshot()?
        .map(|s| agent_bus::StoreSeqSnapshot {
            total: s.total,
            slices: s.slices,
        }))
}

struct StatusState {
    watcher_stopped: Option<String>,
    barrier_degraded: Option<String>,
    reader_state: agent_bus::StoreReaderState,
}

/// Live health of the store-level version backstop (both the OS file watcher,
/// the conditional write barrier, and the sequence reader), surfaced in
/// `agent bus status`.
#[derive(Clone)]
pub struct StoreBackstopStatus {
    inner: Arc<(Mutex<StatusState>, Condvar)>,
}

impl StoreBackstopStatus {
    fn new_running() -> Self {
        Self {
            inner: Arc::new((
                Mutex::new(StatusState {
                    watcher_stopped: None,
                    barrier_degraded: None,
                    reader_state: agent_bus::StoreReaderState::Running,
                }),
                Condvar::new(),
            )),
        }
    }

    /// Creates a status handle already marked `"stopped: <reason>"` (for when
    /// backstop initialization itself fails during `serve_bus`).
    pub fn stopped(reason: impl Into<String>) -> Self {
        Self {
            inner: Arc::new((
                Mutex::new(StatusState {
                    watcher_stopped: Some(reason.into()),
                    barrier_degraded: None,
                    reader_state: agent_bus::StoreReaderState::Running,
                }),
                Condvar::new(),
            )),
        }
    }

    #[cfg(any(target_os = "linux", target_os = "macos"))]
    fn set_watcher_stopped(&self, reason: String) {
        self.inner
            .0
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .watcher_stopped = Some(reason);
        self.inner.1.notify_all();
    }

    fn set_barrier_degraded(&self, reason: String) {
        self.inner
            .0
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .barrier_degraded = Some(reason);
        self.inner.1.notify_all();
    }

    fn clear_barrier_degraded(&self) {
        self.inner
            .0
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .barrier_degraded = None;
        self.inner.1.notify_all();
    }

    /// Records the latest `store_meta.seq` reader health reported by
    /// [`agent_bus::HostVersionFunnel`].
    pub fn set_reader_state(&self, state: agent_bus::StoreReaderState) {
        self.inner
            .0
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .reader_state = state;
        self.inner.1.notify_all();
    }

    fn label_from(g: &StatusState) -> String {
        if let Some(reason) = g.watcher_stopped.as_deref() {
            return format!("stopped: {reason}");
        }
        match &g.reader_state {
            agent_bus::StoreReaderState::Inert => return "inert: store_meta missing".to_string(),
            agent_bus::StoreReaderState::Error(reason) => return format!("error: {reason}"),
            agent_bus::StoreReaderState::Running => {}
        }
        if let Some(reason) = g.barrier_degraded.as_deref() {
            return format!("degraded: barrier timeout: {reason}");
        }
        "running".to_string()
    }

    /// `"running"` while watcher, barrier, and reader are healthy;
    /// `"degraded: barrier timeout: <reason>"` while a timed-out write barrier
    /// is pending retry on the next event; `"inert: store_meta missing"` on a
    /// pre-migration store; `"error: <reason>"` while `read_seq` is failing; or
    /// `"stopped: <reason>"` if the OS watcher failed to initialize or re-arm.
    pub fn label(&self) -> String {
        let g = self.inner.0.lock().unwrap_or_else(|e| e.into_inner());
        Self::label_from(&g)
    }

    /// True while watcher, barrier, and reader are all healthy.
    #[allow(dead_code)]
    pub fn is_running(&self) -> bool {
        let g = self.inner.0.lock().unwrap_or_else(|e| e.into_inner());
        g.watcher_stopped.is_none()
            && g.barrier_degraded.is_none()
            && matches!(g.reader_state, agent_bus::StoreReaderState::Running)
    }

    /// Test-only Condvar wait until `pred(&label)` holds or `timeout` elapses
    /// (zero sleeps, zero busy loops).
    #[cfg(test)]
    fn wait_label(&self, pred: impl Fn(&str) -> bool, timeout: std::time::Duration) -> String {
        let deadline = std::time::Instant::now() + timeout;
        let mut g = self.inner.0.lock().unwrap_or_else(|e| e.into_inner());
        loop {
            let label = Self::label_from(&g);
            if pred(&label) {
                return label;
            }
            let Some(rem) = deadline.checked_duration_since(std::time::Instant::now()) else {
                return label;
            };
            let (next, res) = self
                .inner
                .1
                .wait_timeout(g, rem)
                .unwrap_or_else(|e| e.into_inner());
            g = next;
            if res.timed_out() {
                return Self::label_from(&g);
            }
        }
    }
}

/// Optional write-visibility barrier callback executed on the watcher thread
/// on write wakes (and when retrying a previously timed-out barrier).
pub type WriteBarrierHook = Arc<dyn Fn() -> anyhow::Result<()> + Send + Sync>;

type SeqTotalHook = Arc<dyn Fn() -> anyhow::Result<Option<i64>> + Send + Sync>;

#[allow(dead_code)]
pub(super) struct WatcherDriver {
    wake: agent_bus::StoreWake,
    barrier: Option<WriteBarrierHook>,
    read_seq: Option<SeqTotalHook>,
    barrier_pending: Arc<AtomicBool>,
    status: StoreBackstopStatus,
}

#[allow(dead_code)]
impl WatcherDriver {
    fn new(
        wake: agent_bus::StoreWake,
        barrier: Option<WriteBarrierHook>,
        read_seq: Option<SeqTotalHook>,
        barrier_pending: Arc<AtomicBool>,
        status: StoreBackstopStatus,
    ) -> Self {
        Self {
            wake,
            barrier,
            read_seq,
            barrier_pending,
            status,
        }
    }

    #[cfg(any(target_os = "linux", target_os = "macos"))]
    fn set_watcher_stopped(&self, reason: String) {
        self.status.set_watcher_stopped(reason);
    }

    #[cfg(any(target_os = "linux", target_os = "macos"))]
    fn on_retry(&self) {
        if self.barrier_pending.load(Ordering::Acquire) {
            self.run_barrier_and_wake();
        }
    }

    #[cfg(any(target_os = "linux", target_os = "macos"))]
    fn on_event(&self, is_write_wake: bool) {
        if is_write_wake || self.barrier_pending.load(Ordering::Acquire) {
            self.run_barrier_and_wake();
        } else {
            self.wake.notify();
        }
    }

    #[cfg(any(target_os = "linux", target_os = "macos"))]
    fn run_barrier_and_wake(&self) {
        let Some(barrier) = self.barrier.as_ref() else {
            self.wake.notify();
            return;
        };
        let before_seq = self.read_seq.as_ref().and_then(|r| r().ok().flatten());
        match barrier() {
            Ok(()) => {
                self.barrier_pending.store(false, Ordering::Release);
                self.status.clear_barrier_degraded();
            }
            Err(e) => {
                let after_seq = self.read_seq.as_ref().and_then(|r| r().ok().flatten());
                let seq_moved = match (before_seq, after_seq) {
                    (Some(b), Some(a)) => a != b,
                    (None, Some(_)) => true,
                    _ => false,
                };
                if seq_moved {
                    self.barrier_pending.store(false, Ordering::Release);
                    self.status.clear_barrier_degraded();
                } else {
                    self.barrier_pending.store(true, Ordering::Release);
                    self.status.set_barrier_degraded(format!("{e:#}"));
                }
            }
        }
        self.wake.notify();
    }
}

/// Background OS watcher thread that wakes [`agent_bus::HostVersionFunnel`] on
/// writes to a SQLite database or its `-wal` sidecar.
///
/// `db_path` is canonicalized (resolving symlinked DBs) and the OS watch is
/// armed synchronously inside [`StoreFileWatcher::start`] before returning, so
/// callers can snapshot `store_meta.seq` / `store_slice_seq` immediately
/// afterwards without missing a commit in the startup window.
pub struct StoreFileWatcher {
    stop_flag: Arc<AtomicBool>,
    retry_flag: Arc<AtomicBool>,
    barrier_pending: Arc<AtomicBool>,
    ctrl_wr: Arc<OwnedFd>,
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
                Some(Arc::new(move || b.wait()))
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
    /// zero open SQLite handles on the watcher).
    pub fn start_with_barrier(
        db_path: impl AsRef<Path>,
        wake: agent_bus::StoreWake,
        barrier: Option<WriteBarrierHook>,
    ) -> anyhow::Result<Self> {
        let canon = agent_store::canonicalize_db_path(db_path);
        let (ctrl_rd, ctrl_wr) = nonblocking_pipe().context("creating store watcher ctrl pipe")?;
        let ctrl_wr = Arc::new(ctrl_wr);
        let stop_flag = Arc::new(AtomicBool::new(false));
        let retry_flag = Arc::new(AtomicBool::new(false));
        let barrier_pending = Arc::new(AtomicBool::new(false));
        let status = StoreBackstopStatus::new_running();

        let state = platform::WatchState::arm(&canon, ctrl_rd.as_raw_fd())?;

        // Open a dedicated read-only seq handle ONLY when a barrier is present
        // (used to tell whether `seq` moved across a barrier timeout, while
        // `barrier = None` keeps zero SQLite handles open).
        let read_seq: Option<SeqTotalHook> = if barrier.is_some() {
            match agent_store::StoreSeqReader::open(&canon) {
                Ok(reader) => {
                    let reader = Arc::new(reader);
                    Some(Arc::new(move || reader.read_seq()))
                }
                Err(e) => {
                    eprintln!(
                        "agent bus: store watcher seq reader unavailable for {}: {e:#}",
                        canon.display()
                    );
                    None
                }
            }
        } else {
            None
        };

        let driver = WatcherDriver::new(
            wake,
            barrier,
            read_seq,
            Arc::clone(&barrier_pending),
            status.clone(),
        );

        let stop_bg = Arc::clone(&stop_flag);
        let retry_bg = Arc::clone(&retry_flag);
        let thread = std::thread::Builder::new()
            .name("agent-bus-store-watch".to_string())
            .spawn(move || {
                platform::run_loop(state, ctrl_rd, stop_bg, retry_bg, driver);
            })
            .context("spawning store watcher thread")?;

        Ok(Self {
            stop_flag,
            retry_flag,
            barrier_pending,
            ctrl_wr,
            stopped: AtomicBool::new(false),
            thread: Mutex::new(Some(thread)),
            status,
        })
    }

    /// Non-blocking callback handed to [`agent_bus::StoreBackstop::with_retry_barrier`]:
    /// when `barrier_pending` is set after a barrier timeout, wakes the watcher
    /// thread on the next Zenoh event so it retries the barrier without any timer.
    /// When `barrier_pending` is false (the steady state), this is a single
    /// atomic load with zero syscalls.
    pub fn retry_barrier_handle(&self) -> agent_bus::RetryBarrierHook {
        let pending = Arc::clone(&self.barrier_pending);
        let retry = Arc::clone(&self.retry_flag);
        let stop = Arc::clone(&self.stop_flag);
        let ctrl_wr = Arc::clone(&self.ctrl_wr);
        Arc::new(move || {
            if !pending.load(Ordering::Acquire) || stop.load(Ordering::Acquire) {
                return;
            }
            if !retry.swap(true, Ordering::AcqRel) {
                write_stop_byte(ctrl_wr.as_raw_fd());
            }
        })
    }

    /// Cloneable handle reporting watcher, barrier, and seq-reader health.
    pub fn status_handle(&self) -> StoreBackstopStatus {
        self.status.clone()
    }

    /// True while a timed-out write barrier is pending retry on the next event.
    #[cfg(test)]
    pub fn is_barrier_pending(&self) -> bool {
        self.barrier_pending.load(Ordering::Acquire)
    }

    /// Signals the watcher thread via its control pipe and joins it cleanly.
    /// Idempotent.
    pub fn stop(&self) {
        if self.stopped.swap(true, Ordering::AcqRel) {
            return;
        }
        self.stop_flag.store(true, Ordering::Release);
        write_stop_byte(self.ctrl_wr.as_raw_fd());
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
    ///   atomic DB renames, running the bounded write barrier before waking
    ///   the funnel.
    /// - `IN_CLOSE_WRITE` catches a short-lived CLI closing or dying after its
    ///   `-shm` wal-index header write, waking directly when healthy and
    ///   retrying any pending timed-out barrier when degraded.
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
        pub(super) fn arm(db_path: &Path, _ctrl_rd: RawFd) -> anyhow::Result<Self> {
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
        ctrl_rd: OwnedFd,
        stop_flag: Arc<AtomicBool>,
        retry_flag: Arc<AtomicBool>,
        driver: WatcherDriver,
    ) {
        while !stop_flag.load(Ordering::Acquire) {
            let mut fds = [
                libc::pollfd {
                    fd: state.inotify_fd.as_raw_fd(),
                    events: libc::POLLIN,
                    revents: 0,
                },
                libc::pollfd {
                    fd: ctrl_rd.as_raw_fd(),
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
                driver.set_watcher_stopped(reason);
                break;
            }
            let mut should_retry = false;
            if fds[1].revents != 0 {
                drain_fd(ctrl_rd.as_raw_fd());
                if stop_flag.load(Ordering::Acquire) {
                    break;
                }
                if retry_flag.swap(false, Ordering::AcqRel) {
                    should_retry = true;
                }
            }
            let mut handled_os_event = false;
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
                            driver.on_event(true);
                            handled_os_event = true;
                        }
                        Err(e) => {
                            let reason = format!("{e:#}");
                            eprintln!("agent bus: store backstop watcher stopped: {reason}");
                            driver.set_watcher_stopped(reason);
                            break;
                        }
                    }
                } else if drained.saw_write {
                    driver.on_event(true);
                    handled_os_event = true;
                } else if drained.saw_close_write {
                    // Writer closed its fd: wake directly when healthy, or
                    // retry a previously timed-out barrier when degraded.
                    driver.on_event(false);
                    handled_os_event = true;
                }
            }
            if should_retry && !handled_os_event {
                driver.on_retry();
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

    const TAG_CTRL: usize = 1;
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

    fn register_ctrl_pipe(kq: RawFd, ctrl_rd: RawFd) -> io::Result<()> {
        let kev = libc::kevent {
            ident: ctrl_rd as usize,
            filter: libc::EVFILT_READ,
            flags: libc::EV_ADD | libc::EV_CLEAR,
            fflags: 0,
            data: 0,
            udata: std::ptr::without_provenance_mut(TAG_CTRL),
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
        pub(super) fn arm(db_path: &Path, ctrl_rd: RawFd) -> anyhow::Result<Self> {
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

            register_ctrl_pipe(kq.as_raw_fd(), ctrl_rd)
                .context("registering ctrl pipe on kqueue")?;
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
        ctrl_rd: OwnedFd,
        stop_flag: Arc<AtomicBool>,
        retry_flag: Arc<AtomicBool>,
        driver: WatcherDriver,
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
                driver.set_watcher_stopped(reason);
                break;
            }

            let mut should_wake = false;
            let mut should_retry = false;
            let mut rearm_dir = false;
            let mut check_db = false;
            let mut force_db = false;
            let mut check_wal = false;
            let mut force_wal = false;

            for ev in &events[..n as usize] {
                match ev.udata as usize {
                    TAG_CTRL => {
                        drain_fd(ctrl_rd.as_raw_fd());
                        if stop_flag.load(Ordering::Acquire) {
                            return;
                        }
                        if retry_flag.swap(false, Ordering::AcqRel) {
                            should_retry = true;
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
                        driver.set_watcher_stopped(reason);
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
                driver.on_event(true);
            } else if should_retry {
                driver.on_retry();
            }
        }
    }
}

#[cfg(not(any(target_os = "linux", target_os = "macos")))]
mod platform {
    use super::*;

    pub(super) struct WatchState;

    impl WatchState {
        pub(super) fn arm(_db_path: &Path, _ctrl_rd: RawFd) -> anyhow::Result<Self> {
            anyhow::bail!("OS store file watcher is not supported on this platform")
        }
    }

    pub(super) fn run_loop(
        _state: WatchState,
        _ctrl_rd: OwnedFd,
        _stop_flag: Arc<AtomicBool>,
        _retry_flag: Arc<AtomicBool>,
        _driver: WatcherDriver,
    ) {
    }
}

/// Event-driven OS file watcher for a git-backed practice store's `main` ref
/// (loose `refs/heads/main` and `packed-refs`, using `inotify` on Linux and
/// `kqueue` on macOS; zero timers, zero polling).
///
/// Fires `on_main_moved(new_sha)` whenever `refs/heads/main` moves (including
/// direct commits in the live checkout, `git pack-refs`, and our own
/// `practice_edit`/`accept` commits — producing a harmless duplicate
/// `changed(practice)` event on our own ops that `Model` deduplicates by
/// `host_ver`), deduplicated per watcher by resolved commit SHA via
/// `agent-source`. Note: watches standard loose refs + `packed-refs`; git
/// reftable repositories are not covered.
pub struct PracticeRefWatcher {
    stop_flag: Arc<AtomicBool>,
    ctrl_wr: Arc<OwnedFd>,
    stopped: AtomicBool,
    thread: Mutex<Option<JoinHandle<()>>>,
}

impl PracticeRefWatcher {
    /// Arms OS watches synchronously on `<common_dir>/refs/heads` and
    /// `<common_dir>` before returning, snapshots the current `refs/heads/main`
    /// SHA, and spawns the blocking watcher thread.
    pub fn start(
        store_root: impl AsRef<Path>,
        on_main_moved: Arc<dyn Fn(&str) + Send + Sync>,
    ) -> anyhow::Result<Self> {
        let store_root = store_root.as_ref().to_path_buf();
        let git = agent_source::GitSource::open(&store_root).with_context(|| {
            format!(
                "opening git practice store {} for ref watcher",
                store_root.display()
            )
        })?;
        let common_dir = git.common_dir()?;
        let initial_rev = git.resolve_commit("refs/heads/main")?.unwrap_or_default();

        let (ctrl_rd, ctrl_wr) =
            nonblocking_pipe().context("creating practice ref watcher ctrl pipe")?;
        let ctrl_wr = Arc::new(ctrl_wr);
        let stop_flag = Arc::new(AtomicBool::new(false));
        let state = ref_platform::RefWatchState::arm(&common_dir, ctrl_rd.as_raw_fd())?;

        let stop_t = Arc::clone(&stop_flag);
        let handle = std::thread::Builder::new()
            .name("practice-ref-watch".into())
            .spawn(move || {
                let mut last_rev = initial_rev;
                ref_platform::run_ref_loop(state, ctrl_rd, stop_t, || {
                    if let Ok(g) = agent_source::GitSource::open(&store_root)
                        && let Ok(Some(cur)) = g.resolve_commit("refs/heads/main")
                        && cur != last_rev
                    {
                        last_rev = cur.clone();
                        on_main_moved(&cur);
                    }
                });
            })
            .context("spawning practice ref watcher thread")?;

        Ok(Self {
            stop_flag,
            ctrl_wr,
            stopped: AtomicBool::new(false),
            thread: Mutex::new(Some(handle)),
        })
    }

    pub fn stop(&self) {
        if self.stopped.swap(true, Ordering::AcqRel) {
            return;
        }
        self.stop_flag.store(true, Ordering::Release);
        write_stop_byte(self.ctrl_wr.as_raw_fd());
        if let Some(handle) = self.thread.lock().unwrap_or_else(|e| e.into_inner()).take() {
            let _ = handle.join();
        }
    }
}

impl Drop for PracticeRefWatcher {
    fn drop(&mut self) {
        self.stop();
    }
}

#[cfg(target_os = "linux")]
mod ref_platform {
    use std::ffi::CString;
    use std::os::fd::FromRawFd;
    use std::os::unix::ffi::OsStrExt;

    use super::*;

    const REF_WATCH_MASK: u32 = libc::IN_MODIFY
        | libc::IN_CLOSE_WRITE
        | libc::IN_CREATE
        | libc::IN_MOVED_TO
        | libc::IN_DELETE
        | libc::IN_DELETE_SELF
        | libc::IN_MOVE_SELF;

    pub(super) struct RefWatchState {
        common_dir: PathBuf,
        heads_dir: PathBuf,
        inotify_fd: OwnedFd,
        common_wd: i32,
        heads_wd: Option<i32>,
    }

    fn add_watch(fd: RawFd, dir: &Path) -> anyhow::Result<i32> {
        let cdir = CString::new(dir.as_os_str().as_bytes())
            .with_context(|| format!("invalid git ref dir {}", dir.display()))?;
        // SAFETY: valid owned inotify fd and NUL-terminated path.
        let wd = unsafe { libc::inotify_add_watch(fd, cdir.as_ptr(), REF_WATCH_MASK) };
        if wd < 0 {
            return Err(io::Error::last_os_error())
                .with_context(|| format!("inotify_add_watch({})", dir.display()));
        }
        Ok(wd)
    }

    impl RefWatchState {
        pub(super) fn arm(common_dir: &Path, _ctrl_rd: RawFd) -> anyhow::Result<Self> {
            // SAFETY: valid flags to inotify_init1.
            let fd = unsafe { libc::inotify_init1(libc::IN_NONBLOCK | libc::IN_CLOEXEC) };
            if fd < 0 {
                return Err(io::Error::last_os_error()).context("inotify_init1");
            }
            // SAFETY: `fd >= 0` is freshly created.
            let inotify_fd = unsafe { OwnedFd::from_raw_fd(fd) };
            let common_wd = add_watch(inotify_fd.as_raw_fd(), common_dir)?;
            let heads_dir = common_dir.join("refs").join("heads");
            let heads_wd = if heads_dir.is_dir() {
                add_watch(inotify_fd.as_raw_fd(), &heads_dir).ok()
            } else {
                None
            };
            Ok(Self {
                common_dir: common_dir.to_path_buf(),
                heads_dir,
                inotify_fd,
                common_wd,
                heads_wd,
            })
        }

        fn drain(&mut self) -> bool {
            let mut buf = [0u8; 4096];
            let hdr_size = std::mem::size_of::<libc::inotify_event>();
            let mut relevant = false;
            let mut needs_rearm = false;
            loop {
                // SAFETY: non-blocking read into stack buffer from owned inotify fd.
                let n = unsafe {
                    libc::read(
                        self.inotify_fd.as_raw_fd(),
                        buf.as_mut_ptr().cast(),
                        buf.len(),
                    )
                };
                if n < 0 {
                    let err = io::Error::last_os_error();
                    if err.kind() == io::ErrorKind::Interrupted {
                        continue;
                    }
                    if err.kind() != io::ErrorKind::WouldBlock {
                        needs_rearm = true;
                    }
                    break;
                }
                if n == 0 {
                    break;
                }
                let n = n as usize;
                let mut off = 0usize;
                while off + hdr_size <= n {
                    // SAFETY: bounds checked above; read_unaligned handles alignment.
                    let ev = unsafe {
                        std::ptr::read_unaligned(
                            buf.as_ptr().add(off).cast::<libc::inotify_event>(),
                        )
                    };
                    if (ev.mask & (libc::IN_Q_OVERFLOW | libc::IN_DELETE_SELF | libc::IN_MOVE_SELF))
                        != 0
                    {
                        relevant = true;
                        needs_rearm = true;
                    }
                    let name_len = ev.len as usize;
                    let Some(step) = hdr_size.checked_add(name_len) else {
                        relevant = true;
                        break;
                    };
                    if step == 0 || off + step > n {
                        break;
                    }
                    if name_len > 0 {
                        let raw_name = &buf[off + hdr_size..off + step];
                        let name = raw_name.split(|&b| b == 0).next().unwrap_or(&[]);
                        if (self.heads_wd == Some(ev.wd) && name == b"main")
                            || (ev.wd == self.common_wd
                                && (name == b"packed-refs" || name == b"HEAD"))
                        {
                            relevant = true;
                        }
                    }
                    off += step;
                }
            }
            if needs_rearm || self.heads_wd.is_none() {
                if self.heads_dir.is_dir() {
                    self.heads_wd = add_watch(self.inotify_fd.as_raw_fd(), &self.heads_dir).ok();
                }
                if let Ok(wd) = add_watch(self.inotify_fd.as_raw_fd(), &self.common_dir) {
                    self.common_wd = wd;
                }
            }
            relevant
        }
    }

    pub(super) fn run_ref_loop(
        mut state: RefWatchState,
        ctrl_rd: OwnedFd,
        stop_flag: Arc<AtomicBool>,
        mut check_ref: impl FnMut(),
    ) {
        while !stop_flag.load(Ordering::Acquire) {
            let mut fds = [
                libc::pollfd {
                    fd: ctrl_rd.as_raw_fd(),
                    events: libc::POLLIN,
                    revents: 0,
                },
                libc::pollfd {
                    fd: state.inotify_fd.as_raw_fd(),
                    events: libc::POLLIN,
                    revents: 0,
                },
            ];
            // SAFETY: valid pollfd array of length 2.
            let rc = unsafe { libc::poll(fds.as_mut_ptr(), fds.len() as libc::nfds_t, -1) };
            if rc < 0 {
                let err = io::Error::last_os_error();
                if err.kind() == io::ErrorKind::Interrupted {
                    continue;
                }
                break;
            }
            if (fds[0].revents & (libc::POLLIN | libc::POLLHUP | libc::POLLERR)) != 0 {
                drain_fd(ctrl_rd.as_raw_fd());
                if stop_flag.load(Ordering::Acquire) {
                    break;
                }
            }
            if (fds[1].revents & (libc::POLLIN | libc::POLLERR | libc::POLLHUP)) != 0
                && state.drain()
            {
                check_ref();
            }
        }
    }
}

#[cfg(target_os = "macos")]
mod ref_platform {
    use std::fs::File;
    use std::os::fd::FromRawFd;

    use super::*;

    const VNODE_FLAGS: u32 = libc::NOTE_WRITE
        | libc::NOTE_EXTEND
        | libc::NOTE_ATTRIB
        | libc::NOTE_RENAME
        | libc::NOTE_DELETE;

    pub(super) struct RefWatchState {
        kq: OwnedFd,
        common_dir: PathBuf,
        heads_dir: PathBuf,
        _common_fd: File,
        _heads_fd: Option<File>,
        main_fd: Option<File>,
        packed_fd: Option<File>,
    }

    fn register_vnode(kq: RawFd, f: &File, ident_tag: usize) -> anyhow::Result<()> {
        let ev = libc::kevent {
            ident: f.as_raw_fd() as usize,
            filter: libc::EVFILT_VNODE,
            flags: libc::EV_ADD | libc::EV_CLEAR,
            fflags: VNODE_FLAGS,
            data: 0,
            udata: ident_tag as *mut libc::c_void,
        };
        // SAFETY: valid kqueue fd and single kevent.
        let rc = unsafe { libc::kevent(kq, &ev, 1, std::ptr::null_mut(), 0, std::ptr::null()) };
        if rc < 0 {
            return Err(io::Error::last_os_error()).context("kevent EVFILT_VNODE");
        }
        Ok(())
    }

    impl RefWatchState {
        pub(super) fn arm(common_dir: &Path, ctrl_rd: RawFd) -> anyhow::Result<Self> {
            // SAFETY: kqueue() takes no arguments.
            let kq_raw = unsafe { libc::kqueue() };
            if kq_raw < 0 {
                return Err(io::Error::last_os_error()).context("kqueue");
            }
            // SAFETY: freshly created fd.
            let kq = unsafe { OwnedFd::from_raw_fd(kq_raw) };
            let ctrl_ev = libc::kevent {
                ident: ctrl_rd as usize,
                filter: libc::EVFILT_READ,
                flags: libc::EV_ADD | libc::EV_CLEAR,
                fflags: 0,
                data: 0,
                udata: std::ptr::null_mut(),
            };
            // SAFETY: valid kqueue fd and ctrl_rd.
            let rc = unsafe {
                libc::kevent(
                    kq.as_raw_fd(),
                    &ctrl_ev,
                    1,
                    std::ptr::null_mut(),
                    0,
                    std::ptr::null(),
                )
            };
            if rc < 0 {
                return Err(io::Error::last_os_error()).context("kevent ctrl_rd");
            }
            let common_fd = File::open(common_dir)
                .with_context(|| format!("opening {}", common_dir.display()))?;
            register_vnode(kq.as_raw_fd(), &common_fd, 1)?;
            let heads_dir = common_dir.join("refs").join("heads");
            let heads_fd = File::open(&heads_dir).ok();
            if let Some(ref f) = heads_fd {
                let _ = register_vnode(kq.as_raw_fd(), f, 2);
            }
            let main_fd = File::open(heads_dir.join("main")).ok();
            if let Some(ref f) = main_fd {
                let _ = register_vnode(kq.as_raw_fd(), f, 3);
            }
            let packed_fd = File::open(common_dir.join("packed-refs")).ok();
            if let Some(ref f) = packed_fd {
                let _ = register_vnode(kq.as_raw_fd(), f, 4);
            }
            Ok(Self {
                kq,
                common_dir: common_dir.to_path_buf(),
                heads_dir,
                _common_fd: common_fd,
                _heads_fd: heads_fd,
                main_fd,
                packed_fd,
            })
        }

        fn rearm_files(&mut self) {
            if let Ok(f) = File::open(self.heads_dir.join("main")) {
                let _ = register_vnode(self.kq.as_raw_fd(), &f, 3);
                self.main_fd = Some(f);
            }
            if let Ok(f) = File::open(self.common_dir.join("packed-refs")) {
                let _ = register_vnode(self.kq.as_raw_fd(), &f, 4);
                self.packed_fd = Some(f);
            }
        }
    }

    pub(super) fn run_ref_loop(
        mut state: RefWatchState,
        ctrl_rd: OwnedFd,
        stop_flag: Arc<AtomicBool>,
        mut check_ref: impl FnMut(),
    ) {
        let mut events = [libc::kevent {
            ident: 0,
            filter: 0,
            flags: 0,
            fflags: 0,
            data: 0,
            udata: std::ptr::null_mut(),
        }; 8];
        while !stop_flag.load(Ordering::Acquire) {
            // SAFETY: valid kqueue fd and event buffer.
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
                break;
            }
            let mut saw_vnode = false;
            for ev in &events[..n as usize] {
                if ev.filter == libc::EVFILT_READ {
                    drain_fd(ctrl_rd.as_raw_fd());
                } else if ev.filter == libc::EVFILT_VNODE {
                    saw_vnode = true;
                }
            }
            if stop_flag.load(Ordering::Acquire) {
                break;
            }
            if saw_vnode {
                state.rearm_files();
                check_ref();
            }
        }
    }
}

#[cfg(not(any(target_os = "linux", target_os = "macos")))]
mod ref_platform {
    use super::*;

    pub(super) struct RefWatchState;

    impl RefWatchState {
        pub(super) fn arm(_common_dir: &Path, _ctrl_rd: RawFd) -> anyhow::Result<Self> {
            anyhow::bail!("OS practice ref watcher is not supported on this platform")
        }
    }

    pub(super) fn run_ref_loop(
        _state: RefWatchState,
        _ctrl_rd: OwnedFd,
        _stop_flag: Arc<AtomicBool>,
        _check_ref: impl FnMut(),
    ) {
    }
}

#[derive(Default)]
struct ConfigStatusState {
    disabled: Option<String>,
    stopped: Option<String>,
    last_error: Option<String>,
}

/// Live health of `<data dir>/config.json` watching and live reload in
/// `agent bus run`, surfaced in `agent bus status`.
#[derive(Clone)]
pub struct ConfigWatcherStatus {
    inner: Arc<(Mutex<ConfigStatusState>, Condvar)>,
}

impl ConfigWatcherStatus {
    pub fn new_running() -> Self {
        Self {
            inner: Arc::new((Mutex::new(ConfigStatusState::default()), Condvar::new())),
        }
    }

    pub fn disabled(reason: impl Into<String>) -> Self {
        Self {
            inner: Arc::new((
                Mutex::new(ConfigStatusState {
                    disabled: Some(reason.into()),
                    stopped: None,
                    last_error: None,
                }),
                Condvar::new(),
            )),
        }
    }

    pub fn stopped(reason: impl Into<String>) -> Self {
        Self {
            inner: Arc::new((
                Mutex::new(ConfigStatusState {
                    disabled: None,
                    stopped: Some(reason.into()),
                    last_error: None,
                }),
                Condvar::new(),
            )),
        }
    }

    #[cfg(any(target_os = "linux", target_os = "macos"))]
    pub fn set_stopped(&self, reason: String) {
        self.inner
            .0
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .stopped = Some(reason);
        self.inner.1.notify_all();
    }

    pub fn set_error(&self, reason: String) {
        self.inner
            .0
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .last_error = Some(reason);
        self.inner.1.notify_all();
    }

    pub fn clear_error(&self) {
        self.inner
            .0
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .last_error = None;
        self.inner.1.notify_all();
    }

    fn label_from(g: &ConfigStatusState) -> String {
        if let Some(reason) = g.disabled.as_deref() {
            return format!("disabled ({reason})");
        }
        if let Some(reason) = g.stopped.as_deref() {
            return format!("stopped: {reason}");
        }
        if let Some(reason) = g.last_error.as_deref() {
            return format!("error: {reason}");
        }
        "running".to_string()
    }

    pub fn label(&self) -> String {
        let g = self.inner.0.lock().unwrap_or_else(|e| e.into_inner());
        Self::label_from(&g)
    }

    #[cfg(test)]
    pub(crate) fn wait_label(
        &self,
        pred: impl Fn(&str) -> bool,
        timeout: std::time::Duration,
    ) -> String {
        let deadline = std::time::Instant::now() + timeout;
        let mut g = self.inner.0.lock().unwrap_or_else(|e| e.into_inner());
        loop {
            let label = Self::label_from(&g);
            if pred(&label) {
                return label;
            }
            let Some(rem) = deadline.checked_duration_since(std::time::Instant::now()) else {
                return label;
            };
            let (next, res) = self
                .inner
                .1
                .wait_timeout(g, rem)
                .unwrap_or_else(|e| e.into_inner());
            g = next;
            if res.timed_out() {
                return Self::label_from(&g);
            }
        }
    }
}

#[derive(PartialEq, Eq)]
enum ConfigSnap {
    Missing,
    Bytes(Vec<u8>),
    ReadErr(String),
}

fn snapshot_config_file(path: &Path) -> ConfigSnap {
    match std::fs::read(path) {
        Ok(bytes) => ConfigSnap::Bytes(bytes),
        Err(e) if e.kind() == io::ErrorKind::NotFound => ConfigSnap::Missing,
        Err(e) => ConfigSnap::ReadErr(e.to_string()),
    }
}

/// Zero-timer OS file watcher (`inotify` on Linux, `kqueue` on macOS) for
/// `<data dir>/config.json`.
///
/// Watches the parent `<data dir>` (and `config.json` itself on macOS) so
/// direct edits, creation from scratch, atomic `rename(2)` replacement, and
/// deletion all trigger `on_change` immediately without timers or polling,
/// while deduplicating unchanged bytes.
pub struct ConfigFileWatcher {
    stop_flag: Arc<AtomicBool>,
    ctrl_wr: Arc<OwnedFd>,
    stopped: AtomicBool,
    thread: Mutex<Option<JoinHandle<()>>>,
    status: ConfigWatcherStatus,
}

impl ConfigFileWatcher {
    pub fn start(
        data_dir: impl AsRef<Path>,
        status: ConfigWatcherStatus,
        on_change: Arc<dyn Fn() + Send + Sync>,
    ) -> anyhow::Result<Self> {
        let data_dir = data_dir.as_ref().to_path_buf();
        let config_path = data_dir.join(agent_base::config::CONFIG_FILE);

        let (ctrl_rd, ctrl_wr) = nonblocking_pipe().context("creating config watcher ctrl pipe")?;
        let ctrl_wr = Arc::new(ctrl_wr);
        let stop_flag = Arc::new(AtomicBool::new(false));
        let state = config_platform::ConfigWatchState::arm(&data_dir, ctrl_rd.as_raw_fd())?;
        // Snapshot strictly after arming the OS watch so no edit in the startup
        // window is missed.
        let initial_snap = snapshot_config_file(&config_path);

        let stop_t = Arc::clone(&stop_flag);
        let status_t = status.clone();
        let handle = std::thread::Builder::new()
            .name("config-watch".into())
            .spawn(move || {
                let mut last_snap = initial_snap;
                config_platform::run_config_loop(state, ctrl_rd, stop_t, &status_t, || {
                    let cur = snapshot_config_file(&config_path);
                    if cur != last_snap {
                        last_snap = cur;
                        on_change();
                    }
                });
            })
            .context("spawning config watcher thread")?;

        Ok(Self {
            stop_flag,
            ctrl_wr,
            stopped: AtomicBool::new(false),
            thread: Mutex::new(Some(handle)),
            status,
        })
    }

    #[allow(dead_code)]
    pub fn status(&self) -> ConfigWatcherStatus {
        self.status.clone()
    }

    pub fn stop(&self) {
        if self.stopped.swap(true, Ordering::AcqRel) {
            return;
        }
        self.stop_flag.store(true, Ordering::Release);
        write_stop_byte(self.ctrl_wr.as_raw_fd());
        if let Some(handle) = self.thread.lock().unwrap_or_else(|e| e.into_inner()).take() {
            let _ = handle.join();
        }
    }
}

impl Drop for ConfigFileWatcher {
    fn drop(&mut self) {
        self.stop();
    }
}

/// Reload state tracked across `<data dir>/config.json` edits in `serve_bus`:
/// - `prev_file_cfg` records the last successfully loaded file config (without
///   startup flag overrides) so restart-required notices fire ONLY when a
///   restart-required key in `config.json` actually changes.
/// - `quiet_override` preserves a startup `-q` / `--quiet=false` CLI override.
pub(crate) struct BusConfigReloadState {
    pub(crate) prev_file_cfg: agent_base::config::Config,
    pub(crate) quiet_override: Option<bool>,
}

impl BusConfigReloadState {
    pub(crate) fn new(
        prev_file_cfg: agent_base::config::Config,
        quiet_override: Option<bool>,
    ) -> Self {
        Self {
            prev_file_cfg,
            quiet_override,
        }
    }
}

/// Reloads `<data dir>/config.json` into `svc`'s live config overlay,
/// validating `termd_namespace`/`display_namespace`, invalidating the manage
/// view cache when manage-affecting keys change, keeping the previous valid
/// config on parse/validation errors, re-applying startup flag overrides, and
/// logging unknown keys or newly changed restart-required keys via `log`.
pub(crate) fn reload_bus_config(
    data_dir: &str,
    svc: &agent_service::AgentService,
    state: &Mutex<BusConfigReloadState>,
    invalidate_manage: &(dyn Fn() + Send + Sync),
    on_spawn_changed: Option<&(dyn Fn() + Send + Sync)>,
    status: &ConfigWatcherStatus,
    log: &(dyn Fn(&str) + Send + Sync),
) {
    match agent_base::config::load_from_data_dir_with_meta(data_dir) {
        Ok(mut loaded) => {
            if let Err(e) = loaded.config.validate_termd() {
                let msg = format!("{e:#}");
                log(&format!(
                    "agent bus: config reload failed (keeping previous config): {msg}"
                ));
                status.set_error(msg);
                return;
            }
            for key in &loaded.meta.unknown_keys {
                log(&format!(
                    "agent bus: {}: unknown config key {:?} (ignored)",
                    loaded.meta.path, key
                ));
            }
            let restart_changed = {
                let mut g = state.lock().unwrap_or_else(|e| e.into_inner());
                let diff = g.prev_file_cfg.restart_required_diff(&loaded.config);
                g.prev_file_cfg = loaded.config.clone();
                if let Some(q) = g.quiet_override {
                    loaded.config.quiet = q;
                }
                diff
            };
            let prev = svc.live_config();
            let _ = svc.update_live_config(loaded.config.clone());
            if !restart_changed.is_empty() {
                log(&format!(
                    "agent bus: config reloaded; restart bus to apply: {}",
                    restart_changed.join(", ")
                ));
            }
            if prev.manage_cache_affected(&loaded.config) {
                invalidate_manage();
            }
            if prev.spawn != loaded.config.spawn
                && let Some(cb) = on_spawn_changed
            {
                cb();
            }
            status.clear_error();
        }
        Err(e) => {
            let msg = format!("{e:#}");
            log(&format!(
                "agent bus: config reload failed (keeping previous config): {msg}"
            ));
            status.set_error(msg);
        }
    }
}

#[cfg(target_os = "linux")]
mod config_platform {
    use std::ffi::CString;
    use std::os::fd::FromRawFd;
    use std::os::unix::ffi::OsStrExt;

    use super::*;

    // React only to completed writes (`IN_CLOSE_WRITE`), renames, deletes, and
    // self/overflow events — NOT `IN_CREATE` / `IN_MODIFY` — so in-place writes
    // are not read mid-write.
    const CONFIG_WATCH_MASK: u32 = libc::IN_CLOSE_WRITE
        | libc::IN_MOVED_TO
        | libc::IN_MOVED_FROM
        | libc::IN_DELETE
        | libc::IN_DELETE_SELF
        | libc::IN_MOVE_SELF;

    pub(super) struct ConfigWatchState {
        data_dir: PathBuf,
        inotify_fd: OwnedFd,
        dir_wd: i32,
    }

    fn add_watch(fd: RawFd, dir: &Path) -> anyhow::Result<i32> {
        let cdir = CString::new(dir.as_os_str().as_bytes())
            .with_context(|| format!("invalid config data dir {}", dir.display()))?;
        // SAFETY: valid owned inotify fd and NUL-terminated path.
        let wd = unsafe { libc::inotify_add_watch(fd, cdir.as_ptr(), CONFIG_WATCH_MASK) };
        if wd < 0 {
            return Err(io::Error::last_os_error())
                .with_context(|| format!("inotify_add_watch({})", dir.display()));
        }
        Ok(wd)
    }

    impl ConfigWatchState {
        pub(super) fn arm(data_dir: &Path, _ctrl_rd: RawFd) -> anyhow::Result<Self> {
            // SAFETY: valid flags to inotify_init1.
            let fd = unsafe { libc::inotify_init1(libc::IN_NONBLOCK | libc::IN_CLOEXEC) };
            if fd < 0 {
                return Err(io::Error::last_os_error()).context("inotify_init1");
            }
            // SAFETY: `fd >= 0` is freshly created.
            let inotify_fd = unsafe { OwnedFd::from_raw_fd(fd) };
            let dir_wd = add_watch(inotify_fd.as_raw_fd(), data_dir)?;
            Ok(Self {
                data_dir: data_dir.to_path_buf(),
                inotify_fd,
                dir_wd,
            })
        }

        fn drain(&mut self, status: &ConfigWatcherStatus) -> bool {
            let target = agent_base::config::CONFIG_FILE.as_bytes();
            let mut buf = [0u8; 4096];
            let hdr_size = std::mem::size_of::<libc::inotify_event>();
            let mut relevant = false;
            let mut needs_rearm = false;
            loop {
                // SAFETY: non-blocking read into stack buffer from owned inotify fd.
                let n = unsafe {
                    libc::read(
                        self.inotify_fd.as_raw_fd(),
                        buf.as_mut_ptr().cast(),
                        buf.len(),
                    )
                };
                if n < 0 {
                    let err = io::Error::last_os_error();
                    if err.kind() == io::ErrorKind::Interrupted {
                        continue;
                    }
                    if err.kind() != io::ErrorKind::WouldBlock {
                        needs_rearm = true;
                    }
                    break;
                }
                if n == 0 {
                    break;
                }
                let n = n as usize;
                let mut off = 0usize;
                while off + hdr_size <= n {
                    // SAFETY: bounds checked above; read_unaligned handles alignment.
                    let ev = unsafe {
                        std::ptr::read_unaligned(
                            buf.as_ptr().add(off).cast::<libc::inotify_event>(),
                        )
                    };
                    if (ev.mask & (libc::IN_Q_OVERFLOW | libc::IN_DELETE_SELF | libc::IN_MOVE_SELF))
                        != 0
                    {
                        relevant = true;
                        needs_rearm = true;
                    }
                    let name_len = ev.len as usize;
                    let Some(step) = hdr_size.checked_add(name_len) else {
                        relevant = true;
                        break;
                    };
                    if step == 0 || off + step > n {
                        break;
                    }
                    if name_len > 0 && ev.wd == self.dir_wd {
                        let raw_name = &buf[off + hdr_size..off + step];
                        let name = raw_name.split(|&b| b == 0).next().unwrap_or(&[]);
                        if name == target {
                            relevant = true;
                        }
                    }
                    off += step;
                }
            }
            if needs_rearm {
                match add_watch(self.inotify_fd.as_raw_fd(), &self.data_dir) {
                    Ok(wd) => self.dir_wd = wd,
                    Err(e) => status.set_stopped(format!("re-arm failed: {e:#}")),
                }
            }
            relevant
        }
    }

    pub(super) fn run_config_loop(
        mut state: ConfigWatchState,
        ctrl_rd: OwnedFd,
        stop_flag: Arc<AtomicBool>,
        status: &ConfigWatcherStatus,
        mut check_cfg: impl FnMut(),
    ) {
        while !stop_flag.load(Ordering::Acquire) {
            let mut fds = [
                libc::pollfd {
                    fd: ctrl_rd.as_raw_fd(),
                    events: libc::POLLIN,
                    revents: 0,
                },
                libc::pollfd {
                    fd: state.inotify_fd.as_raw_fd(),
                    events: libc::POLLIN,
                    revents: 0,
                },
            ];
            // SAFETY: valid pollfd array of length 2.
            let rc = unsafe { libc::poll(fds.as_mut_ptr(), fds.len() as libc::nfds_t, -1) };
            if rc < 0 {
                let err = io::Error::last_os_error();
                if err.kind() == io::ErrorKind::Interrupted {
                    continue;
                }
                status.set_stopped(format!("poll failed: {err}"));
                break;
            }
            if (fds[0].revents & (libc::POLLIN | libc::POLLHUP | libc::POLLERR)) != 0 {
                drain_fd(ctrl_rd.as_raw_fd());
                if stop_flag.load(Ordering::Acquire) {
                    break;
                }
            }
            if (fds[1].revents & (libc::POLLIN | libc::POLLERR | libc::POLLHUP)) != 0
                && state.drain(status)
            {
                check_cfg();
            }
        }
    }
}

#[cfg(target_os = "macos")]
mod config_platform {
    use std::fs::File;
    use std::os::fd::FromRawFd;

    use super::*;

    const VNODE_FLAGS: u32 = libc::NOTE_WRITE
        | libc::NOTE_EXTEND
        | libc::NOTE_ATTRIB
        | libc::NOTE_RENAME
        | libc::NOTE_DELETE;

    pub(super) struct ConfigWatchState {
        kq: OwnedFd,
        config_path: PathBuf,
        _dir_fd: File,
        file_fd: Option<File>,
    }

    fn register_vnode(kq: RawFd, f: &File, ident_tag: usize) -> anyhow::Result<()> {
        let ev = libc::kevent {
            ident: f.as_raw_fd() as usize,
            filter: libc::EVFILT_VNODE,
            flags: libc::EV_ADD | libc::EV_CLEAR,
            fflags: VNODE_FLAGS,
            data: 0,
            udata: ident_tag as *mut libc::c_void,
        };
        // SAFETY: valid kqueue fd and single kevent.
        let rc = unsafe { libc::kevent(kq, &ev, 1, std::ptr::null_mut(), 0, std::ptr::null()) };
        if rc < 0 {
            return Err(io::Error::last_os_error()).context("kevent EVFILT_VNODE");
        }
        Ok(())
    }

    impl ConfigWatchState {
        pub(super) fn arm(data_dir: &Path, ctrl_rd: RawFd) -> anyhow::Result<Self> {
            // SAFETY: kqueue() takes no arguments.
            let kq_raw = unsafe { libc::kqueue() };
            if kq_raw < 0 {
                return Err(io::Error::last_os_error()).context("kqueue");
            }
            // SAFETY: freshly created fd.
            let kq = unsafe { OwnedFd::from_raw_fd(kq_raw) };
            let ctrl_ev = libc::kevent {
                ident: ctrl_rd as usize,
                filter: libc::EVFILT_READ,
                flags: libc::EV_ADD | libc::EV_CLEAR,
                fflags: 0,
                data: 0,
                udata: std::ptr::null_mut(),
            };
            // SAFETY: valid kqueue fd and ctrl_rd.
            let rc = unsafe {
                libc::kevent(
                    kq.as_raw_fd(),
                    &ctrl_ev,
                    1,
                    std::ptr::null_mut(),
                    0,
                    std::ptr::null(),
                )
            };
            if rc < 0 {
                return Err(io::Error::last_os_error()).context("kevent ctrl_rd");
            }
            let dir_fd =
                File::open(data_dir).with_context(|| format!("opening {}", data_dir.display()))?;
            register_vnode(kq.as_raw_fd(), &dir_fd, 1)?;
            let config_path = data_dir.join(agent_base::config::CONFIG_FILE);
            let file_fd = match File::open(&config_path) {
                Ok(f) => {
                    register_vnode(kq.as_raw_fd(), &f, 2)?;
                    Some(f)
                }
                Err(e) if e.kind() == io::ErrorKind::NotFound => None,
                Err(e) => {
                    return Err(e).with_context(|| format!("opening {}", config_path.display()));
                }
            };
            Ok(Self {
                kq,
                config_path,
                _dir_fd: dir_fd,
                file_fd,
            })
        }

        fn rearm_file(&mut self, status: &ConfigWatcherStatus) {
            match File::open(&self.config_path) {
                Ok(f) => match register_vnode(self.kq.as_raw_fd(), &f, 2) {
                    Ok(()) => self.file_fd = Some(f),
                    Err(e) => {
                        self.file_fd = None;
                        status.set_stopped(format!("re-arm failed: {e:#}"));
                    }
                },
                Err(e) if e.kind() == io::ErrorKind::NotFound => {
                    self.file_fd = None;
                }
                Err(e) => {
                    self.file_fd = None;
                    status.set_stopped(format!("re-arm open failed: {e}"));
                }
            }
        }
    }

    pub(super) fn run_config_loop(
        mut state: ConfigWatchState,
        ctrl_rd: OwnedFd,
        stop_flag: Arc<AtomicBool>,
        status: &ConfigWatcherStatus,
        mut check_cfg: impl FnMut(),
    ) {
        let mut events = [libc::kevent {
            ident: 0,
            filter: 0,
            flags: 0,
            fflags: 0,
            data: 0,
            udata: std::ptr::null_mut(),
        }; 8];
        while !stop_flag.load(Ordering::Acquire) {
            // SAFETY: valid kqueue fd and event buffer.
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
                status.set_stopped(format!("kevent failed: {err}"));
                break;
            }
            let mut saw_vnode = false;
            for ev in &events[..n as usize] {
                if ev.filter == libc::EVFILT_READ {
                    drain_fd(ctrl_rd.as_raw_fd());
                } else if ev.filter == libc::EVFILT_VNODE {
                    saw_vnode = true;
                }
            }
            if stop_flag.load(Ordering::Acquire) {
                break;
            }
            if saw_vnode {
                state.rearm_file(status);
                check_cfg();
            }
        }
    }
}

#[cfg(not(any(target_os = "linux", target_os = "macos")))]
mod config_platform {
    use super::*;

    pub(super) struct ConfigWatchState;

    impl ConfigWatchState {
        pub(super) fn arm(_data_dir: &Path, _ctrl_rd: RawFd) -> anyhow::Result<Self> {
            anyhow::bail!("OS config watcher is not supported on this platform")
        }
    }

    pub(super) fn run_config_loop(
        _state: ConfigWatchState,
        _ctrl_rd: OwnedFd,
        _stop_flag: Arc<AtomicBool>,
        _status: &ConfigWatcherStatus,
        _check_cfg: impl FnMut(),
    ) {
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicBool, AtomicI64, AtomicUsize, Ordering};
    use std::sync::{Arc, Condvar, Mutex, mpsc};
    use std::time::{Duration, Instant};

    use agent_store::task_items::NewTaskItem;
    use agent_store::{
        CommandRecord, OutboxVoteInput, Store, StoreSeqReader, StoreWriteBarrier, Time,
    };

    use super::{StoreBackstopStatus, StoreFileWatcher, read_bus_snapshot, wal_path_for};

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

    fn wait_status(
        status: &StoreBackstopStatus,
        pred: impl Fn(&str) -> bool,
        desc: &str,
    ) -> String {
        // Synchronized via Condvar on StoreBackstopStatus (zero sleeps, zero busy loops).
        let label = status.wait_label(&pred, WAIT);
        assert!(pred(&label), "{desc}: got status label {label:?}");
        label
    }

    fn add_report(store: &Store, tag: &str) {
        store
            .create_task_item(
                "workstation",
                &NewTaskItem {
                    kind: "report".into(),
                    title: format!("item-{tag}"),
                    created_by: "worker".into(),
                    origin_host: "workstation".into(),
                    ..Default::default()
                },
            )
            .unwrap();
    }

    #[test]
    fn status_reports_running_degraded_inert_error_and_stopped() {
        let st = StoreBackstopStatus::new_running();
        assert_eq!(st.label(), "running");
        assert!(st.is_running());

        st.set_barrier_degraded("database is locked".into());
        assert_eq!(st.label(), "degraded: barrier timeout: database is locked");
        assert!(!st.is_running());

        st.clear_barrier_degraded();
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
            add_report(&store, &format!("seed-{i}"));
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
            let snap = read_bus_snapshot(&reader)?;
            if let Some(ref s) = snap {
                latest_seq_cb.store(s.total, Ordering::SeqCst);
            }
            let (lock, cvar) = &*wake_count_cb;
            let mut g = lock.lock().unwrap();
            *g += 1;
            cvar.notify_all();
            Ok(snap)
        }));

        // Use `start_with_barrier(..., None)` here specifically so no persistent
        // SQLite handle keeps `-wal` pinned open when step 2 unlinks `-wal`.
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
        add_report(&store, "inplace-1");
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
        add_report(&reopened, "after-recreate");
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
        add_report(&reopened, "second-after-recreate");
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
            agent_bus::StoreBackstop::new(Arc::new(move || read_bus_snapshot(&seq_reader)));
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
        add_report(&store, "via-symlink");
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
                add_report(&alt, &format!("restored-{i}"));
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

    #[test]
    fn watcher_driver_runs_barrier_on_every_write_wake_and_retries_when_pending() {
        let seq_state = Arc::new(AtomicI64::new(0));
        let seq_r = Arc::clone(&seq_state);
        let barrier_calls = Arc::new(AtomicUsize::new(0));
        let barrier_calls_cb = Arc::clone(&barrier_calls);
        let fail_barrier = Arc::new(AtomicBool::new(false));
        let fail_cb = Arc::clone(&fail_barrier);
        let bump_during_fail = Arc::new(AtomicBool::new(false));
        let bump_cb = Arc::clone(&bump_during_fail);
        let seq_in_barrier = Arc::clone(&seq_state);

        let (_backstop, wake) = agent_bus::StoreBackstop::new(Arc::new(|| Ok(None)));
        let pending = Arc::new(AtomicBool::new(false));
        let status = StoreBackstopStatus::new_running();
        let driver = super::WatcherDriver::new(
            wake,
            Some(Arc::new(move || {
                barrier_calls_cb.fetch_add(1, Ordering::SeqCst);
                if fail_cb.load(Ordering::SeqCst) {
                    if bump_cb.swap(false, Ordering::SeqCst) {
                        seq_in_barrier.fetch_add(1, Ordering::SeqCst);
                    }
                    anyhow::bail!("database is locked");
                }
                Ok(())
            })),
            Some(Arc::new(move || Ok(Some(seq_r.load(Ordering::SeqCst))))),
            Arc::clone(&pending),
            status.clone(),
        );

        // 1. Write wake ALWAYS runs barrier (never skips on seq/data_version change).
        seq_state.store(1, Ordering::SeqCst);
        driver.on_event(true);
        assert_eq!(barrier_calls.load(Ordering::SeqCst), 1);
        assert!(!pending.load(Ordering::SeqCst));
        assert_eq!(status.label(), "running");

        // 2. Non-write wake (`IN_CLOSE_WRITE`) when healthy skips barrier.
        driver.on_event(false);
        assert_eq!(barrier_calls.load(Ordering::SeqCst), 1);

        // 3. Barrier timeout with unchanged `seq` sets `barrier_pending` + degraded status.
        fail_barrier.store(true, Ordering::SeqCst);
        driver.on_event(true);
        assert_eq!(barrier_calls.load(Ordering::SeqCst), 2);
        assert!(pending.load(Ordering::SeqCst));
        assert!(status.label().starts_with("degraded: barrier timeout:"));
        assert!(!status.is_running());

        // 4. Zenoh retry (`on_retry`) re-runs barrier and clears pending + degraded on Ok.
        fail_barrier.store(false, Ordering::SeqCst);
        driver.on_retry();
        assert_eq!(barrier_calls.load(Ordering::SeqCst), 3);
        assert!(!pending.load(Ordering::SeqCst));
        assert_eq!(status.label(), "running");

        // 5. `on_retry` is a no-op when not pending.
        driver.on_retry();
        assert_eq!(barrier_calls.load(Ordering::SeqCst), 3);

        // 6. Timeout again, then `IN_CLOSE_WRITE` (`on_event(false)`) retries while pending.
        fail_barrier.store(true, Ordering::SeqCst);
        driver.on_event(true);
        assert!(pending.load(Ordering::SeqCst));
        fail_barrier.store(false, Ordering::SeqCst);
        driver.on_event(false);
        assert_eq!(barrier_calls.load(Ordering::SeqCst), 5);
        assert!(!pending.load(Ordering::SeqCst));
        assert_eq!(status.label(), "running");

        // 7. Timeout where `seq` actually advanced during the barrier wait does not stay degraded.
        fail_barrier.store(true, Ordering::SeqCst);
        bump_during_fail.store(true, Ordering::SeqCst);
        driver.on_event(true);
        assert_eq!(barrier_calls.load(Ordering::SeqCst), 6);
        assert!(!pending.load(Ordering::SeqCst));
        assert_eq!(status.label(), "running");
    }

    #[test]
    fn watcher_with_concurrent_read_then_write_transactions_never_causes_sqlite_busy() {
        let bus = crate::require_bus!(super::super::testenv::TestBus::start_as("local"));
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("rmuxai.db");
        let store = Store::open(&db_path).unwrap();

        let seq_reader = Arc::new(StoreSeqReader::open(&db_path).unwrap());
        let (backstop, wake) =
            agent_bus::StoreBackstop::new(Arc::new(move || read_bus_snapshot(&seq_reader)));
        let watcher = StoreFileWatcher::start(&db_path, wake).unwrap();
        let backstop = backstop.with_retry_barrier(watcher.retry_barrier_handle());

        let host_ver = Arc::new(agent_bus::HostVersionState::new());
        let funnel = agent_bus::HostVersionFunnel::start_with_backstop(
            &bus.conn,
            "local",
            Arc::clone(&host_ver),
            None,
            Some(backstop),
        )
        .unwrap();

        // Run concurrent `Store::add_finding` (SELECT-then-INSERT inside `Store::in_tx`,
        // now `BEGIN IMMEDIATE`), `Store::update_friction` (`BEGIN IMMEDIATE`),
        // `Store::log_command`, and `Store::add_friction` across two threads
        // while the live OS watcher + conditional barrier are active.
        let db_t1 = db_path.clone();
        let t1 = std::thread::spawn(move || {
            let s = Store::open(&db_t1).unwrap();
            for i in 0..25 {
                let (id, created) = s
                    .add_finding(&agent_store::Finding {
                        uid: format!("conc-f-{i}"),
                        host: "local".into(),
                        filed_by: "worker".into(),
                        project: "proj".into(),
                        kind: "bug".into(),
                        summary: format!("concurrent finding {i}"),
                        ..Default::default()
                    })
                    .unwrap_or_else(|e| panic!("add_finding {i} failed under watcher: {e:#}"));
                assert!(id > 0 && created);
            }
        });

        let db_t2 = db_path.clone();
        let t2 = std::thread::spawn(move || {
            let s = Store::open(&db_t2).unwrap();
            for i in 0..25 {
                let row = s
                    .create_task_item(
                        "local",
                        &NewTaskItem {
                            kind: "report".into(),
                            title: format!("conc report {i}"),
                            created_by: "worker".into(),
                            origin_host: "local".into(),
                            ..Default::default()
                        },
                    )
                    .unwrap_or_else(|e| panic!("create_task_item {i} failed under watcher: {e:#}"));
                s.record_report_vote(&OutboxVoteInput {
                    target_id: row.id.clone(),
                    voter: "worker@local".into(),
                    note: String::new(),
                    error_signature: String::new(),
                    expected_version: None,
                    idem_key: None,
                    created_at: Some(Time::now()),
                })
                .unwrap_or_else(|e| panic!("record_report_vote {i} failed under watcher: {e:#}"));
                let mut rec = CommandRecord {
                    started_at: Time::now(),
                    duration_ms: 1,
                    host: "local".into(),
                    cwd: "/tmp".into(),
                    args: vec!["list".into()],
                    ..Default::default()
                };
                s.log_command(&mut rec).unwrap();
            }
        });

        t1.join().unwrap();
        t2.join().unwrap();

        // Also confirm a raw external `BEGIN DEFERRED` read-then-write commits
        // cleanly and is observed by the backstop.
        let before_ver = host_ver.host_ver();
        let deferred = rusqlite::Connection::open(&db_path).unwrap();
        deferred.busy_timeout(Duration::from_secs(5)).unwrap();
        deferred.execute_batch("BEGIN DEFERRED;").unwrap();
        let count: i64 = deferred
            .query_row("SELECT COUNT(*) FROM findings", [], |r| r.get(0))
            .unwrap();
        assert_eq!(count, 25);
        deferred
            .execute(
                "INSERT INTO host_state (key, value, updated_at) VALUES ('deferred-ok', '1', '2026-01-01T00:00:00Z')",
                [],
            )
            .unwrap();
        deferred.execute_batch("COMMIT;").unwrap();
        assert!(
            host_ver.wait_ver(before_ver + 1, WAIT) > before_ver,
            "backstop must observe deferred-upgrade commit"
        );
        assert_eq!(
            store
                .list_findings(&agent_store::FindingFilter::default())
                .unwrap()
                .len(),
            25
        );
        assert_eq!(watcher.status_handle().label(), "running");

        watcher.stop();
        funnel.stop();
    }

    #[test]
    fn watcher_barrier_timeout_sets_degraded_pending_and_recovers_on_next_event() {
        let bus = crate::require_bus!(super::super::testenv::TestBus::start_as("local"));
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("rmuxai.db");
        let _store = Store::open(&db_path).unwrap();

        let seq_reader = Arc::new(StoreSeqReader::open(&db_path).unwrap());
        let (backstop, wake) =
            agent_bus::StoreBackstop::new(Arc::new(move || read_bus_snapshot(&seq_reader)));

        // Instrumented barrier: fails whenever `fail_next` is true (simulating
        // a 200 ms SQLITE_BUSY timeout), and otherwise delegates to the real
        // `StoreWriteBarrier`.
        let real_barrier = Arc::new(StoreWriteBarrier::open(&db_path).unwrap());
        let fail_next = Arc::new(AtomicBool::new(true));
        let fail_cb = Arc::clone(&fail_next);
        let (failed_tx, failed_rx) = mpsc::channel::<()>();
        let (recovered_tx, recovered_rx) = mpsc::channel::<()>();
        let failed_tx = Mutex::new(failed_tx);
        let recovered_tx = Mutex::new(recovered_tx);

        let watcher = StoreFileWatcher::start_with_barrier(
            &db_path,
            wake,
            Some(Arc::new(move || {
                if fail_cb.swap(false, Ordering::SeqCst) {
                    let _ = failed_tx.lock().unwrap().send(());
                    anyhow::bail!("database is locked (simulated timeout)");
                }
                let res = real_barrier.wait();
                let _ = recovered_tx.lock().unwrap().send(());
                res
            })),
        )
        .unwrap();

        let status = watcher.status_handle();
        let backstop = backstop.with_retry_barrier(watcher.retry_barrier_handle());
        let host_ver = Arc::new(agent_bus::HostVersionState::new());
        let funnel = agent_bus::HostVersionFunnel::start_with_backstop(
            &bus.conn,
            "local",
            Arc::clone(&host_ver),
            None,
            Some(backstop),
        )
        .unwrap();

        let (ev_tx, ev_rx) = mpsc::channel();
        let _guard = funnel.fanout().register(Arc::new(move |ev| {
            let _ = ev_tx.send(ev.clone());
        }));

        // 1. Spill uncommitted WAL frames on an untracked table (`command_log`)
        //    via `PRAGMA cache_size = 1` inside `BEGIN IMMEDIATE`. This fires a
        //    REAL OS write event while both `store_meta.seq` and `data_version`
        //    are unchanged, triggering the conditional barrier — which fails!
        let spill = rusqlite::Connection::open(&db_path).unwrap();
        spill.execute_batch("PRAGMA cache_size = 1;").unwrap();
        spill.execute_batch("BEGIN IMMEDIATE;").unwrap();
        let big = "x".repeat(4096);
        for i in 0..10 {
            spill
                .execute(
                    "INSERT INTO command_log (started_at, duration_ms, host, agent, parent, cwd, args, exit_code, error, build) \
                     VALUES (?1, 1, 'local', '', '', '/tmp', ?2, 0, '', '')",
                    rusqlite::params![format!("2026-01-01T00:00:{i:02}Z"), big],
                )
                .unwrap();
        }

        failed_rx
            .recv_timeout(WAIT)
            .expect("uncommitted WAL spill must invoke conditional barrier");
        wait_status(
            &status,
            |l| l.starts_with("degraded: barrier timeout:"),
            "timed-out barrier must record degraded status",
        );
        assert!(watcher.is_barrier_pending());
        assert!(!status.is_running());

        // Roll back the uncommitted untracked spill (so `seq` stays unchanged)
        // and publish a Zenoh `CHANGED_RESTART` event: the funnel's
        // `retry_barrier` hook MUST wake the watcher (zero timer!), re-run the
        // barrier, clear `barrier_pending`, and restore status to `"running"`.
        spill.execute_batch("ROLLBACK;").unwrap();
        agent_bus::publish_changed(
            &bus.conn,
            &agent_bus::ChangedEvent {
                host: "local".into(),
                what: agent_bus::CHANGED_RESTART.into(),
                id: "alpha:done".into(),
                at: agent_bus::time_now(),
            },
        )
        .unwrap();
        bus.conn.flush().unwrap();

        recovered_rx
            .recv_timeout(WAIT)
            .expect("Zenoh event must trigger event-driven barrier retry while degraded");
        assert_eq!(host_ver.wait_ver(2, WAIT), 2);
        let e1 = ev_rx.recv_timeout(WAIT).unwrap();
        assert!(matches!(
            e1.event,
            agent_wire::KindedEvent::Changed(ref c) if c.what == agent_bus::CHANGED_RESTART
        ));
        wait_status(
            &status,
            |l| l == "running",
            "successful retry must restore status to running",
        );
        assert!(!watcher.is_barrier_pending());
        assert!(status.is_running());

        // 2. Now simulate a timed-out barrier during a TRACKED `task_items` write,
        //    then COMMIT the report write: the commit's OS event observes the
        //    new seq, clears `barrier_pending` + degraded status, and emits
        //    exact `Changed("tasks")`!
        fail_next.store(true, Ordering::SeqCst);
        spill.execute_batch("BEGIN IMMEDIATE;").unwrap();
        for i in 0..10 {
            spill
                .execute(
                    "INSERT INTO task_items (id, title, body, state, kind, created_by, created_at, updated_at, version) \
                     VALUES (?1, 'spilled', ?2, 'open', 'report', 'w', '2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z', 1)",
                    rusqlite::params![format!("local-t{}", 100 + i), big],
                )
                .unwrap();
        }
        failed_rx
            .recv_timeout(WAIT)
            .expect("tracked WAL spill must invoke barrier and hit timeout #2");
        wait_status(
            &status,
            |l| l.starts_with("degraded: barrier timeout:"),
            "tracked WAL spill timeout must record degraded status",
        );
        assert!(watcher.is_barrier_pending());

        spill.execute_batch("COMMIT;").unwrap();
        assert_eq!(host_ver.wait_ver(3, WAIT), 3);
        let e2 = ev_rx.recv_timeout(WAIT).unwrap();
        assert!(matches!(
            e2.event,
            agent_wire::KindedEvent::Changed(ref c) if c.what == agent_bus::CHANGED_TASKS
        ));
        wait_status(
            &status,
            |l| l == "running",
            "commit after tracked timeout must restore status to running",
        );
        assert!(!watcher.is_barrier_pending());

        watcher.stop();
        funnel.stop();
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn watcher_rearms_and_wakes_on_in_q_overflow() {
        use std::os::fd::AsRawFd;

        let bus = crate::require_bus!(super::super::testenv::TestBus::start_as("local"));
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("rmuxai.db");
        let store = Store::open(&db_path).unwrap();

        let seq_reader = Arc::new(StoreSeqReader::open(&db_path).unwrap());
        let (backstop, wake) =
            agent_bus::StoreBackstop::new(Arc::new(move || read_bus_snapshot(&seq_reader)));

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
        let (ctrl_rd, ctrl_wr) = super::super::watch::nonblocking_pipe().unwrap();
        let stop_flag = Arc::new(AtomicBool::new(false));
        let retry_flag = Arc::new(AtomicBool::new(false));
        let barrier_pending = Arc::new(AtomicBool::new(false));
        let status = StoreBackstopStatus::new_running();
        let state = super::platform::WatchState {
            dir: dir.path().to_path_buf(),
            db_name: b"rmuxai.db".to_vec(),
            wal_name: b"rmuxai.db-wal".to_vec(),
            inotify_fd: fake_rd,
        };
        let stop_bg = Arc::clone(&stop_flag);
        let retry_bg = Arc::clone(&retry_flag);
        let driver = super::WatcherDriver::new(wake, None, None, barrier_pending, status.clone());
        let handle = std::thread::spawn(move || {
            super::platform::run_loop(state, ctrl_rd, stop_bg, retry_bg, driver);
        });

        // Commit a row while the fake pipe (not watching the dir) is active, then
        // inject `IN_Q_OVERFLOW`. The loop MUST re-arm a real inotify watch on
        // `dir` and wake the funnel to catch the commit!
        add_report(&store, "during-overflow");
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
        add_report(&store, "after-overflow-rearm");
        assert_eq!(
            host_ver.wait_ver(3, WAIT),
            3,
            "re-armed real inotify watch after IN_Q_OVERFLOW must catch subsequent commits"
        );
        assert_eq!(status.label(), "running");

        stop_flag.store(true, Ordering::Release);
        super::write_stop_byte(ctrl_wr.as_raw_fd());
        handle.join().unwrap();
        funnel.stop();
    }

    #[test]
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    fn practice_ref_watcher_fires_on_direct_commit_and_pack_refs() {
        let dir = tempfile::tempdir().unwrap();
        let repo = dir.path().join("practice-store");
        std::fs::create_dir_all(&repo).unwrap();
        let git = |args: &[&str]| -> String {
            let out = std::process::Command::new("git")
                .arg("-C")
                .arg(&repo)
                .env("GIT_CONFIG_NOSYSTEM", "1")
                .env("GIT_CONFIG_GLOBAL", "/dev/null")
                .env("GIT_AUTHOR_NAME", "Test")
                .env("GIT_AUTHOR_EMAIL", "test")
                .env("GIT_COMMITTER_NAME", "Test")
                .env("GIT_COMMITTER_EMAIL", "test")
                .args(args)
                .output()
                .unwrap();
            assert!(
                out.status.success(),
                "git {args:?} failed: {}",
                String::from_utf8_lossy(&out.stderr)
            );
            String::from_utf8_lossy(&out.stdout).trim().to_string()
        };

        std::fs::write(repo.join("README.md"), "v1\n").unwrap();
        git(&["init", "-b", "main"]);
        git(&["add", "-A"]);
        git(&["commit", "-m", "init"]);

        let (tx, rx) = mpsc::channel::<String>();
        let watcher = super::PracticeRefWatcher::start(
            &repo,
            Arc::new(move |sha| {
                let _ = tx.send(sha.to_string());
            }),
        )
        .unwrap();

        // Direct commit in the live checkout updates refs/heads/main -> watcher fires.
        std::fs::write(repo.join("README.md"), "v2\n").unwrap();
        git(&["add", "README.md"]);
        git(&["commit", "-m", "direct commit 2"]);
        let sha2 = git(&["rev-parse", "HEAD"]);
        let got2 = rx
            .recv_timeout(WAIT)
            .expect("PracticeRefWatcher must fire on direct commit to main");
        assert_eq!(got2, sha2);

        // Pack refs so `main` moves into `packed-refs`, then commit again -> watcher fires.
        git(&["pack-refs", "--all"]);
        std::fs::write(repo.join("README.md"), "v3\n").unwrap();
        git(&["add", "README.md"]);
        git(&["commit", "-m", "direct commit 3"]);
        let sha3 = git(&["rev-parse", "HEAD"]);
        let got3 = rx
            .recv_timeout(WAIT)
            .expect("PracticeRefWatcher must fire after pack-refs + new commit");
        assert_eq!(got3, sha3);

        watcher.stop();
    }

    #[cfg(any(target_os = "linux", target_os = "macos"))]
    #[test]
    fn config_file_watcher_live_reloads_and_preserves_valid_config_on_error() {
        let _ = crate::cli::testenv::isolate();
        let dir = tempfile::tempdir().unwrap();
        let data_dir = dir.path().to_string_lossy().into_owned();
        let db_path = dir.path().join("rmuxai.db");
        let cfg_path = dir.path().join(agent_base::config::CONFIG_FILE);

        let atomic_write = |body: &str| {
            let tmp = dir
                .path()
                .join(format!(".config-{}.tmp", uuid::Uuid::new_v4()));
            std::fs::write(&tmp, body).unwrap();
            std::fs::rename(&tmp, &cfg_path).unwrap();
        };

        let mut startup = agent_base::config::static_default_config();
        startup.database_path = db_path.to_string_lossy().into_owned();
        startup.log_dir = dir.path().join("logs").to_string_lossy().into_owned();
        startup.state_dir = dir.path().join("state").to_string_lossy().into_owned();
        startup.host = "hub-start".into();
        startup.quiet = true; // simulate `-q` passed at bus startup

        let store = Arc::new(Store::open(&startup.database_path).unwrap());
        let termd: Arc<dyn agent_termd::Ops> = Arc::new(crate::cli::testenv::NoTerm);
        let svc = Arc::new(agent_service::AgentService::new(
            startup,
            store,
            termd,
            Arc::new(agent_backend::Registry::new()),
            "test-build",
        ));

        // Disabled status helper for `--backend-config`.
        assert_eq!(
            super::ConfigWatcherStatus::disabled("--backend-config").label(),
            "disabled (--backend-config)"
        );

        let initial_file = agent_base::config::load_from_data_dir_with_meta(&data_dir)
            .unwrap()
            .config;
        let reload_state = Arc::new(Mutex::new(super::BusConfigReloadState::new(
            initial_file,
            Some(true), // startup `-q` flag override must survive reloads
        )));

        let status = super::ConfigWatcherStatus::new_running();
        let invalidations = Arc::new(AtomicUsize::new(0));
        let spawn_changes = Arc::new(AtomicUsize::new(0));
        let logs: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
        let (tx, rx) = mpsc::channel::<()>();

        let watcher = {
            let data_dir_cb = data_dir.clone();
            let svc_cb = Arc::clone(&svc);
            let state_cb = Arc::clone(&reload_state);
            let inv_cb = Arc::clone(&invalidations);
            let spawn_cb = Arc::clone(&spawn_changes);
            let logs_cb = Arc::clone(&logs);
            let status_cb = status.clone();
            super::ConfigFileWatcher::start(
                dir.path(),
                status.clone(),
                Arc::new(move || {
                    super::reload_bus_config(
                        &data_dir_cb,
                        &svc_cb,
                        &state_cb,
                        &|| {
                            inv_cb.fetch_add(1, Ordering::AcqRel);
                        },
                        Some(&|| {
                            spawn_cb.fetch_add(1, Ordering::AcqRel);
                        }),
                        &status_cb,
                        &|msg| {
                            logs_cb.lock().unwrap().push(msg.to_string());
                        },
                    );
                    let _ = tx.send(());
                }),
            )
            .unwrap()
        };
        assert_eq!(status.label(), "running");

        // 1. Create config.json via atomic rename -> live reloads, preserves startup
        //    `-q` override even though file sets quiet:false, invalidates manage cache.
        atomic_write(r#"{"quiet":false,"spawn":{"effort":"high"},"manage":{"stale_days":7}}"#);
        rx.recv_timeout(WAIT)
            .expect("watcher must fire on config.json create");
        assert_eq!(svc.live_config().spawn.effort, "high");
        assert_eq!(svc.live_config().manage.stale_days, 7);
        assert!(
            svc.live_config().quiet,
            "startup -q flag override must survive live reload"
        );
        assert_eq!(invalidations.load(Ordering::Acquire), 1);
        assert_eq!(status.label(), "running");

        // 2. Atomic rename replacement with unknown key -> updates live config & logs warning.
        atomic_write(r#"{"spawn":{"effort":"xhigh"},"manage":{"stale_days":7},"bogus_key":1}"#);
        rx.recv_timeout(WAIT)
            .expect("watcher must fire on atomic rename");
        assert_eq!(svc.live_config().spawn.effort, "xhigh");
        assert_eq!(
            invalidations.load(Ordering::Acquire),
            2,
            "spawn.* edit invalidates manage cache (Slice::Roster)"
        );
        assert_eq!(
            spawn_changes.load(Ordering::Acquire),
            2,
            "spawn.* edit fires on_spawn_changed"
        );
        assert!(
            logs.lock().unwrap().iter().any(|l| l.contains("bogus_key")),
            "expected unknown-key log"
        );

        // 2b. Non-manage/non-spawn edit (default_scrollback) must not invalidate manage cache or fire on_spawn_changed.
        atomic_write(
            r#"{"spawn":{"effort":"xhigh"},"manage":{"stale_days":7},"default_scrollback":500}"#,
        );
        rx.recv_timeout(WAIT)
            .expect("watcher must fire on default_scrollback edit");
        assert_eq!(
            invalidations.load(Ordering::Acquire),
            2,
            "non-manage edit must not invalidate manage cache"
        );
        assert_eq!(
            spawn_changes.load(Ordering::Acquire),
            2,
            "non-spawn edit must not fire on_spawn_changed"
        );

        // 3. Invalid JSON -> keeps previous valid config, status shows error.
        atomic_write("{not valid json");
        rx.recv_timeout(WAIT)
            .expect("watcher must fire on invalid edit");
        assert_eq!(
            svc.live_config().spawn.effort,
            "xhigh",
            "invalid edit must keep previous valid config"
        );
        assert!(
            status
                .wait_label(|l| l.starts_with("error:"), WAIT)
                .starts_with("error:"),
            "status must report reload error"
        );

        // 4. Invalid `display_namespace` -> rejected by validate_termd(), keeps prior valid config.
        atomic_write(r#"{"display_namespace":"bad/ns","spawn":{"effort":"low"}}"#);
        rx.recv_timeout(WAIT)
            .expect("watcher must fire on invalid display_namespace");
        assert_eq!(
            svc.live_config().spawn.effort,
            "xhigh",
            "invalid display_namespace must keep previous valid config"
        );
        assert!(
            status
                .wait_label(|l| l.starts_with("error:"), WAIT)
                .starts_with("error:"),
            "status must report validate_termd error"
        );

        // 5. Valid JSON editing restart-required `host` & `tasks.floors` + live `spawn.effort` ->
        //    preserves startup host and tasks, applies live field, logs restart notice once, clears error.
        logs.lock().unwrap().clear();
        atomic_write(
            r#"{"host":"renamed-host","tasks":{"floors":{"design":"person"}},"spawn":{"effort":"medium"}}"#,
        );
        rx.recv_timeout(WAIT)
            .expect("watcher must fire on recovery edit");
        assert_eq!(svc.live_config().host, "hub-start");
        assert_eq!(svc.live_config().tasks.floors.design, "relay");
        assert_eq!(svc.live_config().spawn.effort, "medium");
        assert_eq!(status.wait_label(|l| l == "running", WAIT), "running");
        assert!(
            logs.lock().unwrap().iter().any(|l| {
                l.contains("restart bus to apply:") && l.contains("host") && l.contains("tasks")
            }),
            "expected restart-required notice for host and tasks, got: {:?}",
            logs.lock().unwrap()
        );

        // 6. Another live-only edit keeping the same `host`/`tasks` must NOT re-log restart notice.
        logs.lock().unwrap().clear();
        atomic_write(
            r#"{"host":"renamed-host","tasks":{"floors":{"design":"person"}},"spawn":{"effort":"low"}}"#,
        );
        rx.recv_timeout(WAIT)
            .expect("watcher must fire on second live edit");
        assert_eq!(svc.live_config().spawn.effort, "low");
        assert!(
            !logs
                .lock()
                .unwrap()
                .iter()
                .any(|l| l.contains("restart bus to apply:")),
            "unchanged restart-required keys must not spam restart notices: {:?}",
            logs.lock().unwrap()
        );

        // 7. Delete config.json -> reverts live-reloadable settings to defaults.
        std::fs::remove_file(&cfg_path).unwrap();
        rx.recv_timeout(WAIT).expect("watcher must fire on delete");
        assert_eq!(svc.live_config().spawn.effort, "");
        assert_eq!(svc.live_config().manage.stale_days, 14);
        assert_eq!(status.label(), "running");

        watcher.stop();
    }
}
