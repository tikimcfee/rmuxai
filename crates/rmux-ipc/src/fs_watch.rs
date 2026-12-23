//! Event-driven filesystem watchers (`inotify` on Linux, `kqueue` on macOS/BSD)
//! with self-pipe wake/stop triggers and zero polling timers.
//!
//! Three flavors share the same OS watch primitives:
//! - [`BusDirWatcher`]: persistent directory watcher over a bus/termd directory
//!   (or its deepest existing ancestor) with optional entry-name filter, used by
//!   `rmuxai` `bus_stream`, `attach_stream`, and `bus_termd_ns`.
//! - [`SocketWatcher`]: blocking wait over a socket path's directory (and
//!   optional extra log file) with an explicit [`WatchWake`] trigger.
//! - [`PathWatcher`]: background-thread watcher over one or more file paths
//!   (config/shader/plugin hot-reload), comparing small files (`<= 1 MiB`) by
//!   content and larger files by `(dev, ino, len, mtime)`.

use std::path::PathBuf;
use std::sync::Arc;

#[cfg(unix)]
use std::ffi::CString;
#[cfg(unix)]
use std::io;
#[cfg(unix)]
use std::os::fd::{AsRawFd, FromRawFd as _, OwnedFd, RawFd};
#[cfg(unix)]
use std::os::unix::ffi::OsStrExt as _;
#[cfg(unix)]
use std::os::unix::fs::MetadataExt as _;
#[cfg(unix)]
use std::path::Path;
#[cfg(unix)]
use std::sync::atomic::{AtomicBool, Ordering};

#[cfg(unix)]
use crate::pipe::{SelfPipe, drain_fd, drain_fd_eof, signal_fd};

/// Why [`SocketWatcher::wait`] returned.
#[cfg(unix)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WatchEvent {
    /// A watched directory or file changed on disk.
    Changed,
    /// [`WatchWake::trigger`] woke the watcher explicitly.
    Woken,
    /// All [`WatchWake`] handles were dropped (watcher should exit).
    Closed,
}

/// Thread-safe handle that wakes a blocked [`SocketWatcher::wait`] immediately.
#[cfg(unix)]
#[derive(Clone)]
pub struct WatchWake {
    write_fd: Arc<OwnedFd>,
}

#[cfg(unix)]
impl WatchWake {
    /// Wakes the paired [`SocketWatcher`] without blocking.
    pub fn trigger(&self) {
        signal_fd(self.write_fd.as_raw_fd());
    }
}

/// Background event-driven watcher over one or more file paths.
///
/// Dropping this handle closes its self-pipe to wake the kernel wait immediately
/// and joins the background thread cleanly.
pub struct PathWatcher {
    #[cfg(unix)]
    _inner: path_watch::UnixPathWatcher,
    #[cfg(not(unix))]
    _inner: (),
}

impl PathWatcher {
    /// Start watching `paths` on a background thread named `thread_name`, invoking
    /// `on_change` whenever any watched file's content changes.
    pub fn start(
        thread_name: &str,
        paths: Vec<PathBuf>,
        on_change: Arc<dyn Fn() + Send + Sync>,
    ) -> Option<Self> {
        Self::start_with_snapshot(thread_name, paths, on_change).map(|(watcher, _)| watcher)
    }

    /// Like [`Self::start`], also returning the baseline file-content snapshot
    /// captured immediately after arming the kernel watches.
    pub fn start_with_snapshot(
        thread_name: &str,
        paths: Vec<PathBuf>,
        on_change: Arc<dyn Fn() + Send + Sync>,
    ) -> Option<(Self, Vec<Option<Vec<u8>>>)> {
        Self::try_start_with_snapshot(thread_name, paths, on_change).ok()
    }

    /// Fallible variant of [`Self::start_with_snapshot`].
    pub fn try_start_with_snapshot(
        thread_name: &str,
        paths: Vec<PathBuf>,
        on_change: Arc<dyn Fn() + Send + Sync>,
    ) -> std::io::Result<(Self, Vec<Option<Vec<u8>>>)> {
        let mut deduped = Vec::new();
        for p in paths {
            if !p.as_os_str().is_empty() && !deduped.contains(&p) {
                deduped.push(p);
            }
        }
        if deduped.is_empty() {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "PathWatcher requires at least one non-empty path",
            ));
        }
        #[cfg(unix)]
        {
            path_watch::UnixPathWatcher::try_start(thread_name, deduped, on_change)
                .map(|(inner, snap)| (Self { _inner: inner }, snap))
        }
        #[cfg(not(unix))]
        {
            let _ = (thread_name, deduped, on_change);
            Err(std::io::Error::new(
                std::io::ErrorKind::Unsupported,
                "PathWatcher is only supported on Unix platforms",
            ))
        }
    }
}

// ── Shared Unix path, wake, inotify, and kqueue primitives ───────────────────

#[cfg(unix)]
fn make_wake_pipe() -> io::Result<(OwnedFd, WatchWake)> {
    let (rd, wr) = SelfPipe::new()?.into_parts();
    Ok((
        rd,
        WatchWake {
            write_fd: Arc::new(wr),
        },
    ))
}

#[cfg(unix)]
fn poll_single_wake(wake_fd: RawFd, drain_wake: bool) {
    let mut pfd = libc::pollfd {
        fd: wake_fd,
        events: libc::POLLIN,
        revents: 0,
    };
    // SAFETY: valid 1-element pollfd for owned wake pipe.
    let _ = unsafe { libc::poll(&raw mut pfd, 1, -1) };
    if drain_wake && pfd.revents != 0 {
        drain_fd(wake_fd);
    }
}

/// Walks up from `target_dir` until an existing directory is found (falling back
/// to `.` for relative paths and `/` for absolute paths).
#[cfg(unix)]
fn nearest_existing_dir(target_dir: &Path) -> PathBuf {
    let mut cur = target_dir;
    loop {
        if cur.is_dir() {
            return cur.to_path_buf();
        }
        match cur.parent() {
            Some(parent) if !parent.as_os_str().is_empty() && parent != cur => cur = parent,
            _ => {
                return if target_dir.is_relative() {
                    PathBuf::from(".")
                } else {
                    PathBuf::from("/")
                };
            }
        }
    }
}

#[cfg(unix)]
fn target_dir_of(path: &Path) -> PathBuf {
    path.parent()
        .filter(|p| !p.as_os_str().is_empty())
        .map(Path::to_path_buf)
        .unwrap_or_else(|| PathBuf::from("."))
}

#[cfg(unix)]
fn path_to_cstring(path: &Path) -> Option<CString> {
    CString::new(path.as_os_str().as_bytes()).ok()
}

#[cfg(unix)]
fn file_dev_ino(path: &Path) -> Option<(u64, u64)> {
    std::fs::metadata(path)
        .ok()
        .filter(|m| m.is_file())
        .map(|m| (m.dev(), m.ino()))
}

#[cfg(unix)]
fn dir_dev_ino(path: &Path) -> Option<(u64, u64)> {
    std::fs::metadata(path)
        .ok()
        .filter(|m| m.is_dir())
        .map(|m| (m.dev(), m.ino()))
}

#[cfg(any(
    target_os = "macos",
    target_os = "ios",
    target_os = "freebsd",
    target_os = "openbsd",
    target_os = "netbsd",
    target_os = "dragonfly",
))]
fn fd_dev_ino(fd: RawFd) -> Option<(u64, u64)> {
    // SAFETY: `libc::stat` is a plain C struct; zero-initialization and `fstat` on a valid fd are safe.
    unsafe {
        let mut st: libc::stat = std::mem::zeroed();
        if libc::fstat(fd, &raw mut st) == 0 {
            Some((st.st_dev as u64, st.st_ino as u64))
        } else {
            None
        }
    }
}

#[cfg(target_os = "linux")]
fn create_inotify() -> io::Result<OwnedFd> {
    // SAFETY: `inotify_init1` accepts only flag bits.
    let raw = unsafe { libc::inotify_init1(libc::IN_NONBLOCK | libc::IN_CLOEXEC) };
    if raw < 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: `raw` is a newly created owned inotify descriptor.
    Ok(unsafe { OwnedFd::from_raw_fd(raw) })
}

#[cfg(target_os = "linux")]
fn inotify_add_watch(inotify_fd: RawFd, path: &Path, mask: u32) -> Option<libc::c_int> {
    let cpath = path_to_cstring(path)?;
    // SAFETY: `inotify_fd` is valid and `cpath` is NUL-terminated.
    let wd = unsafe { libc::inotify_add_watch(inotify_fd, cpath.as_ptr(), mask) };
    (wd >= 0).then_some(wd)
}

#[cfg(target_os = "linux")]
fn inotify_rm_watch(inotify_fd: RawFd, wd: libc::c_int) {
    // SAFETY: `inotify_fd` is valid and `wd` came from `inotify_add_watch`.
    unsafe {
        let _ = libc::inotify_rm_watch(inotify_fd, wd);
    }
}

#[cfg(any(
    target_os = "macos",
    target_os = "ios",
    target_os = "freebsd",
    target_os = "openbsd",
    target_os = "netbsd",
    target_os = "dragonfly",
))]
fn create_kqueue() -> io::Result<OwnedFd> {
    // SAFETY: `kqueue` takes no arguments.
    let raw = unsafe { libc::kqueue() };
    if raw < 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: `raw` is a newly created kqueue descriptor.
    unsafe {
        let fd_flags = libc::fcntl(raw, libc::F_GETFD);
        if fd_flags >= 0 {
            let _ = libc::fcntl(raw, libc::F_SETFD, fd_flags | libc::FD_CLOEXEC);
        }
    }
    // SAFETY: `raw` is uniquely owned.
    Ok(unsafe { OwnedFd::from_raw_fd(raw) })
}

#[cfg(any(
    target_os = "macos",
    target_os = "ios",
    target_os = "freebsd",
    target_os = "openbsd",
    target_os = "netbsd",
    target_os = "dragonfly",
))]
fn kqueue_register_read(kq_fd: RawFd, fd: RawFd) -> io::Result<()> {
    let change = libc::kevent {
        ident: fd as usize,
        filter: libc::EVFILT_READ,
        flags: libc::EV_ADD | libc::EV_CLEAR,
        fflags: 0,
        data: 0,
        udata: std::ptr::null_mut(),
    };
    // SAFETY: `kq_fd` is valid and `change` points to 1 initialized `kevent`.
    if unsafe {
        libc::kevent(
            kq_fd,
            &raw const change,
            1,
            std::ptr::null_mut(),
            0,
            std::ptr::null(),
        )
    } < 0
    {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

#[cfg(any(
    target_os = "macos",
    target_os = "ios",
    target_os = "freebsd",
    target_os = "openbsd",
    target_os = "netbsd",
    target_os = "dragonfly",
))]
fn open_vnode(path: &Path) -> Option<OwnedFd> {
    let cpath = path_to_cstring(path)?;
    #[cfg(target_os = "macos")]
    let flags = libc::O_EVTONLY | libc::O_CLOEXEC;
    #[cfg(not(target_os = "macos"))]
    let flags = libc::O_RDONLY | libc::O_CLOEXEC;
    // SAFETY: `cpath` is NUL-terminated.
    let fd = unsafe { libc::open(cpath.as_ptr(), flags) };
    // SAFETY: `fd >= 0` is a freshly opened owned descriptor.
    (fd >= 0).then(|| unsafe { OwnedFd::from_raw_fd(fd) })
}

#[cfg(any(
    target_os = "macos",
    target_os = "ios",
    target_os = "freebsd",
    target_os = "openbsd",
    target_os = "netbsd",
    target_os = "dragonfly",
))]
fn kqueue_register_vnode(kq_fd: RawFd, fd: RawFd) -> bool {
    let fflags = libc::NOTE_WRITE
        | libc::NOTE_EXTEND
        | libc::NOTE_ATTRIB
        | libc::NOTE_RENAME
        | libc::NOTE_LINK
        | libc::NOTE_DELETE
        | libc::NOTE_REVOKE;
    let change = libc::kevent {
        ident: fd as usize,
        filter: libc::EVFILT_VNODE,
        flags: libc::EV_ADD | libc::EV_CLEAR,
        fflags,
        data: 0,
        udata: std::ptr::null_mut(),
    };
    // SAFETY: `kq_fd` is valid and `change` points to 1 initialized `kevent`.
    unsafe {
        libc::kevent(
            kq_fd,
            &raw const change,
            1,
            std::ptr::null_mut(),
            0,
            std::ptr::null(),
        ) >= 0
    }
}

// ── BusDirWatcher: persistent directory watcher for bus/termd directories ────

/// Optional entry-name predicate for [`BusDirWatcher::open_entries`].
#[cfg(unix)]
pub type EntryFilter = Option<fn(&[u8]) -> bool>;

#[cfg(target_os = "linux")]
fn drain_bus_dir_inotify(fd: RawFd, keep: EntryFilter) -> (bool, bool) {
    const WATCH_DEAD_MASK: u32 =
        libc::IN_IGNORED | libc::IN_DELETE_SELF | libc::IN_MOVE_SELF | libc::IN_Q_OVERFLOW;
    let mut buf = [0u8; 4096];
    let hdr_size = std::mem::size_of::<libc::inotify_event>();
    let mut watch_dead = false;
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
                watch_dead = true;
            }
            break;
        }
        if n == 0 {
            break;
        }
        let n = n as usize;
        let mut off = 0usize;
        while off + hdr_size <= n {
            // SAFETY: `off + hdr_size <= n <= buf.len()`; `read_unaligned` avoids alignment issues.
            let ev = unsafe {
                std::ptr::read_unaligned(buf.as_ptr().add(off).cast::<libc::inotify_event>())
            };
            if (ev.mask & WATCH_DEAD_MASK) != 0 {
                watch_dead = true;
            }
            let Some(step) = hdr_size.checked_add(ev.len as usize) else {
                watch_dead = true;
                break;
            };
            if step == 0 || off + step > n {
                break;
            }
            let name = buf[off + hdr_size..off + step]
                .split(|&b| b == 0)
                .next()
                .unwrap_or(&[]);
            relevant |= keep.is_none_or(|f| f(name));
            off += step;
        }
    }
    (watch_dead, relevant || watch_dead)
}

/// Persistent filesystem watcher on `dir` (or its deepest existing ancestor
/// until `dir` exists), kept open across failed connect attempts so events
/// arriving mid-connect are already queued when `wait_or_wake` enters `poll(2)`.
#[cfg(target_os = "linux")]
pub struct BusDirWatcher {
    inotify_fd: Option<OwnedFd>,
    keep: EntryFilter,
    filtering: bool,
    pub watch_ino: Option<(u64, u64)>,
    pub watch_dead: bool,
}

#[cfg(target_os = "linux")]
impl BusDirWatcher {
    pub fn dir_ino(path: &Path) -> Option<(u64, u64)> {
        let md = std::fs::metadata(path).ok()?;
        Some((md.dev(), md.ino()))
    }

    pub fn open(bus_dir: &Path) -> Self {
        Self::open_with(bus_dir, None)
    }

    pub fn open_entries(dir: &Path, keep: fn(&[u8]) -> bool) -> Self {
        Self::open_with(dir, Some(keep))
    }

    fn open_with(bus_dir: &Path, keep: EntryFilter) -> Self {
        let watch_dir = nearest_existing_dir(bus_dir);
        let watch_ino = Self::dir_ino(&watch_dir);
        let dead = Self {
            inotify_fd: None,
            keep,
            filtering: false,
            watch_ino: None,
            watch_dead: true,
        };
        let Ok(inotify_fd) = create_inotify() else {
            return dead;
        };
        let changes = if keep.is_some() {
            libc::IN_DELETE | libc::IN_MOVED_FROM
        } else {
            libc::IN_MODIFY
        };
        let mask = libc::IN_CREATE
            | libc::IN_MOVED_TO
            | libc::IN_ATTRIB
            | changes
            | libc::IN_DELETE_SELF
            | libc::IN_MOVE_SELF;
        if inotify_add_watch(inotify_fd.as_raw_fd(), &watch_dir, mask).is_none() {
            return dead;
        }
        Self {
            inotify_fd: Some(inotify_fd),
            keep,
            filtering: keep.is_some() && watch_dir == bus_dir,
            watch_ino,
            watch_dead: false,
        }
    }

    pub fn refresh(&mut self, bus_dir: &Path) -> bool {
        let cur_ino = Self::dir_ino(&nearest_existing_dir(bus_dir));
        if self.inotify_fd.is_none() || self.watch_dead || self.watch_ino != cur_ino {
            let prev_ino = self.watch_ino;
            let was_armed = self.inotify_fd.is_some() && !self.watch_dead;
            *self = Self::open_with(bus_dir, self.keep);
            let now_armed = self.inotify_fd.is_some() && !self.watch_dead;
            return now_armed && (!was_armed || self.watch_ino != prev_ino);
        }
        false
    }

    #[must_use]
    pub fn raw_fd(&self) -> Option<RawFd> {
        self.inotify_fd.as_ref().map(AsRawFd::as_raw_fd)
    }

    pub fn drain_events(&mut self, revents: libc::c_short) {
        self.drain_relevant(revents);
    }

    pub fn drain_relevant(&mut self, revents: libc::c_short) -> bool {
        if revents == 0 {
            return false;
        }
        let Some(inotify_fd) = self.inotify_fd.as_ref() else {
            return true;
        };
        if (revents & (libc::POLLERR | libc::POLLHUP | libc::POLLNVAL)) != 0 {
            self.watch_dead = true;
            return true;
        }
        let keep = if self.filtering { self.keep } else { None };
        let (dead, relevant) = drain_bus_dir_inotify(inotify_fd.as_raw_fd(), keep);
        self.watch_dead |= dead;
        relevant
    }

    pub fn wait_or_wake(&mut self, wake_fd: RawFd, stop: &AtomicBool) {
        self.wait_or_wake_inner(wake_fd, stop, true);
    }

    pub fn wait_or_wake_nodrain(&mut self, wake_fd: RawFd, stop: &AtomicBool) {
        self.wait_or_wake_inner(wake_fd, stop, false);
    }

    fn wait_or_wake_inner(&mut self, wake_fd: RawFd, stop: &AtomicBool, drain_wake: bool) {
        if stop.load(Ordering::SeqCst) {
            return;
        }
        let Some(inotify_fd) = self.inotify_fd.as_ref().map(AsRawFd::as_raw_fd) else {
            poll_single_wake(wake_fd, drain_wake);
            return;
        };
        loop {
            let mut fds = [
                libc::pollfd {
                    fd: inotify_fd,
                    events: libc::POLLIN,
                    revents: 0,
                },
                libc::pollfd {
                    fd: wake_fd,
                    events: libc::POLLIN,
                    revents: 0,
                },
            ];
            // SAFETY: valid 2-element pollfd array.
            let rc = unsafe { libc::poll(fds.as_mut_ptr(), fds.len() as libc::nfds_t, -1) };
            let relevant = self.drain_relevant(fds[0].revents);
            if fds[1].revents != 0 {
                if drain_wake {
                    drain_fd(wake_fd);
                }
                return;
            }
            if rc < 0 || relevant || stop.load(Ordering::SeqCst) {
                return;
            }
        }
    }
}

#[cfg(any(
    target_os = "macos",
    target_os = "ios",
    target_os = "freebsd",
    target_os = "openbsd",
    target_os = "netbsd",
    target_os = "dragonfly",
))]
pub struct BusDirWatcher {
    _dir_fd: Option<OwnedFd>,
    kq_fd: Option<OwnedFd>,
    pub watch_ino: Option<(u64, u64)>,
    pub watch_dead: bool,
}

#[cfg(any(
    target_os = "macos",
    target_os = "ios",
    target_os = "freebsd",
    target_os = "openbsd",
    target_os = "netbsd",
    target_os = "dragonfly",
))]
impl BusDirWatcher {
    pub fn open_entries(dir: &Path, _keep: fn(&[u8]) -> bool) -> Self {
        Self::open(dir)
    }

    pub fn dir_ino(path: &Path) -> Option<(u64, u64)> {
        let md = std::fs::metadata(path).ok()?;
        Some((md.dev(), md.ino()))
    }

    pub fn open(bus_dir: &Path) -> Self {
        let dead = Self {
            _dir_fd: None,
            kq_fd: None,
            watch_ino: None,
            watch_dead: true,
        };
        let watch_dir = nearest_existing_dir(bus_dir);
        let watch_ino = Self::dir_ino(&watch_dir);
        let Some(dir_fd) = open_vnode(&watch_dir) else {
            return dead;
        };
        let Ok(kq_fd) = create_kqueue() else {
            return dead;
        };
        if !kqueue_register_vnode(kq_fd.as_raw_fd(), dir_fd.as_raw_fd()) {
            return dead;
        }
        Self {
            _dir_fd: Some(dir_fd),
            kq_fd: Some(kq_fd),
            watch_ino,
            watch_dead: false,
        }
    }

    pub fn refresh(&mut self, bus_dir: &Path) -> bool {
        let cur_ino = Self::dir_ino(&nearest_existing_dir(bus_dir));
        if self.kq_fd.is_none() || self.watch_dead || self.watch_ino != cur_ino {
            let prev_ino = self.watch_ino;
            let was_armed = self.kq_fd.is_some() && !self.watch_dead;
            *self = Self::open(bus_dir);
            let now_armed = self.kq_fd.is_some() && !self.watch_dead;
            return now_armed && (!was_armed || self.watch_ino != prev_ino);
        }
        false
    }

    #[must_use]
    pub fn raw_fd(&self) -> Option<RawFd> {
        self.kq_fd.as_ref().map(AsRawFd::as_raw_fd)
    }

    pub fn drain_events(&mut self, revents: libc::c_short) {
        self.drain_relevant(revents);
    }

    pub fn drain_relevant(&mut self, revents: libc::c_short) -> bool {
        if revents == 0 {
            return false;
        }
        if (revents & (libc::POLLERR | libc::POLLHUP | libc::POLLNVAL)) != 0 {
            self.watch_dead = true;
            return true;
        }
        let Some(kq_fd) = self.kq_fd.as_ref() else {
            return true;
        };
        let mut ev = libc::kevent {
            ident: 0,
            filter: 0,
            flags: 0,
            fflags: 0,
            data: 0,
            udata: std::ptr::null_mut(),
        };
        let zero = libc::timespec {
            tv_sec: 0,
            tv_nsec: 0,
        };
        // SAFETY: polling `kq_fd` with a zero timeout into stack `ev`.
        let rc = unsafe {
            libc::kevent(
                kq_fd.as_raw_fd(),
                std::ptr::null(),
                0,
                &raw mut ev,
                1,
                &raw const zero,
            )
        };
        if rc < 0
            || (rc > 0
                && (ev.fflags & (libc::NOTE_DELETE | libc::NOTE_RENAME | libc::NOTE_REVOKE)) != 0)
        {
            self.watch_dead = true;
        }
        true
    }

    pub fn wait_or_wake(&mut self, wake_fd: RawFd, stop: &AtomicBool) {
        self.wait_or_wake_inner(wake_fd, stop, true);
    }

    pub fn wait_or_wake_nodrain(&mut self, wake_fd: RawFd, stop: &AtomicBool) {
        self.wait_or_wake_inner(wake_fd, stop, false);
    }

    fn wait_or_wake_inner(&mut self, wake_fd: RawFd, stop: &AtomicBool, drain_wake: bool) {
        if stop.load(Ordering::SeqCst) {
            return;
        }
        let Some(kq_fd) = self.kq_fd.as_ref() else {
            poll_single_wake(wake_fd, drain_wake);
            return;
        };
        let mut fds = [
            libc::pollfd {
                fd: kq_fd.as_raw_fd(),
                events: libc::POLLIN,
                revents: 0,
            },
            libc::pollfd {
                fd: wake_fd,
                events: libc::POLLIN,
                revents: 0,
            },
        ];
        // SAFETY: valid 2-element pollfd array.
        let _ = unsafe { libc::poll(fds.as_mut_ptr(), fds.len() as libc::nfds_t, -1) };
        if fds[0].revents != 0 {
            self.drain_events(fds[0].revents);
        }
        if drain_wake && fds[1].revents != 0 {
            drain_fd(wake_fd);
        }
    }
}

#[cfg(all(
    unix,
    not(any(
        target_os = "linux",
        target_os = "macos",
        target_os = "ios",
        target_os = "freebsd",
        target_os = "openbsd",
        target_os = "netbsd",
        target_os = "dragonfly",
    ))
))]
pub struct BusDirWatcher;

#[cfg(all(
    unix,
    not(any(
        target_os = "linux",
        target_os = "macos",
        target_os = "ios",
        target_os = "freebsd",
        target_os = "openbsd",
        target_os = "netbsd",
        target_os = "dragonfly",
    ))
))]
impl BusDirWatcher {
    pub fn open(_bus_dir: &Path) -> Self {
        Self
    }
    pub fn open_entries(_dir: &Path, _keep: fn(&[u8]) -> bool) -> Self {
        Self
    }
    pub fn refresh(&mut self, _bus_dir: &Path) -> bool {
        false
    }
    pub fn raw_fd(&self) -> Option<RawFd> {
        None
    }
    pub fn drain_events(&mut self, _revents: libc::c_short) {}
    pub fn drain_relevant(&mut self, _revents: libc::c_short) -> bool {
        false
    }
    pub fn wait_or_wake(&mut self, wake_fd: RawFd, stop: &AtomicBool) {
        if !stop.load(Ordering::SeqCst) {
            poll_single_wake(wake_fd, true);
        }
    }
    pub fn wait_or_wake_nodrain(&mut self, wake_fd: RawFd, stop: &AtomicBool) {
        if !stop.load(Ordering::SeqCst) {
            poll_single_wake(wake_fd, false);
        }
    }
}

// ── SocketWatcher: shared fixed-point plan helper ────────────────────────────

#[cfg(unix)]
const MAX_SOCKET_ARM_PASSES: usize = 8;

#[cfg(unix)]
struct SocketWatchPlan {
    dirs: Vec<(PathBuf, (u64, u64))>,
    extra_file: Option<(PathBuf, (u64, u64))>,
}

#[cfg(unix)]
fn collect_socket_watch_plan(
    socket_dir_target: &Path,
    extra_file: Option<&Path>,
) -> SocketWatchPlan {
    let mut dirs: Vec<(PathBuf, (u64, u64))> = Vec::new();
    let sock_dir = nearest_existing_dir(socket_dir_target);
    if let Some(id) = dir_dev_ino(&sock_dir) {
        dirs.push((sock_dir, id));
    }
    let mut extra_entry = None;
    if let Some(extra) = extra_file {
        let extra_dir = nearest_existing_dir(&target_dir_of(extra));
        if let Some(id) = dir_dev_ino(&extra_dir)
            && !dirs.iter().any(|(_, existing)| *existing == id)
        {
            dirs.push((extra_dir, id));
        }
        if let Some(id) = file_dev_ino(extra) {
            extra_entry = Some((extra.to_path_buf(), id));
        }
    }
    SocketWatchPlan {
        dirs,
        extra_file: extra_entry,
    }
}

// ── SocketWatcher: Linux (`inotify` + `poll`) ────────────────────────────────

#[cfg(target_os = "linux")]
/// Kernel-event wait over one socket path's directory (plus an optional extra file): wakes on
/// creation, replacement, `chmod` (the post-`listen` signal) or removal of that socket, on
/// [`WatchWake::trigger`], or when every [`WatchWake`] is dropped. Zero timers.
pub struct SocketWatcher {
    inotify_fd: OwnedFd,
    wake_r: OwnedFd,
    socket_dir_target: PathBuf,
    socket_name: Option<Vec<u8>>,
    extra_file: Option<PathBuf>,
    extra_file_name: Option<Vec<u8>>,
    extra_in_socket_dir: bool,
    dir_watches: Vec<(PathBuf, (u64, u64), libc::c_int)>,
    extra_file_watch: Option<(PathBuf, (u64, u64), libc::c_int)>,
}

#[cfg(target_os = "linux")]
impl SocketWatcher {
    pub fn new(socket_path: PathBuf, extra_file: Option<PathBuf>) -> io::Result<(Self, WatchWake)> {
        let (mut watcher, wake) = Self::new_unarmed(socket_path, extra_file)?;
        watcher.arm();
        Ok((watcher, wake))
    }

    pub fn any_in(dir: &Path) -> io::Result<(Self, WatchWake)> {
        let (mut watcher, wake) = Self::new_unarmed(dir.join("*"), None)?;
        watcher.socket_name = None;
        watcher.arm();
        Ok((watcher, wake))
    }

    fn new_unarmed(
        socket_path: PathBuf,
        extra_file: Option<PathBuf>,
    ) -> io::Result<(Self, WatchWake)> {
        let inotify_fd = create_inotify()?;
        let (wake_r, wake) = make_wake_pipe()?;
        let socket_dir_target = target_dir_of(&socket_path);
        let socket_name = socket_path.file_name().map(|n| n.as_bytes().to_vec());
        let extra_file_name = extra_file
            .as_ref()
            .and_then(|p| p.file_name())
            .map(|n| n.as_bytes().to_vec());
        let extra_in_socket_dir = extra_file
            .as_ref()
            .is_some_and(|p| target_dir_of(p) == socket_dir_target);
        let watcher = Self {
            inotify_fd,
            wake_r,
            socket_dir_target,
            socket_name,
            extra_file,
            extra_file_name,
            extra_in_socket_dir,
            dir_watches: Vec::new(),
            extra_file_watch: None,
        };
        Ok((watcher, wake))
    }

    pub fn arm(&mut self) {
        for _ in 0..MAX_SOCKET_ARM_PASSES {
            let plan =
                collect_socket_watch_plan(&self.socket_dir_target, self.extra_file.as_deref());
            if !self.apply_watch_plan(plan) {
                break;
            }
        }
    }

    fn apply_watch_plan(&mut self, plan: SocketWatchPlan) -> bool {
        const DIR_MASK: u32 = libc::IN_CREATE
            | libc::IN_MOVED_TO
            | libc::IN_ATTRIB
            | libc::IN_DELETE
            | libc::IN_DELETE_SELF
            | libc::IN_MOVE_SELF;
        const FILE_MASK: u32 =
            libc::IN_MODIFY | libc::IN_ATTRIB | libc::IN_DELETE_SELF | libc::IN_MOVE_SELF;

        let mut changed = false;

        let old_watches = std::mem::take(&mut self.dir_watches);
        for (path, dev_ino, wd) in old_watches {
            if plan.dirs.iter().any(|(_, id)| *id == dev_ino) {
                self.dir_watches.push((path, dev_ino, wd));
            } else {
                inotify_rm_watch(self.inotify_fd.as_raw_fd(), wd);
                changed = true;
            }
        }
        for (dir, dev_ino) in plan.dirs {
            if !self.dir_watches.iter().any(|(_, id, _)| *id == dev_ino) {
                changed = true;
                if let Some(wd) = inotify_add_watch(self.inotify_fd.as_raw_fd(), &dir, DIR_MASK) {
                    self.dir_watches.push((dir, dev_ino, wd));
                }
            }
        }

        match plan.extra_file {
            Some((extra, dev_ino)) => {
                if self.extra_file_watch.as_ref().map(|(_, id, _)| *id) != Some(dev_ino) {
                    changed = true;
                    if let Some((_, _, old_wd)) = self.extra_file_watch.take() {
                        inotify_rm_watch(self.inotify_fd.as_raw_fd(), old_wd);
                    }
                    if let Some(wd) =
                        inotify_add_watch(self.inotify_fd.as_raw_fd(), &extra, FILE_MASK)
                    {
                        self.extra_file_watch = Some((extra, dev_ino, wd));
                    }
                }
            }
            None => {
                if let Some((_, _, old_wd)) = self.extra_file_watch.take() {
                    inotify_rm_watch(self.inotify_fd.as_raw_fd(), old_wd);
                    changed = true;
                }
            }
        }

        changed
    }

    pub fn wait(&mut self) -> WatchEvent {
        let mut fds = [
            libc::pollfd {
                fd: self.inotify_fd.as_raw_fd(),
                events: libc::POLLIN,
                revents: 0,
            },
            libc::pollfd {
                fd: self.wake_r.as_raw_fd(),
                events: libc::POLLIN,
                revents: 0,
            },
        ];
        loop {
            fds[0].revents = 0;
            fds[1].revents = 0;
            // SAFETY: `fds` points to 2 valid `pollfd` entries.
            let rc = unsafe { libc::poll(fds.as_mut_ptr(), 2, -1) };
            if rc < 0 {
                if io::Error::last_os_error().kind() == io::ErrorKind::Interrupted {
                    continue;
                }
                return WatchEvent::Closed;
            }
            if fds[1].revents & (libc::POLLIN | libc::POLLHUP | libc::POLLERR | libc::POLLNVAL) != 0
            {
                if drain_fd_eof(self.wake_r.as_raw_fd()) {
                    return WatchEvent::Closed;
                }
                return WatchEvent::Woken;
            }
            if fds[0].revents & (libc::POLLIN | libc::POLLERR) != 0 {
                if self.drain_inotify() {
                    return WatchEvent::Changed;
                }
                self.arm();
            }
        }
    }

    fn drain_inotify(&mut self) -> bool {
        let mut buf = [0u8; 4096];
        let socket_dir_wd = self
            .dir_watches
            .iter()
            .find(|(p, _, _)| *p == self.socket_dir_target)
            .map(|(_, _, wd)| *wd);
        let extra_dir_wd = self
            .extra_file
            .as_ref()
            .filter(|_| !self.extra_in_socket_dir)
            .and_then(|p| {
                let target = target_dir_of(p);
                self.dir_watches
                    .iter()
                    .find(|(dir, _, _)| *dir == target)
                    .map(|(_, _, wd)| *wd)
            });
        let hdr_size = std::mem::size_of::<libc::inotify_event>();
        let mut relevant = false;
        loop {
            // SAFETY: `inotify_fd` is non-blocking and `buf` is writable.
            let n = unsafe {
                libc::read(
                    self.inotify_fd.as_raw_fd(),
                    buf.as_mut_ptr().cast::<libc::c_void>(),
                    buf.len(),
                )
            };
            if n <= 0 {
                if n < 0 && io::Error::last_os_error().kind() == io::ErrorKind::Interrupted {
                    continue;
                }
                break;
            }
            let len = n as usize;
            let mut offset = 0usize;
            while offset + hdr_size <= len {
                // SAFETY: `offset + hdr_size <= len` and `read_unaligned` has no alignment requirement.
                let ev: libc::inotify_event = unsafe {
                    std::ptr::read_unaligned(buf.as_ptr().add(offset).cast::<libc::inotify_event>())
                };
                let name_len = ev.len as usize;
                let next_offset = offset.saturating_add(hdr_size).saturating_add(name_len);
                if next_offset > len {
                    relevant = true;
                    break;
                }
                let name = if name_len > 0 {
                    let raw = &buf[offset + hdr_size..next_offset];
                    raw.split(|&b| b == 0).next().unwrap_or(&[])
                } else {
                    &[]
                };
                if (ev.mask & (libc::IN_Q_OVERFLOW | libc::IN_DELETE_SELF | libc::IN_MOVE_SELF))
                    != 0
                {
                    relevant = true;
                } else if Some(ev.wd) == socket_dir_wd && !name.is_empty() {
                    if self.socket_name.as_deref().is_none_or(|s| s == name)
                        || (self.extra_in_socket_dir
                            && self.extra_file_name.as_deref() == Some(name))
                    {
                        relevant = true;
                    }
                } else if Some(ev.wd) == extra_dir_wd && !name.is_empty() {
                    if self.extra_file_name.as_deref() == Some(name) {
                        relevant = true;
                    }
                } else {
                    relevant = true;
                }
                offset = next_offset;
            }
        }
        let prev_dirs = std::mem::take(&mut self.dir_watches);
        for (path, dev_ino, wd) in prev_dirs {
            if dir_dev_ino(&path) == Some(dev_ino) {
                self.dir_watches.push((path, dev_ino, wd));
            } else {
                inotify_rm_watch(self.inotify_fd.as_raw_fd(), wd);
            }
        }
        if let Some((ref path, dev_ino, wd)) = self.extra_file_watch
            && file_dev_ino(path) != Some(dev_ino)
        {
            inotify_rm_watch(self.inotify_fd.as_raw_fd(), wd);
            self.extra_file_watch = None;
        }
        relevant
    }
}

// ── SocketWatcher: macOS / BSD (`kqueue` + `EVFILT_VNODE`) ───────────────────

#[cfg(any(
    target_os = "macos",
    target_os = "ios",
    target_os = "freebsd",
    target_os = "openbsd",
    target_os = "netbsd",
    target_os = "dragonfly",
))]
pub struct SocketWatcher {
    kq_fd: OwnedFd,
    wake_r: OwnedFd,
    socket_dir_target: PathBuf,
    extra_file: Option<PathBuf>,
    watches: Vec<((u64, u64), OwnedFd)>,
}

#[cfg(any(
    target_os = "macos",
    target_os = "ios",
    target_os = "freebsd",
    target_os = "openbsd",
    target_os = "netbsd",
    target_os = "dragonfly",
))]
impl SocketWatcher {
    pub fn new(socket_path: PathBuf, extra_file: Option<PathBuf>) -> io::Result<(Self, WatchWake)> {
        let (mut watcher, wake) = Self::new_unarmed(socket_path, extra_file)?;
        watcher.arm();
        Ok((watcher, wake))
    }

    pub fn any_in(dir: &Path) -> io::Result<(Self, WatchWake)> {
        Self::new(dir.join("*"), None)
    }

    fn new_unarmed(
        socket_path: PathBuf,
        extra_file: Option<PathBuf>,
    ) -> io::Result<(Self, WatchWake)> {
        let kq_fd = create_kqueue()?;
        let (wake_r, wake) = make_wake_pipe()?;
        kqueue_register_read(kq_fd.as_raw_fd(), wake_r.as_raw_fd())?;
        let socket_dir_target = target_dir_of(&socket_path);
        Ok((
            Self {
                kq_fd,
                wake_r,
                socket_dir_target,
                extra_file,
                watches: Vec::new(),
            },
            wake,
        ))
    }

    pub fn arm(&mut self) {
        for _ in 0..MAX_SOCKET_ARM_PASSES {
            let plan =
                collect_socket_watch_plan(&self.socket_dir_target, self.extra_file.as_deref());
            if !self.apply_watch_plan(plan) {
                break;
            }
        }
    }

    fn apply_watch_plan(&mut self, plan: SocketWatchPlan) -> bool {
        let mut want: Vec<(PathBuf, (u64, u64))> =
            Vec::with_capacity(plan.dirs.len() + usize::from(plan.extra_file.is_some()));
        for (path, id) in plan.dirs {
            if !want.iter().any(|(_, existing)| *existing == id) {
                want.push((path, id));
            }
        }
        if let Some((path, id)) = plan.extra_file
            && !want.iter().any(|(_, existing)| *existing == id)
        {
            want.push((path, id));
        }
        let mut changed = false;
        let before = self.watches.len();
        self.watches
            .retain(|(id, _)| want.iter().any(|(_, want_id)| *want_id == *id));
        if self.watches.len() != before {
            changed = true;
        }
        for (path, want_id) in want {
            if !self.watches.iter().any(|(id, _)| *id == want_id) {
                changed = true;
                if let Some(fd) = open_vnode(&path) {
                    let actual_id = fd_dev_ino(fd.as_raw_fd()).unwrap_or(want_id);
                    if !self.watches.iter().any(|(id, _)| *id == actual_id)
                        && kqueue_register_vnode(self.kq_fd.as_raw_fd(), fd.as_raw_fd())
                    {
                        self.watches.push((actual_id, fd));
                    }
                }
            }
        }
        changed
    }

    pub fn wait(&mut self) -> WatchEvent {
        // SAFETY: `libc::kevent` is a plain C struct; zero-initialization is valid.
        let mut events: [libc::kevent; 8] = unsafe { std::mem::zeroed() };
        loop {
            // SAFETY: `kq_fd` is valid and `events` has room for 8 entries.
            let n = unsafe {
                libc::kevent(
                    self.kq_fd.as_raw_fd(),
                    std::ptr::null(),
                    0,
                    events.as_mut_ptr(),
                    events.len() as libc::c_int,
                    std::ptr::null(),
                )
            };
            if n < 0 {
                if io::Error::last_os_error().kind() == io::ErrorKind::Interrupted {
                    continue;
                }
                return WatchEvent::Closed;
            }
            let count = n as usize;
            let mut woke = false;
            let mut closed = false;
            let mut changed = false;
            for ev in &events[..count] {
                if ev.filter == libc::EVFILT_READ && ev.ident == self.wake_r.as_raw_fd() as usize {
                    if drain_fd_eof(self.wake_r.as_raw_fd()) || (ev.flags & libc::EV_EOF) != 0 {
                        closed = true;
                    } else {
                        woke = true;
                    }
                } else if ev.filter == libc::EVFILT_VNODE {
                    changed = true;
                    if (ev.fflags & (libc::NOTE_DELETE | libc::NOTE_RENAME)) != 0 {
                        let ident = ev.ident;
                        self.watches
                            .retain(|(_, f)| f.as_raw_fd() as usize != ident);
                    }
                }
            }
            if closed {
                return WatchEvent::Closed;
            }
            if woke {
                return WatchEvent::Woken;
            }
            if changed {
                return WatchEvent::Changed;
            }
        }
    }
}

// ── PathWatcher: multi-path background watcher ───────────────────────────────

#[cfg(unix)]
mod path_watch {
    use super::*;
    use std::thread::{self, JoinHandle};

    const MAX_SNAPSHOT_BYTES: u64 = 1024 * 1024;

    pub(super) struct UnixPathWatcher {
        stop_wr: Option<OwnedFd>,
        thread: Option<JoinHandle<()>>,
    }

    impl Drop for UnixPathWatcher {
        fn drop(&mut self) {
            self.stop_wr.take();
            if let Some(h) = self.thread.take() {
                let _ = h.join();
            }
        }
    }

    impl UnixPathWatcher {
        pub(super) fn try_start(
            thread_name: &str,
            paths: Vec<PathBuf>,
            on_change: Arc<dyn Fn() + Send + Sync>,
        ) -> io::Result<(Self, Vec<Option<Vec<u8>>>)> {
            let (stop_rd, stop_wr) = SelfPipe::new()?.into_parts();
            let mut backend = Backend::new(paths.clone(), stop_rd)?;
            backend.arm();
            let initial_snap = snapshot_files(&paths);
            let caller_snap: Vec<Option<Vec<u8>>> = initial_snap
                .iter()
                .cloned()
                .map(FileSnap::into_content)
                .collect();
            let handle = thread::Builder::new()
                .name(thread_name.to_owned())
                .spawn(move || {
                    let mut last_snap = initial_snap;
                    loop {
                        match backend.wait() {
                            WaitResult::Closed => break,
                            WaitResult::Changed => {
                                backend.arm();
                                let next_snap = snapshot_files(&paths);
                                if next_snap != last_snap {
                                    last_snap = next_snap;
                                    on_change();
                                }
                            }
                        }
                    }
                })?;
            Ok((
                Self {
                    stop_wr: Some(stop_wr),
                    thread: Some(handle),
                },
                caller_snap,
            ))
        }
    }

    enum WaitResult {
        Changed,
        Closed,
    }

    #[derive(Clone, Debug, PartialEq, Eq)]
    enum FileSnap {
        Missing,
        Bytes(Vec<u8>),
        LargeMeta {
            dev: u64,
            ino: u64,
            len: u64,
            mtime_sec: i64,
            mtime_nsec: i64,
        },
    }

    impl FileSnap {
        fn of(path: &Path) -> Self {
            let Ok(meta) = std::fs::metadata(path) else {
                return Self::Missing;
            };
            if !meta.is_file() {
                return Self::Missing;
            }
            if meta.len() > MAX_SNAPSHOT_BYTES {
                return Self::LargeMeta {
                    dev: meta.dev(),
                    ino: meta.ino(),
                    len: meta.len(),
                    mtime_sec: meta.mtime(),
                    mtime_nsec: meta.mtime_nsec(),
                };
            }
            std::fs::read(path).map_or(Self::Missing, Self::Bytes)
        }

        fn into_content(self) -> Option<Vec<u8>> {
            match self {
                Self::Bytes(bytes) => Some(bytes),
                Self::Missing | Self::LargeMeta { .. } => None,
            }
        }
    }

    fn snapshot_files(paths: &[PathBuf]) -> Vec<FileSnap> {
        paths.iter().map(|p| FileSnap::of(p)).collect()
    }

    type DevIno = (u64, u64);

    const MAX_ARM_PASSES: usize = 8;

    struct WantedDir {
        dev_ino: DevIno,
        path: PathBuf,
        #[cfg(target_os = "linux")]
        exact_names: Vec<Vec<u8>>,
        #[cfg(target_os = "linux")]
        watch_ancestor_create: bool,
    }

    struct WatchPlan {
        dirs: Vec<WantedDir>,
        files: Vec<(PathBuf, DevIno)>,
    }

    fn register_dir_interest(
        wanted_dirs: &mut Vec<WantedDir>,
        target_dir: &Path,
        entry_name: Option<&[u8]>,
    ) {
        if let Some(id) = dir_dev_ino(target_dir) {
            if let Some(existing) = wanted_dirs.iter_mut().find(|d| d.dev_ino == id) {
                #[cfg(target_os = "linux")]
                match entry_name {
                    Some(name) if !name.is_empty() => {
                        if !existing.exact_names.iter().any(|n| n.as_slice() == name) {
                            existing.exact_names.push(name.to_vec());
                        }
                    }
                    _ => existing.watch_ancestor_create = true,
                }
                #[cfg(not(target_os = "linux"))]
                let _ = (existing, entry_name);
            } else {
                #[cfg(target_os = "linux")]
                let (exact_names, watch_ancestor_create) = match entry_name {
                    Some(name) if !name.is_empty() => (vec![name.to_vec()], false),
                    _ => (Vec::new(), true),
                };
                #[cfg(not(target_os = "linux"))]
                let _ = entry_name;
                wanted_dirs.push(WantedDir {
                    dev_ino: id,
                    path: target_dir.to_path_buf(),
                    #[cfg(target_os = "linux")]
                    exact_names,
                    #[cfg(target_os = "linux")]
                    watch_ancestor_create,
                });
            }
        } else {
            let anc = nearest_existing_dir(target_dir);
            if let Some(id) = dir_dev_ino(&anc) {
                if let Some(existing) = wanted_dirs.iter_mut().find(|d| d.dev_ino == id) {
                    #[cfg(target_os = "linux")]
                    {
                        existing.watch_ancestor_create = true;
                    }
                    #[cfg(not(target_os = "linux"))]
                    let _ = existing;
                } else {
                    wanted_dirs.push(WantedDir {
                        dev_ino: id,
                        path: anc,
                        #[cfg(target_os = "linux")]
                        exact_names: Vec::new(),
                        #[cfg(target_os = "linux")]
                        watch_ancestor_create: true,
                    });
                }
            }
        }
    }

    fn collect_symlink_dir_components(dir: &Path, wanted_dirs: &mut Vec<WantedDir>) {
        let mut cur = dir;
        loop {
            if let Some(name) = cur.file_name()
                && let Ok(meta) = std::fs::symlink_metadata(cur)
                && meta.file_type().is_symlink()
            {
                let parent = target_dir_of(cur);
                register_dir_interest(wanted_dirs, &parent, Some(name.as_bytes()));
                if dir_dev_ino(cur).is_none() {
                    let mut target_cur = cur.to_path_buf();
                    for _ in 0..16 {
                        let Ok(link) = std::fs::read_link(&target_cur) else {
                            break;
                        };
                        let base_dir = target_dir_of(&target_cur);
                        let base = std::fs::canonicalize(&base_dir).unwrap_or(base_dir);
                        let next = if link.is_absolute() {
                            link
                        } else {
                            base.join(link)
                        };
                        register_dir_interest(wanted_dirs, &next, None);
                        if std::fs::symlink_metadata(&next)
                            .is_ok_and(|m| m.file_type().is_symlink())
                        {
                            target_cur = next;
                        } else {
                            break;
                        }
                    }
                }
            }
            match cur.parent() {
                Some(parent) if !parent.as_os_str().is_empty() && parent != cur => cur = parent,
                _ => break,
            }
        }
    }

    fn collect_watch_plan(targets: &[PathBuf]) -> WatchPlan {
        let mut wanted_dirs: Vec<WantedDir> = Vec::new();
        let mut wanted_files: Vec<(PathBuf, DevIno)> = Vec::new();

        for file_path in targets {
            let mut cur = file_path.clone();
            for _ in 0..16 {
                let cur_dir = target_dir_of(&cur);
                collect_symlink_dir_components(&cur_dir, &mut wanted_dirs);
                register_dir_interest(
                    &mut wanted_dirs,
                    &cur_dir,
                    cur.file_name().map(|n| n.as_bytes()),
                );
                if let Ok(meta) = std::fs::symlink_metadata(&cur)
                    && meta.file_type().is_symlink()
                    && let Ok(link) = std::fs::read_link(&cur)
                {
                    let base = std::fs::canonicalize(&cur_dir).unwrap_or(cur_dir);
                    cur = if link.is_absolute() {
                        link
                    } else {
                        base.join(link)
                    };
                    continue;
                }
                if let Ok(canon) = std::fs::canonicalize(&cur) {
                    let canon_dir = target_dir_of(&canon);
                    register_dir_interest(
                        &mut wanted_dirs,
                        &canon_dir,
                        canon.file_name().map(|n| n.as_bytes()),
                    );
                }
                break;
            }
            if let Some(id) = file_dev_ino(file_path)
                && !wanted_files.iter().any(|(_, existing)| *existing == id)
            {
                wanted_files.push((file_path.clone(), id));
            }
        }

        WatchPlan {
            dirs: wanted_dirs,
            files: wanted_files,
        }
    }

    #[cfg(target_os = "linux")]
    struct DirWatch {
        dev_ino: (u64, u64),
        wd: libc::c_int,
        exact_names: Vec<Vec<u8>>,
        watch_ancestor_create: bool,
    }

    #[cfg(target_os = "linux")]
    struct FileWatch {
        dev_ino: (u64, u64),
        wd: libc::c_int,
    }

    #[cfg(target_os = "linux")]
    struct Backend {
        inotify_fd: OwnedFd,
        stop_rd: OwnedFd,
        targets: Vec<PathBuf>,
        dir_watches: Vec<DirWatch>,
        file_watches: Vec<FileWatch>,
    }

    #[cfg(target_os = "linux")]
    impl Backend {
        fn new(paths: Vec<PathBuf>, stop_rd: OwnedFd) -> io::Result<Self> {
            let inotify_fd = create_inotify()?;
            Ok(Self {
                inotify_fd,
                stop_rd,
                targets: paths,
                dir_watches: Vec::new(),
                file_watches: Vec::new(),
            })
        }

        fn arm(&mut self) {
            for _ in 0..MAX_ARM_PASSES {
                let plan = collect_watch_plan(&self.targets);
                if !self.apply_watch_plan(plan) {
                    break;
                }
            }
        }

        fn apply_watch_plan(&mut self, plan: WatchPlan) -> bool {
            const DIR_MASK: u32 = libc::IN_CLOSE_WRITE
                | libc::IN_MOVED_TO
                | libc::IN_MOVED_FROM
                | libc::IN_CREATE
                | libc::IN_DELETE
                | libc::IN_DELETE_SELF
                | libc::IN_MOVE_SELF;
            const FILE_MASK: u32 =
                libc::IN_CLOSE_WRITE | libc::IN_ATTRIB | libc::IN_DELETE_SELF | libc::IN_MOVE_SELF;

            let WatchPlan {
                dirs: wanted_dirs,
                files: wanted_files,
            } = plan;
            let mut changed = false;

            let old_dirs = std::mem::take(&mut self.dir_watches);
            for mut dw in old_dirs {
                if let Some(wanted) = wanted_dirs.iter().find(|w| w.dev_ino == dw.dev_ino) {
                    if dw.exact_names != wanted.exact_names
                        || dw.watch_ancestor_create != wanted.watch_ancestor_create
                    {
                        dw.exact_names = wanted.exact_names.clone();
                        dw.watch_ancestor_create = wanted.watch_ancestor_create;
                        changed = true;
                    }
                    self.dir_watches.push(dw);
                } else {
                    inotify_rm_watch(self.inotify_fd.as_raw_fd(), dw.wd);
                    changed = true;
                }
            }
            for wanted in wanted_dirs {
                if !self
                    .dir_watches
                    .iter()
                    .any(|dw| dw.dev_ino == wanted.dev_ino)
                {
                    changed = true;
                    if let Some(wd) =
                        inotify_add_watch(self.inotify_fd.as_raw_fd(), &wanted.path, DIR_MASK)
                    {
                        if let Some(existing) = self.dir_watches.iter_mut().find(|d| d.wd == wd) {
                            for name in wanted.exact_names {
                                if !existing.exact_names.contains(&name) {
                                    existing.exact_names.push(name);
                                }
                            }
                            existing.watch_ancestor_create |= wanted.watch_ancestor_create;
                        } else {
                            self.dir_watches.push(DirWatch {
                                dev_ino: wanted.dev_ino,
                                wd,
                                exact_names: wanted.exact_names,
                                watch_ancestor_create: wanted.watch_ancestor_create,
                            });
                        }
                    }
                }
            }

            let old_files = std::mem::take(&mut self.file_watches);
            for fw in old_files {
                if wanted_files.iter().any(|(_, id)| *id == fw.dev_ino) {
                    self.file_watches.push(fw);
                } else {
                    inotify_rm_watch(self.inotify_fd.as_raw_fd(), fw.wd);
                    changed = true;
                }
            }
            for (file, dev_ino) in wanted_files {
                if !self.file_watches.iter().any(|fw| fw.dev_ino == dev_ino) {
                    changed = true;
                    if let Some(wd) =
                        inotify_add_watch(self.inotify_fd.as_raw_fd(), &file, FILE_MASK)
                        && !self.file_watches.iter().any(|fw| fw.wd == wd)
                    {
                        self.file_watches.push(FileWatch { dev_ino, wd });
                    }
                }
            }
            changed
        }

        fn wait(&mut self) -> WaitResult {
            let mut pfds = [
                libc::pollfd {
                    fd: self.inotify_fd.as_raw_fd(),
                    events: libc::POLLIN,
                    revents: 0,
                },
                libc::pollfd {
                    fd: self.stop_rd.as_raw_fd(),
                    events: libc::POLLIN,
                    revents: 0,
                },
            ];
            loop {
                pfds[0].revents = 0;
                pfds[1].revents = 0;
                // SAFETY: `pfds` holds two valid open fds; timeout -1 blocks without polling.
                let rc = unsafe { libc::poll(pfds.as_mut_ptr(), 2, -1) };
                if rc < 0 {
                    if io::Error::last_os_error().kind() == io::ErrorKind::Interrupted {
                        continue;
                    }
                    return WaitResult::Closed;
                }
                if pfds[1].revents != 0 {
                    return WaitResult::Closed;
                }
                if pfds[0].revents & (libc::POLLIN | libc::POLLERR) != 0 {
                    if self.drain_inotify() {
                        return WaitResult::Changed;
                    }
                    self.arm();
                }
            }
        }

        fn drain_inotify(&mut self) -> bool {
            let mut buf = [0u8; 4096];
            let mut relevant = false;
            let mut overflow = false;
            let mut ignored_wds: Vec<libc::c_int> = Vec::new();
            let mut rm_wds: Vec<libc::c_int> = Vec::new();

            loop {
                // SAFETY: `inotify_fd` is non-blocking and `buf` is writable.
                let n = unsafe {
                    libc::read(
                        self.inotify_fd.as_raw_fd(),
                        buf.as_mut_ptr().cast::<libc::c_void>(),
                        buf.len(),
                    )
                };
                if n <= 0 {
                    if n < 0 && io::Error::last_os_error().kind() == io::ErrorKind::Interrupted {
                        continue;
                    }
                    break;
                }
                self.parse_inotify_bytes(
                    &buf[..n as usize],
                    &mut relevant,
                    &mut overflow,
                    &mut ignored_wds,
                    &mut rm_wds,
                );
            }

            self.finalize_inotify_batch(overflow, &ignored_wds, &mut rm_wds);
            relevant
        }

        fn parse_inotify_bytes(
            &self,
            data: &[u8],
            relevant: &mut bool,
            overflow: &mut bool,
            ignored_wds: &mut Vec<libc::c_int>,
            rm_wds: &mut Vec<libc::c_int>,
        ) {
            let hdr_size = std::mem::size_of::<libc::inotify_event>();
            let len = data.len();
            let mut offset = 0usize;
            while offset + hdr_size <= len {
                // SAFETY: `offset + hdr_size <= len` and `read_unaligned` needs no alignment.
                let ev: libc::inotify_event = unsafe {
                    std::ptr::read_unaligned(
                        data.as_ptr().add(offset).cast::<libc::inotify_event>(),
                    )
                };
                let name_len = ev.len as usize;
                let next_offset = offset.saturating_add(hdr_size).saturating_add(name_len);
                if next_offset > len {
                    *relevant = true;
                    break;
                }
                let name = if name_len > 0 {
                    let raw = &data[offset + hdr_size..next_offset];
                    raw.split(|&b| b == 0).next().unwrap_or(&[])
                } else {
                    &[]
                };

                if (ev.mask & libc::IN_Q_OVERFLOW) != 0 {
                    *overflow = true;
                    *relevant = true;
                } else if (ev.mask & (libc::IN_IGNORED | libc::IN_DELETE_SELF | libc::IN_MOVE_SELF))
                    != 0
                {
                    let is_known = self.dir_watches.iter().any(|d| d.wd == ev.wd)
                        || self.file_watches.iter().any(|f| f.wd == ev.wd);
                    if (ev.mask & libc::IN_IGNORED) != 0 {
                        ignored_wds.push(ev.wd);
                        if is_known {
                            *relevant = true;
                        }
                    } else {
                        rm_wds.push(ev.wd);
                        *relevant = true;
                    }
                } else if self.file_watches.iter().any(|fw| fw.wd == ev.wd) {
                    *relevant = true;
                } else if let Some(dw) = self.dir_watches.iter().find(|dw| dw.wd == ev.wd) {
                    let matched_exact =
                        !name.is_empty() && dw.exact_names.iter().any(|n| n.as_slice() == name);
                    let matched_ancestor = dw.watch_ancestor_create
                        && (ev.mask & (libc::IN_CREATE | libc::IN_MOVED_TO)) != 0;
                    if matched_exact || matched_ancestor {
                        *relevant = true;
                    }
                }
                offset = next_offset;
            }
        }

        fn finalize_inotify_batch(
            &mut self,
            overflow: bool,
            ignored_wds: &[libc::c_int],
            rm_wds: &mut Vec<libc::c_int>,
        ) {
            if overflow {
                let mut wds: Vec<libc::c_int> = self
                    .dir_watches
                    .drain(..)
                    .map(|d| d.wd)
                    .chain(self.file_watches.drain(..).map(|f| f.wd))
                    .collect();
                wds.sort_unstable();
                wds.dedup();
                for wd in wds {
                    if !ignored_wds.contains(&wd) {
                        inotify_rm_watch(self.inotify_fd.as_raw_fd(), wd);
                    }
                }
                return;
            }

            rm_wds.sort_unstable();
            rm_wds.dedup();
            for &wd in rm_wds.iter() {
                if !ignored_wds.contains(&wd) {
                    inotify_rm_watch(self.inotify_fd.as_raw_fd(), wd);
                }
            }
            if !ignored_wds.is_empty() || !rm_wds.is_empty() {
                self.dir_watches
                    .retain(|d| !ignored_wds.contains(&d.wd) && !rm_wds.contains(&d.wd));
                self.file_watches
                    .retain(|f| !ignored_wds.contains(&f.wd) && !rm_wds.contains(&f.wd));
            }
        }
    }

    #[cfg(any(
        target_os = "macos",
        target_os = "ios",
        target_os = "freebsd",
        target_os = "openbsd",
        target_os = "netbsd",
        target_os = "dragonfly",
    ))]
    struct VnodeWatch {
        dev_ino: (u64, u64),
        fd: OwnedFd,
    }

    #[cfg(any(
        target_os = "macos",
        target_os = "ios",
        target_os = "freebsd",
        target_os = "openbsd",
        target_os = "netbsd",
        target_os = "dragonfly",
    ))]
    struct Backend {
        kq_fd: OwnedFd,
        stop_rd: OwnedFd,
        targets: Vec<PathBuf>,
        watches: Vec<VnodeWatch>,
    }

    #[cfg(any(
        target_os = "macos",
        target_os = "ios",
        target_os = "freebsd",
        target_os = "openbsd",
        target_os = "netbsd",
        target_os = "dragonfly",
    ))]
    impl Backend {
        fn new(paths: Vec<PathBuf>, stop_rd: OwnedFd) -> io::Result<Self> {
            let kq_fd = create_kqueue()?;
            kqueue_register_read(kq_fd.as_raw_fd(), stop_rd.as_raw_fd())?;
            Ok(Self {
                kq_fd,
                stop_rd,
                targets: paths,
                watches: Vec::new(),
            })
        }

        fn arm(&mut self) {
            for _ in 0..MAX_ARM_PASSES {
                let plan = collect_watch_plan(&self.targets);
                if !self.apply_watch_plan(plan) {
                    break;
                }
            }
        }

        fn apply_watch_plan(&mut self, plan: WatchPlan) -> bool {
            let WatchPlan {
                dirs: wanted_dirs,
                files: wanted_files,
            } = plan;
            let mut want: Vec<(PathBuf, DevIno)> =
                Vec::with_capacity(wanted_dirs.len() + wanted_files.len());
            for d in wanted_dirs {
                if !want.iter().any(|(_, id)| *id == d.dev_ino) {
                    want.push((d.path, d.dev_ino));
                }
            }
            for (path, dev_ino) in wanted_files {
                if !want.iter().any(|(_, id)| *id == dev_ino) {
                    want.push((path, dev_ino));
                }
            }
            let mut changed = false;
            let before = self.watches.len();
            self.watches
                .retain(|w| want.iter().any(|(_, id)| *id == w.dev_ino));
            if self.watches.len() != before {
                changed = true;
            }
            for (path, want_id) in want {
                if !self.watches.iter().any(|w| w.dev_ino == want_id) {
                    changed = true;
                    if let Some(fd) = open_vnode(&path) {
                        let actual_id = fd_dev_ino(fd.as_raw_fd()).unwrap_or(want_id);
                        if !self.watches.iter().any(|w| w.dev_ino == actual_id)
                            && kqueue_register_vnode(self.kq_fd.as_raw_fd(), fd.as_raw_fd())
                        {
                            self.watches.push(VnodeWatch {
                                dev_ino: actual_id,
                                fd,
                            });
                        }
                    }
                }
            }
            changed
        }

        fn wait(&mut self) -> WaitResult {
            // SAFETY: `libc::kevent` is a plain C struct; zero-initialization is valid.
            let mut events: [libc::kevent; 8] = unsafe { std::mem::zeroed() };
            loop {
                // SAFETY: `kq_fd` is valid and `events` has room for 8 entries.
                let n = unsafe {
                    libc::kevent(
                        self.kq_fd.as_raw_fd(),
                        std::ptr::null(),
                        0,
                        events.as_mut_ptr(),
                        events.len() as libc::c_int,
                        std::ptr::null(),
                    )
                };
                if n < 0 {
                    if io::Error::last_os_error().kind() == io::ErrorKind::Interrupted {
                        continue;
                    }
                    return WaitResult::Closed;
                }
                let mut changed = false;
                for ev in &events[..n as usize] {
                    if ev.filter == libc::EVFILT_READ
                        && ev.ident == self.stop_rd.as_raw_fd() as usize
                    {
                        return WaitResult::Closed;
                    }
                    if ev.filter == libc::EVFILT_VNODE {
                        changed = true;
                        if (ev.fflags & (libc::NOTE_DELETE | libc::NOTE_RENAME)) != 0 {
                            let ident = ev.ident;
                            self.watches.retain(|w| w.fd.as_raw_fd() as usize != ident);
                        }
                    }
                }
                if changed {
                    return WaitResult::Changed;
                }
            }
        }
    }
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use std::fs;
    use std::os::unix::fs::DirBuilderExt;
    use std::sync::mpsc;
    use std::thread;
    use std::time::Duration;

    struct Scratch(PathBuf);

    impl Scratch {
        fn new(tag: &str) -> Self {
            let path =
                std::env::temp_dir().join(format!("rmux-ipc-fsw-{tag}-{}", std::process::id()));
            let _ = fs::remove_dir_all(&path);
            fs::DirBuilder::new()
                .recursive(true)
                .mode(0o700)
                .create(&path)
                .unwrap();
            Self(path)
        }
    }

    impl Drop for Scratch {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    #[test]
    fn bus_dir_watcher_wakes_on_entry_create() {
        let dir = Scratch::new("busdir");
        let mut watcher = BusDirWatcher::open(&dir.0);
        let wake = SelfPipe::new().expect("pipe");
        let stop = Arc::new(AtomicBool::new(false));
        let stop_bg = Arc::clone(&stop);
        let wake_rd = wake.read_fd();

        let (tx, rx) = mpsc::channel();
        let bg = thread::spawn(move || {
            watcher.wait_or_wake(wake_rd, &stop_bg);
            let _ = tx.send(());
        });

        fs::write(dir.0.join("bus.sock"), b"x").unwrap();
        rx.recv_timeout(Duration::from_secs(2))
            .expect("BusDirWatcher must wake on file create");
        bg.join().unwrap();
        drop(wake);
    }

    #[test]
    fn path_watcher_detects_atomic_rename_change() {
        let dir = Scratch::new("pathwatch");
        let target = dir.0.join("cfg.toml");
        fs::write(&target, b"a = 1\n").unwrap();

        let (tx, rx) = mpsc::channel();
        let (watcher, snap) = PathWatcher::try_start_with_snapshot(
            "rmux-ipc-test-pw",
            vec![target.clone()],
            Arc::new(move || {
                let _ = tx.send(());
            }),
        )
        .expect("start PathWatcher");
        assert_eq!(snap, vec![Some(b"a = 1\n".to_vec())]);

        let tmp = dir.0.join("cfg.toml.tmp");
        fs::write(&tmp, b"a = 2\n").unwrap();
        fs::rename(&tmp, &target).unwrap();

        rx.recv_timeout(Duration::from_secs(2))
            .expect("PathWatcher must detect atomic rename");
        drop(watcher);
    }
}
