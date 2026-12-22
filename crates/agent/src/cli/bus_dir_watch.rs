//! Directory watcher (`inotify` on Linux, `kqueue` on macOS) used by
//! `bus_stream.rs` and `attach_stream.rs` for zero-timer reconnect detection,
//! and by `bus_termd_ns.rs` for termd namespaces starting and stopping.

#[cfg(target_os = "linux")]
use std::io;
use std::os::fd::{AsRawFd, OwnedFd, RawFd};
use std::os::unix::fs::MetadataExt;
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};

use super::bus_sock::drain_fd;

fn poll_single_wake(wake_fd: RawFd) {
    let mut pfd = libc::pollfd {
        fd: wake_fd,
        events: libc::POLLIN,
        revents: 0,
    };
    // SAFETY: valid 1-element pollfd for owned wake pipe.
    let _ = unsafe { libc::poll(&mut pfd, 1, -1) };
    if pfd.revents != 0 {
        drain_fd(wake_fd);
    }
}

fn poll_single_wake_nodrain(wake_fd: RawFd) {
    let mut pfd = libc::pollfd {
        fd: wake_fd,
        events: libc::POLLIN,
        revents: 0,
    };
    // SAFETY: valid 1-element pollfd for owned wake pipe.
    let _ = unsafe { libc::poll(&mut pfd, 1, -1) };
}

/// Which directory entries a watcher wakes for: `None` is every event.
#[cfg(target_os = "linux")]
pub(crate) type EntryFilter = Option<fn(&[u8]) -> bool>;

/// Drains all queued events from a non-blocking Linux inotify fd and returns
/// `(dead, relevant)`: `dead` if the watch was invalidated (`IN_IGNORED`,
/// `IN_DELETE_SELF`, `IN_MOVE_SELF`, or `IN_Q_OVERFLOW`, which can drop a
/// queued `IN_IGNORED`) or the fd returned an unexpected error; `relevant` if
/// an event named an entry `keep` accepts (any event when `keep` is `None`).
#[cfg(target_os = "linux")]
fn drain_inotify_events(fd: RawFd, keep: EntryFilter) -> (bool, bool) {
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
            // SAFETY: `off + hdr_size <= n <= buf.len()`; `read_unaligned`
            // avoids alignment assumptions on the byte buffer.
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
            relevant |= keep.is_none_or(|keep| keep(name));
            off += step;
        }
    }
    (watch_dead, relevant || watch_dead)
}

/// Returns the deepest existing ancestor of `bus_dir` (or `bus_dir` itself once
/// it exists) so watching works even when multiple parent directories have yet
/// to be created.
#[cfg(any(target_os = "linux", target_os = "macos"))]
fn target_dir(bus_dir: &Path) -> &Path {
    let mut cur = bus_dir;
    loop {
        if cur.is_dir() {
            return cur;
        }
        match cur.parent() {
            Some(parent) if !parent.as_os_str().is_empty() => cur = parent,
            _ => return Path::new("/"),
        }
    }
}

/// Persistent filesystem watcher on `bus_dir` (or its deepest existing ancestor
/// until `bus_dir` exists), kept open across failed connect attempts so an
/// event (e.g. `bus.sock` created or renamed back) arriving during a failed
/// connect is already queued when `wait_or_wake` enters `poll()`.
#[cfg(target_os = "linux")]
pub(crate) struct BusDirWatcher {
    inotify_fd: Option<OwnedFd>,
    /// Set by [`Self::open_entries`]: wake only for entries it accepts.
    keep: EntryFilter,
    /// `keep` applies: the watch is on the directory itself, not an ancestor
    /// waiting for it to appear.
    filtering: bool,
    pub(crate) watch_ino: Option<(u64, u64)>,
    /// Forced re-open flag set when drained inotify events report `IN_IGNORED`,
    /// `IN_DELETE_SELF`, `IN_MOVE_SELF`, or `IN_Q_OVERFLOW`, so recreating
    /// `bus_dir` with a reused inode number still re-arms the watch.
    pub(crate) watch_dead: bool,
}

#[cfg(target_os = "linux")]
impl BusDirWatcher {
    pub(crate) fn dir_ino(path: &Path) -> Option<(u64, u64)> {
        let md = std::fs::metadata(path).ok()?;
        Some((md.dev(), md.ino()))
    }

    pub(crate) fn open(bus_dir: &Path) -> Self {
        Self::open_with(bus_dir, None)
    }

    /// Watches `dir` for entries created, deleted, renamed or re-attributed,
    /// waking only for names `keep` accepts (every event while `dir` doesn't
    /// exist yet and an ancestor is watched).
    pub(crate) fn open_entries(dir: &Path, keep: fn(&[u8]) -> bool) -> Self {
        Self::open_with(dir, Some(keep))
    }

    fn open_with(bus_dir: &Path, keep: EntryFilter) -> Self {
        use std::ffi::CString;
        use std::os::fd::FromRawFd;
        use std::os::unix::ffi::OsStrExt;

        let watch_dir = target_dir(bus_dir);
        let watch_ino = Self::dir_ino(watch_dir);
        let dead = Self {
            inotify_fd: None,
            keep,
            filtering: false,
            watch_ino: None,
            watch_dead: true,
        };
        // SAFETY: Linux inotify_init1 with valid flags.
        let ifd = unsafe { libc::inotify_init1(libc::IN_NONBLOCK | libc::IN_CLOEXEC) };
        if ifd < 0 {
            return dead;
        }
        // SAFETY: fresh fd from inotify_init1.
        let inotify_fd = unsafe { OwnedFd::from_raw_fd(ifd) };
        let Ok(cpath) = CString::new(watch_dir.as_os_str().as_bytes()) else {
            return dead;
        };
        let changes = if keep.is_some() {
            libc::IN_DELETE | libc::IN_MOVED_FROM
        } else {
            libc::IN_MODIFY
        };
        // SAFETY: valid open inotify fd and NUL-terminated path.
        let wd = unsafe {
            libc::inotify_add_watch(
                inotify_fd.as_raw_fd(),
                cpath.as_ptr(),
                libc::IN_CREATE
                    | libc::IN_MOVED_TO
                    | libc::IN_ATTRIB
                    | changes
                    | libc::IN_DELETE_SELF
                    | libc::IN_MOVE_SELF,
            )
        };
        if wd < 0 {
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

    /// Re-opens the watch if `bus_dir` appeared, moved, or the previous watch
    /// died. Returns `true` when the watch transitioned to a newly armed
    /// descriptor or a different directory inode (so callers should re-check
    /// state created before the new watch was armed instead of parking).
    pub(crate) fn refresh(&mut self, bus_dir: &Path) -> bool {
        let cur_ino = Self::dir_ino(target_dir(bus_dir));
        if self.inotify_fd.is_none() || self.watch_dead || self.watch_ino != cur_ino {
            let prev_ino = self.watch_ino;
            let was_armed = self.inotify_fd.is_some() && !self.watch_dead;
            *self = Self::open_with(bus_dir, self.keep);
            let now_armed = self.inotify_fd.is_some() && !self.watch_dead;
            return now_armed && (!was_armed || self.watch_ino != prev_ino);
        }
        false
    }

    pub(crate) fn raw_fd(&self) -> Option<RawFd> {
        self.inotify_fd.as_ref().map(AsRawFd::as_raw_fd)
    }

    pub(crate) fn drain_events(&mut self, revents: libc::c_short) {
        self.drain_relevant(revents);
    }

    /// Drains queued events, returning whether one is worth waking for.
    pub(crate) fn drain_relevant(&mut self, revents: libc::c_short) -> bool {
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
        let (dead, relevant) = drain_inotify_events(inotify_fd.as_raw_fd(), keep);
        self.watch_dead |= dead;
        relevant
    }

    pub(crate) fn wait_or_wake(&mut self, wake_fd: RawFd, stop: &AtomicBool) {
        self.wait_or_wake_inner(wake_fd, stop, true);
    }

    /// Like [`Self::wait_or_wake`], but leaves `wake_fd` unread so callers
    /// using a self-pipe as their single source of signal truth consume the
    /// queued signal bytes themselves.
    pub(crate) fn wait_or_wake_nodrain(&mut self, wake_fd: RawFd, stop: &AtomicBool) {
        self.wait_or_wake_inner(wake_fd, stop, false);
    }

    fn wait_or_wake_inner(&mut self, wake_fd: RawFd, stop: &AtomicBool, drain_wake: bool) {
        if stop.load(Ordering::SeqCst) {
            return;
        }
        let Some(inotify_fd) = self.inotify_fd.as_ref().map(AsRawFd::as_raw_fd) else {
            if drain_wake {
                poll_single_wake(wake_fd);
            } else {
                poll_single_wake_nodrain(wake_fd);
            }
            return;
        };
        // Events `open_entries`' filter rejects are drained and waited past.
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

#[cfg(target_os = "macos")]
pub(crate) struct BusDirWatcher {
    _dir_fd: Option<OwnedFd>,
    kq_fd: Option<OwnedFd>,
    pub(crate) watch_ino: Option<(u64, u64)>,
    pub(crate) watch_dead: bool,
}

#[cfg(target_os = "macos")]
impl BusDirWatcher {
    /// [`Self::open`]: a directory's kqueue `NOTE_WRITE` fires only when its
    /// entries change, and carries no names to filter.
    pub(crate) fn open_entries(dir: &Path, _keep: fn(&[u8]) -> bool) -> Self {
        Self::open(dir)
    }

    pub(crate) fn dir_ino(path: &Path) -> Option<(u64, u64)> {
        let md = std::fs::metadata(path).ok()?;
        Some((md.dev(), md.ino()))
    }

    pub(crate) fn open(bus_dir: &Path) -> Self {
        use std::ffi::CString;
        use std::os::fd::FromRawFd;
        use std::os::unix::ffi::OsStrExt;

        let watch_dir = target_dir(bus_dir);
        let watch_ino = Self::dir_ino(watch_dir);
        let Ok(cpath) = CString::new(watch_dir.as_os_str().as_bytes()) else {
            return Self {
                _dir_fd: None,
                kq_fd: None,
                watch_ino: None,
                watch_dead: true,
            };
        };
        // SAFETY: open directory with O_EVTONLY|O_CLOEXEC on macOS.
        let dfd = unsafe {
            libc::open(
                cpath.as_ptr(),
                libc::O_RDONLY | libc::O_EVTONLY | libc::O_CLOEXEC,
            )
        };
        if dfd < 0 {
            return Self {
                _dir_fd: None,
                kq_fd: None,
                watch_ino: None,
                watch_dead: true,
            };
        }
        let dir_fd = unsafe { OwnedFd::from_raw_fd(dfd) };
        let kq = unsafe { libc::kqueue() };
        if kq < 0 {
            return Self {
                _dir_fd: None,
                kq_fd: None,
                watch_ino: None,
                watch_dead: true,
            };
        }
        let kq_fd = unsafe { OwnedFd::from_raw_fd(kq) };
        let flags = unsafe { libc::fcntl(kq_fd.as_raw_fd(), libc::F_GETFD) };
        if flags >= 0 {
            let _ =
                unsafe { libc::fcntl(kq_fd.as_raw_fd(), libc::F_SETFD, flags | libc::FD_CLOEXEC) };
        }
        let kev = libc::kevent {
            ident: dir_fd.as_raw_fd() as usize,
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
        let rc = unsafe {
            libc::kevent(
                kq_fd.as_raw_fd(),
                &kev,
                1,
                std::ptr::null_mut(),
                0,
                std::ptr::null(),
            )
        };
        if rc < 0 {
            return Self {
                _dir_fd: None,
                kq_fd: None,
                watch_ino: None,
                watch_dead: true,
            };
        }
        Self {
            _dir_fd: Some(dir_fd),
            kq_fd: Some(kq_fd),
            watch_ino,
            watch_dead: false,
        }
    }

    pub(crate) fn refresh(&mut self, bus_dir: &Path) -> bool {
        let cur_ino = Self::dir_ino(target_dir(bus_dir));
        if self.kq_fd.is_none() || self.watch_dead || self.watch_ino != cur_ino {
            let prev_ino = self.watch_ino;
            let was_armed = self.kq_fd.is_some() && !self.watch_dead;
            *self = Self::open(bus_dir);
            let now_armed = self.kq_fd.is_some() && !self.watch_dead;
            return now_armed && (!was_armed || self.watch_ino != prev_ino);
        }
        false
    }

    pub(crate) fn raw_fd(&self) -> Option<RawFd> {
        self.kq_fd.as_ref().map(AsRawFd::as_raw_fd)
    }

    pub(crate) fn drain_events(&mut self, revents: libc::c_short) {
        if revents == 0 {
            return;
        }
        if (revents & (libc::POLLERR | libc::POLLHUP | libc::POLLNVAL)) != 0 {
            self.watch_dead = true;
            return;
        }
        let Some(kq_fd) = self.kq_fd.as_ref() else {
            return;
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
        let rc = unsafe { libc::kevent(kq_fd.as_raw_fd(), std::ptr::null(), 0, &mut ev, 1, &zero) };
        if rc < 0
            || (rc > 0
                && (ev.fflags & (libc::NOTE_DELETE | libc::NOTE_RENAME | libc::NOTE_REVOKE)) != 0)
        {
            self.watch_dead = true;
        }
    }

    pub(crate) fn wait_or_wake(&mut self, wake_fd: RawFd, stop: &AtomicBool) {
        self.wait_or_wake_inner(wake_fd, stop, true);
    }

    pub(crate) fn wait_or_wake_nodrain(&mut self, wake_fd: RawFd, stop: &AtomicBool) {
        self.wait_or_wake_inner(wake_fd, stop, false);
    }

    fn wait_or_wake_inner(&mut self, wake_fd: RawFd, stop: &AtomicBool, drain_wake: bool) {
        if stop.load(Ordering::SeqCst) {
            return;
        }
        let Some(kq_fd) = self.kq_fd.as_ref() else {
            if drain_wake {
                poll_single_wake(wake_fd);
            } else {
                poll_single_wake_nodrain(wake_fd);
            }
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
        let _ = unsafe { libc::poll(fds.as_mut_ptr(), fds.len() as libc::nfds_t, -1) };
        if fds[0].revents != 0 {
            self.drain_events(fds[0].revents);
        }
        if drain_wake && fds[1].revents != 0 {
            drain_fd(wake_fd);
        }
    }
}

#[cfg(not(any(target_os = "linux", target_os = "macos")))]
pub(crate) struct BusDirWatcher;

#[cfg(not(any(target_os = "linux", target_os = "macos")))]
impl BusDirWatcher {
    pub(crate) fn open(_bus_dir: &Path) -> Self {
        Self
    }
    pub(crate) fn open_entries(_dir: &Path, _keep: fn(&[u8]) -> bool) -> Self {
        Self
    }
    pub(crate) fn refresh(&mut self, _bus_dir: &Path) -> bool {
        false
    }
    pub(crate) fn raw_fd(&self) -> Option<RawFd> {
        None
    }
    pub(crate) fn drain_events(&mut self, _revents: libc::c_short) {}
    pub(crate) fn wait_or_wake(&mut self, wake_fd: RawFd, stop: &AtomicBool) {
        if stop.load(Ordering::SeqCst) {
            return;
        }
        poll_single_wake(wake_fd);
    }
    pub(crate) fn wait_or_wake_nodrain(&mut self, wake_fd: RawFd, stop: &AtomicBool) {
        if stop.load(Ordering::SeqCst) {
            return;
        }
        poll_single_wake_nodrain(wake_fd);
    }
}
