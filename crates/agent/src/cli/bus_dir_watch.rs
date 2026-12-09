//! Shared bus-directory watcher (`inotify` on Linux, `kqueue` on macOS) and
//! local Unix-socket bind / flock helpers reused by `bus_stream.rs` and
//! `screen_mux.rs` (kept in its own module so Stage 4 can delete `screen_mux.rs`
//! and `screen.rs` cleanly).

use std::io;
use std::os::fd::{AsRawFd, OwnedFd, RawFd};
use std::os::unix::fs::{FileTypeExt, MetadataExt, OpenOptionsExt, PermissionsExt};
use std::os::unix::net::{UnixListener, UnixStream};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};

/// OS `sockaddr_un.sun_path` limit (excluding the trailing NUL byte):
/// 107 bytes on Linux, 103 bytes on macOS.
pub(crate) fn max_socket_path_len() -> usize {
    // SAFETY: zeroed sockaddr_un is only inspected for its fixed-size `sun_path` array length.
    let un: libc::sockaddr_un = unsafe { std::mem::zeroed() };
    un.sun_path.len().saturating_sub(1)
}

/// Checks up front that Unix socket `path` fits within `sockaddr_un.sun_path`
/// so callers get a clear error instead of an opaque OS bind failure.
pub(crate) fn check_socket_path_len(path: &Path) -> anyhow::Result<()> {
    use std::os::unix::ffi::OsStrExt;
    let len = path.as_os_str().as_bytes().len();
    let max = max_socket_path_len();
    if len > max {
        anyhow::bail!(
            "socket path {} is {len} bytes, over this OS's {max}-byte Unix socket limit (use a shorter path or data dir)",
            path.display()
        );
    }
    Ok(())
}

/// Guard that removes a bound Unix socket on drop only if it is still the exact
/// socket (`dev`, `ino`) we created.
pub(crate) struct SocketFile {
    path: PathBuf,
    dev: u64,
    ino: u64,
}

impl SocketFile {
    fn ours(&self) -> bool {
        std::fs::symlink_metadata(&self.path)
            .is_ok_and(|m| m.file_type().is_socket() && m.dev() == self.dev && m.ino() == self.ino)
    }
}

impl Drop for SocketFile {
    fn drop(&mut self) {
        if self.ours() {
            let _ = std::fs::remove_file(&self.path);
        }
    }
}

/// Binds `path` for serving: in a directory of ours that group and others
/// cannot reach (0700 + owner UID), in place of a stale socket nothing listens
/// on, mode 0600. The file is removed when the returned [`SocketFile`] drops.
pub(crate) fn bind_socket_labeled(
    path: &Path,
    what: &str,
) -> anyhow::Result<(UnixListener, SocketFile)> {
    check_socket_path_len(path)?;
    let dir = match path.parent() {
        Some(d) if !d.as_os_str().is_empty() => d.to_path_buf(),
        _ => PathBuf::from("."),
    };
    agent_termd::check_socket_dir(&dir).map_err(|e| {
        anyhow::anyhow!(
            "refusing to serve {what} in {}: {e:#} (make it a directory of yours with mode 0700)",
            dir.display()
        )
    })?;
    match std::fs::symlink_metadata(path) {
        Ok(m) if m.file_type().is_socket() => match UnixStream::connect(path) {
            Ok(_) => anyhow::bail!("something already serves on {}", path.display()),
            // Nothing listens: a socket left behind.
            Err(e) if e.kind() == io::ErrorKind::ConnectionRefused => {
                std::fs::remove_file(path).map_err(|e| {
                    anyhow::anyhow!("removing stale socket {}: {e}", path.display())
                })?;
            }
            Err(e) if e.kind() == io::ErrorKind::NotFound => {}
            Err(e) => anyhow::bail!(
                "{} is a socket that may be in use (connecting to it: {e}): remove it, or serve on another path",
                path.display()
            ),
        },
        Ok(_) => anyhow::bail!("{} exists and isn't a socket", path.display()),
        Err(e) if e.kind() == io::ErrorKind::NotFound => {}
        Err(e) => anyhow::bail!("{}: {e}", path.display()),
    }
    let listener = UnixListener::bind(path)
        .map_err(|e| anyhow::anyhow!("listening on {}: {e}", path.display()))?;
    let m =
        std::fs::symlink_metadata(path).map_err(|e| anyhow::anyhow!("{}: {e}", path.display()))?;
    let file = SocketFile {
        path: path.to_path_buf(),
        dev: m.dev(),
        ino: m.ino(),
    };
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600))
        .map_err(|e| anyhow::anyhow!("{}: {e}", path.display()))?;
    Ok((listener, file))
}

pub(crate) fn open_lock_file(lock_path: &Path) -> anyhow::Result<std::fs::File> {
    std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .mode(0o600)
        .open(lock_path)
        .map_err(|e| anyhow::anyhow!("opening {}: {e}", lock_path.display()))
}

pub(crate) enum LockAttempt {
    Acquired(std::fs::File),
    Contended(std::fs::File),
}

pub(crate) fn try_flock_nonblocking(file: std::fs::File) -> anyhow::Result<LockAttempt> {
    // SAFETY: exclusive non-blocking flock on an owned open file descriptor.
    let rc = unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) };
    if rc == 0 {
        return Ok(LockAttempt::Acquired(file));
    }
    let err = io::Error::last_os_error();
    if err.kind() == io::ErrorKind::WouldBlock {
        return Ok(LockAttempt::Contended(file));
    }
    Err(anyhow::anyhow!("locking socket lock file: {err}"))
}

pub(crate) fn flock_blocking(file: &std::fs::File) -> io::Result<()> {
    loop {
        // SAFETY: exclusive blocking flock on an owned open file descriptor.
        let rc = unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX) };
        if rc == 0 {
            return Ok(());
        }
        let err = io::Error::last_os_error();
        if err.kind() == io::ErrorKind::Interrupted {
            continue;
        }
        return Err(err);
    }
}

pub(crate) fn drain_fd(fd: RawFd) {
    let mut buf = [0u8; 64];
    loop {
        // SAFETY: non-blocking drain of an owned wake pipe fd.
        let n = unsafe { libc::read(fd, buf.as_mut_ptr().cast(), buf.len()) };
        if n <= 0 {
            break;
        }
    }
}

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

/// Drains all queued events from a non-blocking Linux inotify fd and returns
/// `true` if the watch was invalidated (`IN_IGNORED`, `IN_DELETE_SELF`,
/// `IN_MOVE_SELF`, or `IN_Q_OVERFLOW`, which can drop a queued `IN_IGNORED`)
/// or the fd returned an unexpected error.
#[cfg(target_os = "linux")]
fn drain_inotify_events(fd: RawFd) -> bool {
    const WATCH_DEAD_MASK: u32 =
        libc::IN_IGNORED | libc::IN_DELETE_SELF | libc::IN_MOVE_SELF | libc::IN_Q_OVERFLOW;
    let mut buf = [0u8; 4096];
    let hdr_size = std::mem::size_of::<libc::inotify_event>();
    let mut watch_dead = false;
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
            off += step;
        }
    }
    watch_dead
}

/// Persistent filesystem watcher on `bus_dir` (or its parent until `bus_dir`
/// exists), kept open across failed connect attempts so an event (e.g.
/// `bus.sock` created or renamed back) arriving during a failed connect is
/// already queued when `wait_or_wake` enters `poll()`.
#[cfg(target_os = "linux")]
pub(crate) struct BusDirWatcher {
    inotify_fd: Option<OwnedFd>,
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

    fn target_dir(bus_dir: &Path) -> &Path {
        if bus_dir.is_dir() {
            bus_dir
        } else {
            bus_dir.parent().unwrap_or_else(|| Path::new("/"))
        }
    }

    pub(crate) fn open(bus_dir: &Path) -> Self {
        use std::ffi::CString;
        use std::os::fd::FromRawFd;
        use std::os::unix::ffi::OsStrExt;

        let watch_dir = Self::target_dir(bus_dir);
        let watch_ino = Self::dir_ino(watch_dir);
        // SAFETY: Linux inotify_init1 with valid flags.
        let ifd = unsafe { libc::inotify_init1(libc::IN_NONBLOCK | libc::IN_CLOEXEC) };
        if ifd < 0 {
            return Self {
                inotify_fd: None,
                watch_ino: None,
                watch_dead: true,
            };
        }
        // SAFETY: fresh fd from inotify_init1.
        let inotify_fd = unsafe { OwnedFd::from_raw_fd(ifd) };
        let Ok(cpath) = CString::new(watch_dir.as_os_str().as_bytes()) else {
            return Self {
                inotify_fd: None,
                watch_ino: None,
                watch_dead: true,
            };
        };
        // SAFETY: valid open inotify fd and NUL-terminated path.
        let wd = unsafe {
            libc::inotify_add_watch(
                inotify_fd.as_raw_fd(),
                cpath.as_ptr(),
                libc::IN_CREATE
                    | libc::IN_MOVED_TO
                    | libc::IN_ATTRIB
                    | libc::IN_MODIFY
                    | libc::IN_DELETE_SELF
                    | libc::IN_MOVE_SELF,
            )
        };
        if wd < 0 {
            return Self {
                inotify_fd: None,
                watch_ino: None,
                watch_dead: true,
            };
        }
        Self {
            inotify_fd: Some(inotify_fd),
            watch_ino,
            watch_dead: false,
        }
    }

    pub(crate) fn refresh(&mut self, bus_dir: &Path) {
        let cur_ino = Self::dir_ino(Self::target_dir(bus_dir));
        if self.inotify_fd.is_none() || self.watch_dead || self.watch_ino != cur_ino {
            *self = Self::open(bus_dir);
        }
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
        let Some(inotify_fd) = self.inotify_fd.as_ref() else {
            if drain_wake {
                poll_single_wake(wake_fd);
            } else {
                poll_single_wake_nodrain(wake_fd);
            }
            return;
        };
        let mut fds = [
            libc::pollfd {
                fd: inotify_fd.as_raw_fd(),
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
        if fds[0].revents != 0
            && ((fds[0].revents & (libc::POLLERR | libc::POLLHUP | libc::POLLNVAL)) != 0
                || drain_inotify_events(inotify_fd.as_raw_fd()))
        {
            self.watch_dead = true;
        }
        if drain_wake && fds[1].revents != 0 {
            drain_fd(wake_fd);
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
    pub(crate) fn dir_ino(path: &Path) -> Option<(u64, u64)> {
        let md = std::fs::metadata(path).ok()?;
        Some((md.dev(), md.ino()))
    }

    fn target_dir(bus_dir: &Path) -> &Path {
        if bus_dir.is_dir() {
            bus_dir
        } else {
            bus_dir.parent().unwrap_or_else(|| Path::new("/"))
        }
    }

    pub(crate) fn open(bus_dir: &Path) -> Self {
        use std::ffi::CString;
        use std::os::fd::FromRawFd;
        use std::os::unix::ffi::OsStrExt;

        let watch_dir = Self::target_dir(bus_dir);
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

    pub(crate) fn refresh(&mut self, bus_dir: &Path) {
        let cur_ino = Self::dir_ino(Self::target_dir(bus_dir));
        if self.kq_fd.is_none() || self.watch_dead || self.watch_ino != cur_ino {
            *self = Self::open(bus_dir);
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
            let rc =
                unsafe { libc::kevent(kq_fd.as_raw_fd(), std::ptr::null(), 0, &mut ev, 1, &zero) };
            if rc < 0
                || (rc > 0
                    && (ev.fflags & (libc::NOTE_DELETE | libc::NOTE_RENAME | libc::NOTE_REVOKE))
                        != 0)
            {
                self.watch_dead = true;
            }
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
    pub(crate) fn refresh(&mut self, _bus_dir: &Path) {}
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
