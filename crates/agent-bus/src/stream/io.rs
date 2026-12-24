//! Low-level non-blocking OS socket/pipe helpers, self-pipe wakeups, abort handles,
//! and portable `poll(2)` / `kqueue(2)` waiters (Linux + macOS, zero `SIGPIPE`).

use std::io;
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd};
use std::os::unix::net::UnixStream;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use crate::runtime::{CancelFn, Context};

fn nonblocking_pipe() -> io::Result<(OwnedFd, OwnedFd)> {
    let mut fds = [0 as libc::c_int; 2];
    // SAFETY: `fds` is a valid 2-int array.
    if unsafe { libc::pipe(fds.as_mut_ptr()) } != 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: both descriptors were freshly allocated by `pipe`.
    let rd = unsafe { OwnedFd::from_raw_fd(fds[0]) };
    let wr = unsafe { OwnedFd::from_raw_fd(fds[1]) };
    for fd in [rd.as_raw_fd(), wr.as_raw_fd()] {
        // SAFETY: `fd` is owned and open.
        let fl = unsafe { libc::fcntl(fd, libc::F_GETFL) };
        if fl < 0 {
            return Err(io::Error::last_os_error());
        }
        if unsafe { libc::fcntl(fd, libc::F_SETFL, fl | libc::O_NONBLOCK) } < 0 {
            return Err(io::Error::last_os_error());
        }
        let fd_fl = unsafe { libc::fcntl(fd, libc::F_GETFD) };
        if fd_fl < 0 {
            return Err(io::Error::last_os_error());
        }
        if unsafe { libc::fcntl(fd, libc::F_SETFD, fd_fl | libc::FD_CLOEXEC) } < 0 {
            return Err(io::Error::last_os_error());
        }
    }
    Ok((rd, wr))
}

fn drain_pipe(fd: libc::c_int) {
    let mut buf = [0u8; 64];
    loop {
        // SAFETY: reading from an open non-blocking pipe fd into a stack buffer.
        let n = unsafe { libc::read(fd, buf.as_mut_ptr().cast(), buf.len()) };
        if n <= 0 {
            break;
        }
    }
}

/// Configures `sock` non-blocking and installs `SO_NOSIGPIPE` on macOS.
/// Returns `Ok(true)` if macOS reports the peer already closed (`EINVAL` /
/// `ENOTCONN` / `EPIPE` on `setsockopt(SO_NOSIGPIPE)`), so the pump latches
/// `local_wr_shutdown` and `local_peer_closed` (avoiding `send()`/`SIGPIPE`)
/// while still draining any unread final bytes to EOF + `FIN`.
pub(super) fn configure_local_socket(sock: &UnixStream) -> io::Result<bool> {
    sock.set_nonblocking(true)?;
    #[cfg(target_os = "macos")]
    {
        let on: libc::c_int = 1;
        // SAFETY: valid sockopt on owned UnixStream fd.
        let rc = unsafe {
            libc::setsockopt(
                sock.as_raw_fd(),
                libc::SOL_SOCKET,
                libc::SO_NOSIGPIPE,
                (&raw const on).cast(),
                std::mem::size_of::<libc::c_int>() as libc::socklen_t,
            )
        };
        if rc != 0 {
            let err = io::Error::last_os_error();
            if matches!(
                err.raw_os_error(),
                Some(libc::EINVAL | libc::ENOTCONN | libc::EPIPE)
            ) {
                return Ok(true);
            }
            return Err(err);
        }
    }
    Ok(false)
}

/// Non-blocking write on a `UnixStream` without ever triggering `SIGPIPE`.
pub(super) fn send_nonblocking_nosigpipe(sock: &UnixStream, buf: &[u8]) -> io::Result<usize> {
    #[cfg(target_os = "linux")]
    let flags = libc::MSG_NOSIGNAL | libc::MSG_DONTWAIT;
    #[cfg(not(target_os = "linux"))]
    let flags = libc::MSG_DONTWAIT;
    // SAFETY: `sock` is an open connected socket fd and `buf` is valid for `buf.len()` bytes.
    let n = unsafe { libc::send(sock.as_raw_fd(), buf.as_ptr().cast(), buf.len(), flags) };
    if n < 0 {
        Err(io::Error::last_os_error())
    } else {
        Ok(n as usize)
    }
}

/// Non-blocking read on a `UnixStream`.
pub(super) fn recv_nonblocking(sock: &UnixStream, buf: &mut [u8]) -> io::Result<usize> {
    // SAFETY: `sock` is an open socket fd and `buf` is valid for `buf.len()` writable bytes.
    let n = unsafe {
        libc::recv(
            sock.as_raw_fd(),
            buf.as_mut_ptr().cast(),
            buf.len(),
            libc::MSG_DONTWAIT,
        )
    };
    if n < 0 {
        Err(io::Error::last_os_error())
    } else {
        Ok(n as usize)
    }
}

/// Returns `true` when the local Unix peer has closed its read side (`close()`,
/// `SIGKILL`, or `shutdown(SHUT_RD)`), distinguishing a full peer close from a
/// write-side half-close (`shutdown(SHUT_WR)`) on both Linux and macOS.
fn is_local_peer_write_closed(sock: &UnixStream) -> bool {
    match send_nonblocking_nosigpipe(sock, &[]) {
        Ok(_) => false,
        Err(e) => matches!(
            e.kind(),
            io::ErrorKind::BrokenPipe | io::ErrorKind::ConnectionReset
        ),
    }
}

/// Coalesced non-blocking self-pipe sender that wakes a `poll(2)` / `kqueue(2)` loop.
#[derive(Clone)]
pub(super) struct WakeSender {
    wr: Arc<OwnedFd>,
    pending: Arc<AtomicBool>,
}

impl WakeSender {
    pub(super) fn wake(&self) {
        if !self.pending.swap(true, Ordering::SeqCst) {
            let b = [1u8];
            // SAFETY: non-blocking 1-byte write to owned pipe write end.
            let _ = unsafe { libc::write(self.wr.as_raw_fd(), b.as_ptr().cast(), 1) };
        }
    }

    /// Drains the wake pipe BEFORE clearing `pending` so a concurrent `wake()`
    /// can never write a byte that gets swallowed while leaving `pending` stuck
    /// `true` (M1). Callers MUST drain their event queue AFTER calling this and
    /// re-check [`WakeSender::is_pending`] before blocking in `poll`/`kevent`.
    pub(super) fn drain_and_clear(&self, rd_fd: libc::c_int) {
        drain_pipe(rd_fd);
        self.pending.store(false, Ordering::SeqCst);
    }

    #[cfg(test)]
    pub(super) fn drain_and_clear_with_hook(&self, rd_fd: libc::c_int, between: impl FnOnce()) {
        drain_pipe(rd_fd);
        between();
        self.pending.store(false, Ordering::SeqCst);
    }

    pub(super) fn is_pending(&self) -> bool {
        self.pending.load(Ordering::SeqCst)
    }
}

pub(super) fn wake_pipe() -> io::Result<(OwnedFd, WakeSender)> {
    let (rd, wr) = nonblocking_pipe()?;
    Ok((
        rd,
        WakeSender {
            wr: Arc::new(wr),
            pending: Arc::new(AtomicBool::new(false)),
        },
    ))
}

/// Cloneable handle used by liveliness watchers and server shutdown to abort
/// an active or in-flight stream immediately.
#[derive(Clone)]
pub(super) struct StreamAbort {
    aborted: Arc<AtomicBool>,
    reason: Arc<Mutex<Option<&'static str>>>,
    cancel: CancelFn,
    wake: WakeSender,
}

impl StreamAbort {
    pub(super) fn new(parent: &Context, wake: WakeSender) -> (Self, Context) {
        let (ctx, cancel) = Context::with_cancel(parent);
        (
            Self {
                aborted: Arc::new(AtomicBool::new(false)),
                reason: Arc::new(Mutex::new(None)),
                cancel,
                wake,
            },
            ctx,
        )
    }

    pub(super) fn trigger(&self, why: &'static str) {
        {
            let mut r = self.reason.lock().unwrap_or_else(|e| e.into_inner());
            if r.is_none() {
                *r = Some(why);
            }
        }
        self.aborted.store(true, Ordering::SeqCst);
        self.cancel.cancel();
        self.wake.wake();
    }

    pub(super) fn is_aborted(&self) -> bool {
        self.aborted.load(Ordering::SeqCst)
    }

    pub(super) fn reason(&self) -> &'static str {
        self.reason
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .unwrap_or("aborted")
    }
}

/// Portable event waiter over `[local_sock, wake_rd]` (M4, M5):
/// - Never infers full close from `POLLHUP` / `EV_EOF` alone (distinguishes
///   write-side half-close `shutdown(SHUT_WR)` from full peer `close()`/`SIGKILL`).
/// - Detects full peer close even when `send_credit == 0` (backpressured).
/// - Stops watching `local_sock` once full close (`local_peer_closed`) is latched
///   so a target waiting for `WIN` to drain remaining buffered bytes never spins.
pub(super) enum LocalWakeEvent {
    Wake,
    Error,
}

#[cfg(not(target_os = "macos"))]
pub(super) struct LocalWaiter {
    muted_hup_after_wr_shutdown: bool,
}

#[cfg(not(target_os = "macos"))]
impl LocalWaiter {
    pub(super) fn open(
        _local_fd: RawFd,
        _wake_fd: RawFd,
        _peer_already_closed: bool,
    ) -> io::Result<Self> {
        Ok(Self {
            muted_hup_after_wr_shutdown: false,
        })
    }

    pub(super) fn check_peer_write_closed(&self, local_sock: &UnixStream) -> bool {
        is_local_peer_write_closed(local_sock)
    }

    pub(super) fn wait(
        &mut self,
        local_sock: &UnixStream,
        wake_fd: RawFd,
        need_read: bool,
        need_write: bool,
        local_wr_shutdown: bool,
        local_peer_closed: &mut bool,
    ) -> LocalWakeEvent {
        // M4: once full peer close is latched (or both directions are shut down
        // at zero credit after our own SHUT_WR), pass `fd: -1` so `poll(2)` does
        // not busy-spin on permanent `POLLHUP` while waiting for `WIN`.
        let mute_local = *local_peer_closed
            || (local_wr_shutdown && self.muted_hup_after_wr_shutdown && !need_read);
        let mut local_events: libc::c_short = 0;
        if need_read {
            local_events |= libc::POLLIN;
        }
        if need_write {
            local_events |= libc::POLLOUT;
        }
        let mut fds = [
            libc::pollfd {
                fd: if mute_local {
                    -1
                } else {
                    local_sock.as_raw_fd()
                },
                events: local_events,
                revents: 0,
            },
            libc::pollfd {
                fd: wake_fd,
                events: libc::POLLIN,
                revents: 0,
            },
        ];
        // SAFETY: valid 2-element pollfd array pointing at owned open fds (or -1).
        let rc = unsafe { libc::poll(fds.as_mut_ptr(), fds.len() as libc::nfds_t, -1) };
        if rc < 0 {
            if io::Error::last_os_error().kind() == io::ErrorKind::Interrupted {
                return LocalWakeEvent::Wake;
            }
            return LocalWakeEvent::Error;
        }
        if (fds[0].revents & (libc::POLLHUP | libc::POLLERR | libc::POLLNVAL)) != 0 {
            if !local_wr_shutdown {
                if self.check_peer_write_closed(local_sock) {
                    *local_peer_closed = true;
                }
            } else {
                self.muted_hup_after_wr_shutdown = true;
            }
        }
        LocalWakeEvent::Wake
    }
}

#[cfg(target_os = "macos")]
pub(super) struct LocalWaiter {
    kq: OwnedFd,
    local_fd: RawFd,
    read_enabled: bool,
    write_enabled: bool,
}

#[cfg(target_os = "macos")]
impl LocalWaiter {
    pub(super) fn open(
        local_fd: RawFd,
        wake_fd: RawFd,
        peer_already_closed: bool,
    ) -> io::Result<Self> {
        // SAFETY: creating a kqueue fd and setting FD_CLOEXEC.
        let kq_raw = unsafe { libc::kqueue() };
        if kq_raw < 0 {
            return Err(io::Error::last_os_error());
        }
        // SAFETY: freshly created owned kqueue fd.
        let kq = unsafe { OwnedFd::from_raw_fd(kq_raw) };
        unsafe {
            let flags = libc::fcntl(kq.as_raw_fd(), libc::F_GETFD);
            if flags >= 0 {
                let _ = libc::fcntl(kq.as_raw_fd(), libc::F_SETFD, flags | libc::FD_CLOEXEC);
            }
        }
        // Register `wake_rd` (level-triggered) and, when the peer is still open,
        // `local_sock` `EVFILT_READ` + `EVFILT_WRITE` with `EV_CLEAR`:
        // - Unreadable bytes at zero credit never spin while peer `close()`
        //   still fires `EV_EOF` immediately.
        // - `EVFILT_WRITE | EV_CLEAR` fires `EV_EOF` strictly on full peer
        //   close (even after an earlier `shutdown(SHUT_WR)` or at zero credit),
        //   and is disabled once we call `shutdown(SHUT_WR)` (`local_wr_shutdown`).
        let changes = [
            libc::kevent {
                ident: wake_fd as usize,
                filter: libc::EVFILT_READ,
                flags: libc::EV_ADD | libc::EV_ENABLE,
                fflags: 0,
                data: 0,
                udata: std::ptr::null_mut(),
            },
            libc::kevent {
                ident: local_fd as usize,
                filter: libc::EVFILT_READ,
                flags: libc::EV_ADD | libc::EV_ENABLE | libc::EV_CLEAR,
                fflags: 0,
                data: 0,
                udata: std::ptr::null_mut(),
            },
            libc::kevent {
                ident: local_fd as usize,
                filter: libc::EVFILT_WRITE,
                flags: libc::EV_ADD | libc::EV_ENABLE | libc::EV_CLEAR,
                fflags: 0,
                data: 0,
                udata: std::ptr::null_mut(),
            },
        ];
        let nchanges = if peer_already_closed {
            1
        } else {
            changes.len()
        };
        // SAFETY: valid kevent changelist slice on owned kqueue fd.
        let rc = unsafe {
            libc::kevent(
                kq.as_raw_fd(),
                changes.as_ptr(),
                nchanges as libc::c_int,
                std::ptr::null_mut(),
                0,
                std::ptr::null(),
            )
        };
        if rc < 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(Self {
            kq,
            local_fd,
            read_enabled: !peer_already_closed,
            write_enabled: !peer_already_closed,
        })
    }

    pub(super) fn check_peer_write_closed(&self, local_sock: &UnixStream) -> bool {
        if is_local_peer_write_closed(local_sock) {
            return true;
        }
        // Fallback probe on XNU: `EVFILT_WRITE` sets `EV_EOF` strictly when
        // `SBS_CANTSENDMORE` is set (full peer close, never `shutdown(SHUT_WR)`).
        // SAFETY: creating a scratch kqueue fd for a 0-timeout probe.
        let kq_raw = unsafe { libc::kqueue() };
        if kq_raw < 0 {
            return false;
        }
        // SAFETY: freshly created owned kqueue fd.
        let probe_kq = unsafe { OwnedFd::from_raw_fd(kq_raw) };
        let add = libc::kevent {
            ident: self.local_fd as usize,
            filter: libc::EVFILT_WRITE,
            flags: libc::EV_ADD | libc::EV_ONESHOT,
            fflags: 0,
            data: 0,
            udata: std::ptr::null_mut(),
        };
        let mut out = libc::kevent {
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
        // SAFETY: valid kevent structs on owned probe kqueue fd.
        let rc = unsafe { libc::kevent(probe_kq.as_raw_fd(), &add, 1, &mut out, 1, &zero) };
        rc > 0 && (out.flags & libc::EV_EOF) != 0
    }

    pub(super) fn wait(
        &mut self,
        local_sock: &UnixStream,
        _wake_fd: RawFd,
        _need_read: bool,
        _need_write: bool,
        local_wr_shutdown: bool,
        local_peer_closed: &mut bool,
    ) -> LocalWakeEvent {
        let mut changes = [libc::kevent {
            ident: 0,
            filter: 0,
            flags: 0,
            fflags: 0,
            data: 0,
            udata: std::ptr::null_mut(),
        }; 2];
        let mut nchanges = 0usize;

        let want_read = !*local_peer_closed;
        if want_read != self.read_enabled {
            changes[nchanges] = libc::kevent {
                ident: self.local_fd as usize,
                filter: libc::EVFILT_READ,
                flags: if want_read {
                    libc::EV_ENABLE | libc::EV_CLEAR
                } else {
                    libc::EV_DISABLE
                },
                fflags: 0,
                data: 0,
                udata: std::ptr::null_mut(),
            };
            nchanges += 1;
            self.read_enabled = want_read;
        }
        let want_write = !*local_peer_closed && !local_wr_shutdown;
        if want_write != self.write_enabled {
            changes[nchanges] = libc::kevent {
                ident: self.local_fd as usize,
                filter: libc::EVFILT_WRITE,
                flags: if want_write {
                    libc::EV_ENABLE | libc::EV_CLEAR
                } else {
                    libc::EV_DISABLE
                },
                fflags: 0,
                data: 0,
                udata: std::ptr::null_mut(),
            };
            nchanges += 1;
            self.write_enabled = want_write;
        }

        let mut events = [libc::kevent {
            ident: 0,
            filter: 0,
            flags: 0,
            fflags: 0,
            data: 0,
            udata: std::ptr::null_mut(),
        }; 4];
        // SAFETY: valid kevent changelist/eventlist on owned kqueue fd.
        let rc = unsafe {
            libc::kevent(
                self.kq.as_raw_fd(),
                if nchanges > 0 {
                    changes.as_ptr()
                } else {
                    std::ptr::null()
                },
                nchanges as libc::c_int,
                events.as_mut_ptr(),
                events.len() as libc::c_int,
                std::ptr::null(),
            )
        };
        if rc < 0 {
            if io::Error::last_os_error().kind() == io::ErrorKind::Interrupted {
                return LocalWakeEvent::Wake;
            }
            return LocalWakeEvent::Error;
        }
        if !local_wr_shutdown {
            for ev in &events[..rc as usize] {
                if ev.ident == self.local_fd as usize
                    && (ev.flags & libc::EV_EOF) != 0
                    && (ev.filter == libc::EVFILT_WRITE
                        || (ev.filter == libc::EVFILT_READ
                            && self.check_peer_write_closed(local_sock)))
                {
                    *local_peer_closed = true;
                }
            }
        }
        LocalWakeEvent::Wake
    }
}

pub(super) fn random_stream_id() -> anyhow::Result<String> {
    use std::io::Read as _;
    let mut b = [0u8; 16];
    std::fs::File::open("/dev/urandom")
        .and_then(|mut f| f.read_exact(&mut b))
        .map_err(|e| anyhow::anyhow!("reading /dev/urandom: {e}"))?;
    Ok(b.iter().map(|x| format!("{x:02x}")).collect())
}
