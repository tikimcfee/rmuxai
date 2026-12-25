//! Async-signal-safe stop self-pipe, errno save/restore, non-blocking pipe
//! creation, and [`BusStop`] event-driven stop handle for [`super::serve_bus`].

use std::os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd};
use std::os::unix::net::UnixStream;
use std::sync::atomic::{AtomicBool, AtomicI32, Ordering};
use std::sync::{Mutex, OnceLock};
use std::time::{Duration, Instant};

/// Process-wide non-blocking self-pipe used by [`on_stop_signal`] so `SIGINT`
/// and `SIGTERM` wake `serve_bus`'s `poll(2)` immediately without polling.
/// Kept open for process lifetime so the signal handler can never race `close`
/// or raise `SIGPIPE`.
struct SignalPipe {
    rd: OwnedFd,
    wr: OwnedFd,
}

static SIGNAL_PIPE: OnceLock<SignalPipe> = OnceLock::new();

/// Set when SIGINT or SIGTERM arrives: bus run stops.
static STOP_SIGNALED: AtomicBool = AtomicBool::new(false);

/// Write end of [`SIGNAL_PIPE`], published once the pipe is initialized.
static STOP_SIGNAL_WR: AtomicI32 = AtomicI32::new(-1);

#[cfg(target_os = "linux")]
unsafe fn errno_ptr() -> *mut libc::c_int {
    // SAFETY: `__errno_location` returns the calling thread's errno slot and is
    // async-signal-safe on Linux (glibc and musl).
    unsafe { libc::__errno_location() }
}

#[cfg(target_os = "macos")]
unsafe fn errno_ptr() -> *mut libc::c_int {
    // SAFETY: `__error` returns the calling thread's errno slot and is
    // async-signal-safe on macOS.
    unsafe { libc::__error() }
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
pub(in crate::cli) fn save_errno() -> libc::c_int {
    // SAFETY: reading this thread's errno is async-signal-safe.
    unsafe { *errno_ptr() }
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
pub(in crate::cli) fn restore_errno(saved: libc::c_int) {
    // SAFETY: restoring this thread's errno is async-signal-safe.
    unsafe {
        *errno_ptr() = saved;
    }
}

#[cfg(not(any(target_os = "linux", target_os = "macos")))]
pub(in crate::cli) fn save_errno() -> libc::c_int {
    0
}

#[cfg(not(any(target_os = "linux", target_os = "macos")))]
pub(in crate::cli) fn restore_errno(_saved: libc::c_int) {}

pub(super) fn write_stop_signal_byte(fd: RawFd) {
    let saved = save_errno();
    if fd >= 0 {
        let byte = [1u8];
        // SAFETY: `write(2)` is POSIX async-signal-safe; `fd` is non-blocking
        // and held open for the lifetime of the process by `SIGNAL_PIPE`.
        unsafe {
            let _ = libc::write(fd, byte.as_ptr().cast::<libc::c_void>(), 1);
        }
    }
    restore_errno(saved);
}

extern "C" fn on_stop_signal(_sig: libc::c_int) {
    let saved = save_errno();
    STOP_SIGNALED.store(true, Ordering::SeqCst);
    write_stop_signal_byte(STOP_SIGNAL_WR.load(Ordering::Acquire));
    restore_errno(saved);
}

/// Makes SIGINT and SIGTERM set STOP_SIGNALED and write to the self-pipe
/// instead of killing the process (Go: signal.NotifyContext(ctx, os.Interrupt,
/// syscall.SIGTERM)).
fn notify_stop_signals() {
    // SAFETY: installing a handler that only stores to an atomic and writes
    // one byte to a process-lifetime non-blocking pipe.
    unsafe {
        let mut sa: libc::sigaction = std::mem::zeroed();
        sa.sa_sigaction = on_stop_signal as *const () as libc::sighandler_t;
        libc::sigemptyset(&mut sa.sa_mask);
        libc::sigaction(libc::SIGINT, &sa, std::ptr::null_mut());
        libc::sigaction(libc::SIGTERM, &sa, std::ptr::null_mut());
    }
}

pub(super) fn make_nonblocking_pipe() -> std::io::Result<(OwnedFd, OwnedFd)> {
    let mut fds = [0 as libc::c_int; 2];
    #[cfg(target_os = "linux")]
    {
        // SAFETY: `pipe2` initializes both descriptors on success.
        if unsafe { libc::pipe2(fds.as_mut_ptr(), libc::O_CLOEXEC | libc::O_NONBLOCK) } < 0 {
            return Err(std::io::Error::last_os_error());
        }
        // SAFETY: both descriptors are freshly created and owned.
        Ok(unsafe { (OwnedFd::from_raw_fd(fds[0]), OwnedFd::from_raw_fd(fds[1])) })
    }
    #[cfg(not(target_os = "linux"))]
    {
        // SAFETY: `pipe` initializes both descriptors on success.
        if unsafe { libc::pipe(fds.as_mut_ptr()) } < 0 {
            return Err(std::io::Error::last_os_error());
        }
        // SAFETY: both descriptors are freshly created and owned.
        let rd = unsafe { OwnedFd::from_raw_fd(fds[0]) };
        let wr = unsafe { OwnedFd::from_raw_fd(fds[1]) };
        for fd in [rd.as_raw_fd(), wr.as_raw_fd()] {
            // SAFETY: setting FD_CLOEXEC and O_NONBLOCK on descriptors we own.
            unsafe {
                if libc::fcntl(fd, libc::F_SETFD, libc::FD_CLOEXEC) < 0 {
                    return Err(std::io::Error::last_os_error());
                }
                let flags = libc::fcntl(fd, libc::F_GETFL);
                if flags < 0 || libc::fcntl(fd, libc::F_SETFL, flags | libc::O_NONBLOCK) < 0 {
                    return Err(std::io::Error::last_os_error());
                }
            }
        }
        Ok((rd, wr))
    }
}

/// Event-driven stop handle for [`super::serve_bus`]: wakes `poll(2)` immediately on
/// `SIGINT`/`SIGTERM` ([`BusStop::for_signals`]) or programmatic cancellation
/// ([`BusStop::new`] + [`BusStop::stop`]), with zero idle polling.
pub struct BusStop {
    kind: BusStopKind,
}

enum BusStopKind {
    Signals {
        rd: RawFd,
    },
    Manual {
        stopped: AtomicBool,
        rx: UnixStream,
        tx: Mutex<Option<UnixStream>>,
    },
}

impl BusStop {
    /// Creates a manual stop handle for tests; calling [`BusStop::stop`] wakes
    /// [`super::serve_bus`] immediately.
    pub fn new() -> anyhow::Result<Self> {
        let (rx, tx) = UnixStream::pair()?;
        rx.set_nonblocking(true)?;
        tx.set_nonblocking(true)?;
        Ok(Self {
            kind: BusStopKind::Manual {
                stopped: AtomicBool::new(false),
                rx,
                tx: Mutex::new(Some(tx)),
            },
        })
    }

    /// Installs `SIGINT`/`SIGTERM` handlers backed by a process-wide
    /// async-signal-safe self-pipe and returns a stop handle watching it.
    pub fn for_signals() -> anyhow::Result<Self> {
        let pipe = match SIGNAL_PIPE.get() {
            Some(p) => p,
            None => {
                let (rd, wr) = make_nonblocking_pipe()?;
                let _ = SIGNAL_PIPE.set(SignalPipe { rd, wr });
                SIGNAL_PIPE.get().expect("SIGNAL_PIPE just initialized")
            }
        };
        STOP_SIGNAL_WR.store(pipe.wr.as_raw_fd(), Ordering::Release);
        notify_stop_signals();
        Ok(Self {
            kind: BusStopKind::Signals {
                rd: pipe.rd.as_raw_fd(),
            },
        })
    }

    pub fn is_stopped(&self) -> bool {
        match &self.kind {
            BusStopKind::Signals { .. } => STOP_SIGNALED.load(Ordering::SeqCst),
            BusStopKind::Manual { stopped, .. } => stopped.load(Ordering::SeqCst),
        }
    }

    /// Triggers a manual stop handle (idempotent, never raises `SIGPIPE`).
    pub fn stop(&self) {
        if let BusStopKind::Manual { stopped, tx, .. } = &self.kind {
            stopped.store(true, Ordering::SeqCst);
            // Closing the peer socket makes `rx` immediately readable (EOF/POLLHUP).
            tx.lock().unwrap().take();
        }
    }

    fn poll_fd(&self) -> RawFd {
        match &self.kind {
            BusStopKind::Signals { rd } => *rd,
            BusStopKind::Manual { rx, .. } => rx.as_raw_fd(),
        }
    }

    fn drain(&self) {
        if let BusStopKind::Signals { rd } = &self.kind {
            let mut buf = [0u8; 64];
            // SAFETY: `rd` is a non-blocking pipe owned by `SIGNAL_PIPE`.
            while unsafe { libc::read(*rd, buf.as_mut_ptr().cast(), buf.len()) } > 0 {}
        }
    }
}

pub(super) fn wait_stop_or_exit(stop: &BusStop, exit_fd: RawFd) {
    let mut fds = [
        libc::pollfd {
            fd: stop.poll_fd(),
            events: libc::POLLIN,
            revents: 0,
        },
        libc::pollfd {
            fd: exit_fd,
            events: libc::POLLIN,
            revents: 0,
        },
    ];
    // SAFETY: `fds` references valid open descriptors owned by `stop` and caller.
    let rc = unsafe { libc::poll(fds.as_mut_ptr(), fds.len() as libc::nfds_t, -1) };
    if rc > 0 && fds[0].revents != 0 {
        stop.drain();
    }
}

pub(super) fn wait_stop_bounded(stop: &BusStop, max_wait: Duration) {
    let deadline = Instant::now() + max_wait;
    while !stop.is_stopped() {
        let left = deadline.saturating_duration_since(Instant::now());
        if left.is_zero() {
            return;
        }
        let mut pfd = libc::pollfd {
            fd: stop.poll_fd(),
            events: libc::POLLIN,
            revents: 0,
        };
        let ms = libc::c_int::try_from(left.as_millis().max(1)).unwrap_or(libc::c_int::MAX);
        // SAFETY: `pfd` references `stop`'s open descriptor.
        let rc = unsafe { libc::poll(&mut pfd, 1, ms) };
        if rc > 0 {
            stop.drain();
            return;
        }
        if rc == 0 {
            return;
        }
        if std::io::Error::last_os_error().raw_os_error() != Some(libc::EINTR) {
            return;
        }
    }
}
