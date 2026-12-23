//! Non-blocking, close-on-exec POSIX self-pipe for waking `poll(2)` loops without timers.

use std::io::{self, ErrorKind};
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd};

/// A non-blocking `O_CLOEXEC` pipe pair used to wake a blocked `poll(2)` loop.
#[derive(Debug)]
pub struct SelfPipe {
    rd: OwnedFd,
    wr: OwnedFd,
}

impl SelfPipe {
    /// Creates a new non-blocking, close-on-exec pipe pair.
    pub fn new() -> io::Result<Self> {
        let mut fds = [0 as libc::c_int; 2];
        #[cfg(target_os = "linux")]
        {
            // SAFETY: `fds` is a valid 2-element `c_int` array for atomic `pipe2(2)`.
            if unsafe { libc::pipe2(fds.as_mut_ptr(), libc::O_NONBLOCK | libc::O_CLOEXEC) } != 0 {
                return Err(io::Error::last_os_error());
            }
            // SAFETY: Both descriptors are newly created and uniquely owned here.
            let (rd, wr) = unsafe { (OwnedFd::from_raw_fd(fds[0]), OwnedFd::from_raw_fd(fds[1])) };
            Ok(Self { rd, wr })
        }
        #[cfg(not(target_os = "linux"))]
        {
            // SAFETY: `fds` is a valid 2-element `c_int` array for `pipe(2)`.
            if unsafe { libc::pipe(fds.as_mut_ptr()) } != 0 {
                return Err(io::Error::last_os_error());
            }
            // SAFETY: `fds[0]` is a newly created pipe descriptor uniquely owned here.
            let rd = unsafe { OwnedFd::from_raw_fd(fds[0]) };
            // SAFETY: `fds[1]` is a newly created pipe descriptor uniquely owned here.
            let wr = unsafe { OwnedFd::from_raw_fd(fds[1]) };
            for fd in [rd.as_raw_fd(), wr.as_raw_fd()] {
                // SAFETY: `fd` is a live descriptor owned by `rd`/`wr`.
                let flags = unsafe { libc::fcntl(fd, libc::F_GETFL) };
                if flags < 0 {
                    return Err(io::Error::last_os_error());
                }
                // SAFETY: `fd` is live and `F_SETFL` sets `O_NONBLOCK`.
                if unsafe { libc::fcntl(fd, libc::F_SETFL, flags | libc::O_NONBLOCK) } < 0 {
                    return Err(io::Error::last_os_error());
                }
                // SAFETY: `fd` is live and `F_GETFD` reads descriptor flags.
                let fd_flags = unsafe { libc::fcntl(fd, libc::F_GETFD) };
                if fd_flags < 0 {
                    return Err(io::Error::last_os_error());
                }
                // SAFETY: `fd` is live and `F_SETFD` sets `FD_CLOEXEC`.
                if unsafe { libc::fcntl(fd, libc::F_SETFD, fd_flags | libc::FD_CLOEXEC) } < 0 {
                    return Err(io::Error::last_os_error());
                }
            }
            Ok(Self { rd, wr })
        }
    }

    /// Splits this self-pipe into its `(read_end, write_end)` descriptors.
    #[must_use]
    pub fn into_parts(self) -> (OwnedFd, OwnedFd) {
        (self.rd, self.wr)
    }

    /// Returns the raw file descriptor of the read end.
    #[must_use]
    pub fn read_fd(&self) -> RawFd {
        self.rd.as_raw_fd()
    }

    /// Returns the raw file descriptor of the write end.
    #[must_use]
    pub fn write_fd(&self) -> RawFd {
        self.wr.as_raw_fd()
    }

    /// Writes a single wakeup byte to the pipe (non-blocking; ignores `EAGAIN`).
    pub fn signal(&self) {
        signal_fd(self.wr.as_raw_fd());
    }

    /// Drains all queued wakeup bytes from the pipe (non-blocking).
    pub fn drain(&self) {
        drain_fd(self.rd.as_raw_fd());
    }
}

/// Writes one wakeup byte to a non-blocking pipe write descriptor (retries `EINTR`; ignores
/// `EAGAIN` because an unread byte is already buffered in the pipe).
pub fn signal_fd(fd: RawFd) {
    let byte: u8 = 1;
    loop {
        // SAFETY: `fd` is a live non-blocking pipe write descriptor and `&byte` is 1 readable byte.
        let rc = unsafe { libc::write(fd, (&raw const byte).cast::<libc::c_void>(), 1) };
        if rc < 0 && io::Error::last_os_error().kind() == ErrorKind::Interrupted {
            continue;
        }
        break;
    }
}

/// Drains all buffered bytes from a non-blocking pipe read descriptor.
pub fn drain_fd(fd: RawFd) {
    let _ = drain_fd_eof(fd);
}

/// Drains all currently buffered bytes from a non-blocking pipe read descriptor.
///
/// Returns `true` if EOF was reached (all writers closed) with no pending bytes left.
pub fn drain_fd_eof(fd: RawFd) -> bool {
    let mut buf = [0u8; 64];
    let mut read_any = false;
    loop {
        // SAFETY: `fd` is a live non-blocking pipe read descriptor and `buf` is writable.
        let n = unsafe { libc::read(fd, buf.as_mut_ptr().cast::<libc::c_void>(), buf.len()) };
        if n > 0 {
            read_any = true;
            continue;
        }
        if n == 0 {
            return !read_any;
        }
        if io::Error::last_os_error().kind() == ErrorKind::Interrupted {
            continue;
        }
        return false;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn self_pipe_signal_makes_read_end_pollable_and_drain_clears_it() {
        let pipe = SelfPipe::new().expect("SelfPipe::new");
        pipe.signal();
        let mut pfd = libc::pollfd {
            fd: pipe.read_fd(),
            events: libc::POLLIN,
            revents: 0,
        };
        // SAFETY: `pfd` references `pipe`'s live read fd.
        assert_eq!(unsafe { libc::poll(&raw mut pfd, 1, 0) }, 1);
        assert_ne!(pfd.revents & libc::POLLIN, 0);

        pipe.drain();
        pfd.revents = 0;
        // SAFETY: `pfd` references `pipe`'s live read fd.
        assert_eq!(unsafe { libc::poll(&raw mut pfd, 1, 0) }, 0);
    }

    #[test]
    fn drain_fd_eof_detects_closed_writer() {
        let (rd, wr) = SelfPipe::new().expect("SelfPipe::new").into_parts();
        assert!(!drain_fd_eof(rd.as_raw_fd()));
        drop(wr);
        assert!(drain_fd_eof(rd.as_raw_fd()));
    }
}
