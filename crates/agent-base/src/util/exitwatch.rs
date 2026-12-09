//! Waiting for a process to exit on the kernel's exit event, with no polling:
//! a pidfd on Linux, a kqueue `EVFILT_PROC` / `NOTE_EXIT` on macOS. Works for
//! any process this user may watch, not only a child (none is reaped here).

use std::io;
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

/// A kernel watch on one process's exit. Open it while the pid is known to be
/// the process meant (a pid read earlier may since have been reused: check
/// the process again after opening, the watch then follows that one).
#[derive(Debug)]
pub struct ExitWatch {
    pid: i32,
    fd: OwnedFd,
    /// Set once the exit was seen: macOS delivers the event once
    /// (`EV_ONESHOT`), so a later wait must not wait for it again.
    exited: AtomicBool,
    /// macOS: kernel process start time captured when the kqueue watch was
    /// opened, re-checked before `kill(2)` so a recycled PID is never signalled.
    #[cfg(target_os = "macos")]
    start_time: Option<u64>,
}

impl ExitWatch {
    /// Watches pid's exit: Ok(None) if no such process runs (it has already
    /// exited), an error if the kernel can't watch it (an old kernel, or an
    /// OS without this support).
    pub fn open(pid: i32) -> io::Result<Option<ExitWatch>> {
        if pid <= 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("no process to watch: pid {pid}"),
            ));
        }
        match open_fd(pid) {
            Ok(fd) => {
                #[cfg(target_os = "macos")]
                let start_time = crate::util::proc_stat(pid).map(|(_, start)| start);
                Ok(Some(ExitWatch {
                    pid,
                    fd,
                    exited: AtomicBool::new(false),
                    #[cfg(target_os = "macos")]
                    start_time,
                }))
            }
            Err(e) if e.raw_os_error() == Some(libc::ESRCH) => Ok(None),
            Err(e) => Err(e),
        }
    }

    /// The watched process's pid.
    pub fn pid(&self) -> i32 {
        self.pid
    }

    /// Underlying pollable descriptor (`pidfd` on Linux, `kqueue` on macOS)
    /// that becomes readable once the watched process exits.
    pub fn raw_fd(&self) -> std::os::fd::RawFd {
        self.fd.as_raw_fd()
    }

    /// Waits until the process exits, at most until deadline: true once it
    /// has exited (at once, for every call after one that saw it).
    pub fn wait_until(&self, deadline: Instant) -> io::Result<bool> {
        if self.exited.load(Ordering::Acquire) {
            return Ok(true);
        }
        let exited = wait_fd(&self.fd, deadline)?;
        if exited {
            self.exited.store(true, Ordering::Release);
        }
        Ok(exited)
    }

    /// Sends `sig` to the exact watched process. Returns `Ok(true)` if the
    /// signal was delivered, or `Ok(false)` if the process had already exited
    /// (never signalling a recycled PID).
    pub fn send_signal(&self, sig: i32) -> io::Result<bool> {
        if self.exited.load(Ordering::Acquire) {
            return Ok(false);
        }
        self.send_signal_fd(sig as libc::c_int)
    }
}

/// Waits until every watched process has exited, at most timeout in all.
/// Returns the watches whose process still runs (empty: all exited).
pub fn wait_exits(watches: Vec<ExitWatch>, timeout: Duration) -> io::Result<Vec<ExitWatch>> {
    let deadline = Instant::now() + timeout;
    let mut left = Vec::new();
    for w in watches {
        // Once the deadline has passed, each remaining one is still checked
        // (a zero wait), so what's returned is what still runs.
        if !w.wait_until(deadline)? {
            left.push(w);
        }
    }
    Ok(left)
}

#[cfg(target_os = "linux")]
fn open_fd(pid: i32) -> io::Result<OwnedFd> {
    // SAFETY: pidfd_open(2) takes a pid and flags (0) and returns a new
    // close-on-exec descriptor owned by this process, or -1 on error.
    let fd = unsafe { libc::syscall(libc::SYS_pidfd_open, pid as libc::c_int, 0 as libc::c_uint) };
    if fd < 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: fd is a newly created descriptor returned by pidfd_open(2).
    Ok(unsafe { OwnedFd::from_raw_fd(fd as libc::c_int) })
}

#[cfg(target_os = "linux")]
fn wait_fd(fd: &OwnedFd, deadline: Instant) -> io::Result<bool> {
    loop {
        let left = deadline.saturating_duration_since(Instant::now());
        // Round up, so a wait of under a millisecond still waits.
        let ms = libc::c_int::try_from(left.as_micros().div_ceil(1000)).unwrap_or(libc::c_int::MAX);
        let mut pfd = libc::pollfd {
            fd: fd.as_raw_fd(),
            events: libc::POLLIN,
            revents: 0,
        };
        // SAFETY: pfd refers to the open pidfd fd for the call.
        let rc = unsafe { libc::poll(&mut pfd, 1, ms) };
        if rc < 0 {
            let err = io::Error::last_os_error();
            if err.kind() == io::ErrorKind::Interrupted {
                continue;
            }
            return Err(err);
        }
        return Ok(rc > 0);
    }
}

#[cfg(target_os = "macos")]
fn open_fd(pid: i32) -> io::Result<OwnedFd> {
    // SAFETY: kqueue() takes no arguments and returns a new fd or -1.
    let fd = unsafe { libc::kqueue() };
    if fd < 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: fd is a newly created kqueue descriptor.
    let kq = unsafe { OwnedFd::from_raw_fd(fd) };
    // SAFETY: setting FD_CLOEXEC on a descriptor this process owns.
    if unsafe { libc::fcntl(kq.as_raw_fd(), libc::F_SETFD, libc::FD_CLOEXEC) } < 0 {
        return Err(io::Error::last_os_error());
    }
    let change = libc::kevent {
        ident: pid as usize,
        filter: libc::EVFILT_PROC,
        flags: libc::EV_ADD | libc::EV_ONESHOT,
        fflags: libc::NOTE_EXIT,
        data: 0,
        udata: std::ptr::null_mut(),
    };
    let zero = libc::timespec {
        tv_sec: 0,
        tv_nsec: 0,
    };
    // SAFETY: kq is valid and change and zero are initialized stack structs.
    let rc = unsafe { libc::kevent(kq.as_raw_fd(), &change, 1, std::ptr::null_mut(), 0, &zero) };
    if rc < 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(kq)
}

#[cfg(target_os = "macos")]
fn wait_fd(kq: &OwnedFd, deadline: Instant) -> io::Result<bool> {
    loop {
        let left = deadline.saturating_duration_since(Instant::now());
        let ts = libc::timespec {
            tv_sec: left.as_secs() as libc::time_t,
            tv_nsec: left.subsec_nanos() as libc::c_long,
        };
        // SAFETY: a zeroed kevent is valid output storage for kevent(2).
        let mut ev: libc::kevent = unsafe { std::mem::zeroed() };
        // SAFETY: kq is valid and ev and ts are valid stack structs.
        let rc = unsafe { libc::kevent(kq.as_raw_fd(), std::ptr::null(), 0, &mut ev, 1, &ts) };
        if rc < 0 {
            let err = io::Error::last_os_error();
            if err.kind() == io::ErrorKind::Interrupted {
                continue;
            }
            return Err(err);
        }
        return Ok(rc > 0);
    }
}

#[cfg(not(any(target_os = "linux", target_os = "macos")))]
fn open_fd(_pid: i32) -> io::Result<OwnedFd> {
    Err(io::Error::new(
        io::ErrorKind::Unsupported,
        "waiting for a process to exit needs Linux or macOS",
    ))
}

#[cfg(not(any(target_os = "linux", target_os = "macos")))]
fn wait_fd(_fd: &OwnedFd, _deadline: Instant) -> io::Result<bool> {
    Err(io::Error::new(
        io::ErrorKind::Unsupported,
        "waiting for a process to exit needs Linux or macOS",
    ))
}

#[cfg(target_os = "linux")]
impl ExitWatch {
    fn send_signal_fd(&self, sig: libc::c_int) -> io::Result<bool> {
        // SAFETY: pidfd_send_signal(2) signals the exact process referenced by
        // `self.fd` (never a recycled PID); null siginfo + flags=0 sends `sig`.
        let rc = unsafe {
            libc::syscall(
                libc::SYS_pidfd_send_signal,
                self.fd.as_raw_fd(),
                sig,
                std::ptr::null::<libc::siginfo_t>(),
                0 as libc::c_uint,
            )
        };
        if rc < 0 {
            let err = io::Error::last_os_error();
            if err.raw_os_error() == Some(libc::ESRCH) {
                self.exited.store(true, Ordering::Release);
                return Ok(false);
            }
            return Err(err);
        }
        Ok(true)
    }
}

#[cfg(target_os = "macos")]
impl ExitWatch {
    fn send_signal_fd(&self, sig: libc::c_int) -> io::Result<bool> {
        if self.wait_until(Instant::now())? {
            return Ok(false);
        }
        let Some(expected) = self.start_time else {
            return Err(io::Error::other(format!(
                "cannot verify start time for pid {} before signalling",
                self.pid
            )));
        };
        match crate::util::proc_stat(self.pid) {
            Some((_, start)) if start == expected => {}
            _ => {
                self.exited.store(true, Ordering::Release);
                return Ok(false);
            }
        }
        // SAFETY: `self.pid` is still live with the exact kernel start time
        // recorded when the kqueue NOTE_EXIT watch was armed.
        let rc = unsafe { libc::kill(self.pid, sig) };
        if rc < 0 {
            let err = io::Error::last_os_error();
            if err.raw_os_error() == Some(libc::ESRCH) {
                self.exited.store(true, Ordering::Release);
                return Ok(false);
            }
            return Err(err);
        }
        Ok(true)
    }
}

#[cfg(not(any(target_os = "linux", target_os = "macos")))]
impl ExitWatch {
    fn send_signal_fd(&self, _sig: libc::c_int) -> io::Result<bool> {
        Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "signalling a watched process needs Linux or macOS",
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Read;
    use std::process::{Command, Stdio};

    #[test]
    fn waits_for_the_exit_event() {
        // A child that exits when its stdin closes: the exit follows an
        // event this test makes, never a sleep.
        let mut child = Command::new("cat")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        let pid = child.id() as i32;
        let w = ExitWatch::open(pid).unwrap().expect("a running child");
        assert_eq!(w.pid(), pid);
        assert!(
            !w.wait_until(Instant::now()).unwrap(),
            "a running process read as exited"
        );
        drop(child.stdin.take());
        // cat exits once it has read EOF: its stdout closing says so.
        let mut out = String::new();
        child
            .stdout
            .take()
            .unwrap()
            .read_to_string(&mut out)
            .unwrap();
        let left = wait_exits(vec![w], Duration::from_secs(30)).unwrap();
        assert!(left.is_empty(), "still running: {left:?}");
        child.wait().unwrap();
        // Reaped: no such process now.
        assert!(ExitWatch::open(pid).unwrap().is_none());
    }

    #[test]
    fn returns_what_still_runs() {
        let mut child = Command::new("cat").stdin(Stdio::piped()).spawn().unwrap();
        let w = ExitWatch::open(child.id() as i32).unwrap().unwrap();
        let left = wait_exits(vec![w], Duration::ZERO).unwrap();
        assert_eq!(left.len(), 1);
        drop(child.stdin.take());
        child.wait().unwrap();
        // Exited (and reaped) after the watch was opened: the watch fires,
        // and says so again on every later call (macOS gives the event once).
        assert!(
            left[0]
                .wait_until(Instant::now() + Duration::from_secs(30))
                .unwrap()
        );
        assert!(left[0].wait_until(Instant::now()).unwrap());
        let left = wait_exits(left, Duration::ZERO).unwrap();
        assert!(left.is_empty(), "still running: {left:?}");
    }

    #[test]
    fn send_signal_stops_live_process_and_is_noop_after_exit() {
        let mut child = Command::new("cat")
            .stdin(Stdio::piped())
            .stdout(Stdio::null())
            .spawn()
            .unwrap();
        let w = ExitWatch::open(child.id() as i32).unwrap().unwrap();
        assert!(w.send_signal(libc::SIGTERM).unwrap());
        let left = wait_exits(vec![w], Duration::from_secs(10)).unwrap();
        assert!(left.is_empty(), "child ignored SIGTERM: {left:?}");
        child.wait().unwrap();

        // After exit and reap, signalling the watch must return Ok(false).
        let mut child2 = Command::new("cat")
            .stdin(Stdio::piped())
            .stdout(Stdio::null())
            .spawn()
            .unwrap();
        let w2 = ExitWatch::open(child2.id() as i32).unwrap().unwrap();
        drop(child2.stdin.take());
        child2.wait().unwrap();
        assert!(
            !w2.send_signal(libc::SIGTERM).unwrap(),
            "send_signal on exited/reaped watch must return Ok(false)"
        );
    }
}
