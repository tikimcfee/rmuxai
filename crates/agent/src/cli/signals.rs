//! Shared non-blocking file lock (`try_lock`) and Ctrl-C/SIGTERM/SIGHUP
//! interrupt helpers (`Interrupts`, `nonblocking_pipe`) used across long-running
//! CLI commands (`events`, `wait --follow`, `focus --follow`, `deliver`, etc.).

use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
use std::os::unix::fs::OpenOptionsExt;
use std::sync::atomic::{AtomicBool, AtomicI32, Ordering};
use std::time::Duration;

use agent_base::gostd::os::{PathError, errno_text};
use anyhow::Context as _;

/// A lock on a file, held until it is dropped (or the process exits).
pub(crate) struct FileLock(#[allow(dead_code)] std::fs::File);

fn open_lock_file(path: &str) -> std::io::Result<std::fs::File> {
    std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .mode(0o600)
        .open(path)
}

/// flock(2) on f; Err(EWOULDBLOCK) when non-blocking and another holds it.
fn flock(f: &std::fs::File, op: libc::c_int) -> std::io::Result<()> {
    // SAFETY: flock on an open file descriptor this process owns.
    if unsafe { libc::flock(f.as_raw_fd(), op) } == 0 {
        Ok(())
    } else {
        Err(std::io::Error::last_os_error())
    }
}

fn would_block(e: &std::io::Error) -> bool {
    e.raw_os_error() == Some(libc::EWOULDBLOCK)
}

/// Takes a file's exclusive lock without blocking: Ok(None) if another holds
/// it (for deliver's lock, `what` names it in errors).
pub(crate) fn try_lock(path: &str, what: &str) -> anyhow::Result<Option<FileLock>> {
    let f = open_lock_file(path)
        .map_err(|e| anyhow::Error::new(PathError::new("open", path, e)))
        .with_context(|| format!("opening {what}"))?;
    match flock(&f, libc::LOCK_EX | libc::LOCK_NB) {
        Ok(()) => Ok(Some(FileLock(f))),
        Err(e) if would_block(&e) => Ok(None),
        Err(e) => anyhow::bail!("locking {path}: {}", errno_text(&e)),
    }
}

/// Set by the SIGINT/SIGTERM handler Interrupts installs.
static INTERRUPTED: AtomicBool = AtomicBool::new(false);

/// Optional non-blocking write-end pipe FD woken by `on_interrupt` (and
/// `interrupt_until` in tests) so `poll(2)` loops wake immediately on Ctrl-C
/// without any polling interval.
static INTERRUPT_WAKE_FD: AtomicI32 = AtomicI32::new(-1);

extern "C" fn on_interrupt(_: libc::c_int) {
    INTERRUPTED.store(true, Ordering::SeqCst);
    let fd = INTERRUPT_WAKE_FD.load(Ordering::Acquire);
    if fd >= 0 {
        let byte: u8 = 1;
        // SAFETY: `write(2)` is async-signal-safe and `fd` is an open
        // `O_NONBLOCK` pipe write-end cleared before close in `Drop`.
        let _ = unsafe { libc::write(fd, (&byte as *const u8).cast(), 1) };
    }
}

/// Creates a non-blocking close-on-exec pipe `(read_end, write_end)`.
pub(crate) fn nonblocking_pipe() -> std::io::Result<(OwnedFd, OwnedFd)> {
    let mut fds = [-1 as libc::c_int; 2];
    // SAFETY: `fds` is a valid 2-element array for pipe(2).
    if unsafe { libc::pipe(fds.as_mut_ptr()) } != 0 {
        return Err(std::io::Error::last_os_error());
    }
    // SAFETY: pipe(2) returned two freshly opened file descriptors.
    let rd = unsafe { OwnedFd::from_raw_fd(fds[0]) };
    let wr = unsafe { OwnedFd::from_raw_fd(fds[1]) };
    for fd in [rd.as_raw_fd(), wr.as_raw_fd()] {
        // SAFETY: fcntl on an owned open fd.
        let flags = unsafe { libc::fcntl(fd, libc::F_GETFD) };
        if flags >= 0 {
            let _ = unsafe { libc::fcntl(fd, libc::F_SETFD, flags | libc::FD_CLOEXEC) };
        }
        let status = unsafe { libc::fcntl(fd, libc::F_GETFL) };
        if status >= 0 {
            let _ = unsafe { libc::fcntl(fd, libc::F_SETFL, status | libc::O_NONBLOCK) };
        }
    }
    Ok((rd, wr))
}

/// SIGINT, SIGTERM and SIGHUP caught while it lives: commands that run until
/// Ctrl-C (`events`, `wait --follow`, `focus --follow`) stop cleanly instead of
/// dying, also when their terminal closes. A SIGHUP already ignored (nohup)
/// stays ignored. Dropping it puts the previous handlers back.
pub(crate) struct Interrupts {
    int: libc::sighandler_t,
    term: libc::sighandler_t,
    hup: libc::sighandler_t,
    wake: Option<(OwnedFd, OwnedFd)>,
    prev_wake_fd: libc::c_int,
    /// Whether it installed handlers (and puts the old ones back on drop).
    installed: bool,
    /// An inert one's wake: a descriptor its owner makes readable to stop
    /// the loop (borrowed: the owner keeps it open while the loop runs).
    borrowed_wake: Option<libc::c_int>,
}

impl Interrupts {
    pub(crate) fn new() -> Interrupts {
        Self::install(None)
    }

    /// One that installs nothing and never fires on a signal: for a loop on
    /// a background thread (the index watcher's task events) that must
    /// leave the process's signal dispositions alone, so Ctrl-C still ends
    /// it. `wake`, when given, is what stops the loop instead: a descriptor
    /// the caller makes readable (and keeps open while the loop runs).
    #[cfg(any(target_os = "linux", target_os = "macos", test))]
    pub(crate) fn inert(wake: Option<libc::c_int>) -> Interrupts {
        Interrupts {
            int: libc::SIG_DFL,
            term: libc::SIG_DFL,
            hup: libc::SIG_DFL,
            wake: None,
            prev_wake_fd: -1,
            installed: false,
            borrowed_wake: wake,
        }
    }

    /// Like [`Self::new`], plus a non-blocking self-pipe whose read end
    /// ([`Self::wake_fd`]) becomes readable immediately on `SIGINT`/`SIGTERM`/`SIGHUP`.
    pub(crate) fn with_wake() -> std::io::Result<Interrupts> {
        let pipe = nonblocking_pipe()?;
        Ok(Self::install(Some(pipe)))
    }

    fn install(wake: Option<(OwnedFd, OwnedFd)>) -> Interrupts {
        INTERRUPTED.store(false, Ordering::SeqCst);
        let prev_wake_fd = match &wake {
            Some((_, wr)) => INTERRUPT_WAKE_FD.swap(wr.as_raw_fd(), Ordering::SeqCst),
            None => INTERRUPT_WAKE_FD.load(Ordering::Acquire),
        };
        let handler = on_interrupt as extern "C" fn(libc::c_int) as libc::sighandler_t;
        // SAFETY: signal() swaps a disposition; the handler only stores to an
        // atomic and writes 1 byte to a non-blocking pipe, both async-signal-safe.
        unsafe {
            let hup = libc::signal(libc::SIGHUP, handler);
            if hup == libc::SIG_IGN {
                libc::signal(libc::SIGHUP, libc::SIG_IGN);
            }
            Interrupts {
                int: libc::signal(libc::SIGINT, handler),
                term: libc::signal(libc::SIGTERM, handler),
                hup,
                wake,
                prev_wake_fd,
                installed: true,
                borrowed_wake: None,
            }
        }
    }

    /// Read-end FD of the self-pipe created by [`Self::with_wake`].
    pub(crate) fn wake_fd(&self) -> Option<libc::c_int> {
        self.wake
            .as_ref()
            .map(|(rd, _)| rd.as_raw_fd())
            .or(self.borrowed_wake)
    }

    /// Write-end FD of the self-pipe created by [`Self::with_wake`], for
    /// waking the same `poll(2)` loop cleanly on teardown.
    pub(crate) fn wake_write_fd(&self) -> Option<libc::c_int> {
        self.wake.as_ref().map(|(_, wr)| wr.as_raw_fd())
    }

    /// Whether a signal has come (never for an inert one: the flag is the
    /// process's, set for whoever installed handlers).
    pub(crate) fn fired(&self) -> bool {
        self.installed && INTERRUPTED.load(Ordering::SeqCst)
    }
}

/// How often a command waiting for Ctrl-C looks for it.
pub(crate) const INTERRUPT_POLL: Duration = Duration::from_millis(50);

impl Drop for Interrupts {
    fn drop(&mut self) {
        if !self.installed {
            return;
        }
        // Restore signal dispositions and clear the global wake FD BEFORE
        // dropping `self.wake` so `on_interrupt` can never touch a closed FD.
        // SAFETY: puts back the dispositions new() replaced.
        unsafe {
            libc::signal(libc::SIGINT, self.int);
            libc::signal(libc::SIGTERM, self.term);
            libc::signal(libc::SIGHUP, self.hup);
        }
        if self.wake.is_some() {
            INTERRUPT_WAKE_FD.store(self.prev_wake_fd, Ordering::SeqCst);
        }
    }
}

/// Held by every unit test that runs a command waiting for Ctrl-C (`events`,
/// `wait --follow`, `focus --follow`): INTERRUPTED is one flag for the process,
/// so one test's interrupt would stop another's command, and each
/// `Interrupts::new` clears it.
#[cfg(test)]
pub(crate) static INTERRUPT_TESTS: std::sync::Mutex<()> = std::sync::Mutex::new(());

/// Interrupts, as Ctrl-C would, the command a test runs on another thread,
/// until `done` says it has returned.
#[cfg(test)]
pub(crate) fn interrupt_until(done: impl Fn() -> bool) {
    let deadline = std::time::Instant::now() + Duration::from_secs(20);
    while !done() {
        assert!(
            std::time::Instant::now() < deadline,
            "the command never stopped"
        );
        INTERRUPTED.store(true, Ordering::SeqCst);
        let fd = INTERRUPT_WAKE_FD.load(Ordering::Acquire);
        if fd >= 0 {
            let byte: u8 = 1;
            // SAFETY: non-blocking write to active wake pipe.
            let _ = unsafe { libc::write(fd, (&byte as *const u8).cast(), 1) };
        }
        std::thread::sleep(Duration::from_millis(10));
    }
}
