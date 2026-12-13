//! `agent watch` (Go: internal/cli/watch.go).
use std::io::Write;
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
use std::os::unix::fs::OpenOptionsExt;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicI32, Ordering};
use std::time::Duration;

use agent_base::gostd::os::{PathError, errno_text};
use agent_base::gostd::{filepath, time as gotime};
use agent_service::Context;
use agent_service::watcher;
use anyhow::Context as _;

use super::command::{ArgRule, Def, Doc};
use super::flags;
use super::output::plural;
use super::root::Ctx;

// `agent watch`

pub const DOC: Doc = Doc {
    use_line: "watch",
    short: "Deliver queued messages as agents become idle (runs until Ctrl-C)",
    long: r#"Watch runs in the foreground, delivering queued messages ("agent queue"),
until interrupted.

Every --interval it checks each agent that has a queued message, and delivers
the oldest one when the agent is idle, or back at its prompt after a failed
turn (error). It holds messages while an agent is processing or waiting, and
fails them once the agent's session has ended. Deliveries and failures are logged on
stderr.

Several watchers can run at once (each delivery is checked against the
agent's status), but one per host is enough. Each running watcher holds
.rmuxai/watch.lock, which is how queue knows whether one is running."#,
    example: r#"  agent watch
  agent watch --interval 5s"#,
    args: ArgRule::None,
    ..Doc::DEFAULT
};

/// The flags and arguments of `agent watch`.
#[derive(clap::Args, Debug, Clone)]
pub struct Args {
    #[arg(
        long = "interval",
        value_name = "duration",
        default_value = "2s",
        value_parser = flags::parse_duration,
        help = "Check interval",
    )]
    pub interval: Duration,
    /// The positional arguments, checked against DOC.args.
    #[arg(hide = true)]
    pub args: Vec<String>,
}

pub fn def() -> Def {
    leaf!(DOC, Args, run)
}

pub fn run(ctx: &Ctx, args: &Args) -> anyhow::Result<()> {
    let (bg, cancel) = Context::with_cancel(&Context::background());

    let (others, checked) = watcher_running(ctx);
    let _lock = hold_watch_lock(ctx)?;

    let svc = ctx.service()?;
    let store = ctx.store()?;
    let interrupts = Interrupts::new();
    // Go's slog default writes to os.Stderr, where a closed pipe ends the
    // process: a watcher whose log no one reads any more stops.
    let logger = watcher::Logger::new(
        Box::new(super::output::GoStdio::Stderr),
        watcher::Level::Info,
        watcher::LogFormat::Default,
    );
    let mut w = watcher::new_watcher(
        Arc::clone(svc),
        Arc::clone(store),
        args.interval,
        [watcher::with_logger(logger)],
    );
    w.start(&bg);

    let agents = svc.list().unwrap_or_default();
    let pending: usize = agents
        .iter()
        .filter_map(|a| store.get_pending_messages(&a.name, 100).ok())
        .map(|m| m.len())
        .sum();
    ctx.write_out(&format!(
        "Watching {} on host {} every {}; {} queued. Ctrl-C stops.\n",
        plural(agents.len(), "agent"),
        ctx.cfg().host,
        gotime::format_duration(args.interval),
        plural(pending, "message")
    ))?;
    let _ = ctx.out().flush();
    if checked && others {
        ctx.hint("another watcher is already running for this data dir; one is enough");
    }

    // Wait for interrupt
    interrupts.wait();

    w.stop();
    cancel.cancel();
    ctx.write_out("\nWatcher stopped\n")
}

/// The file each running watcher holds a shared lock on.
fn watch_lock_path(ctx: &Ctx) -> String {
    filepath::join(&[filepath::dir(&ctx.cfg().database_path).as_str(), "watch.lock"])
}

/// A lock on a file, held until it is dropped (or the process exits, however
/// it exits).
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

/// Takes a shared lock on the watch lock file, held until the returned lock is
/// dropped (Go: holdWatchLock).
pub(crate) fn hold_watch_lock(ctx: &Ctx) -> anyhow::Result<FileLock> {
    let path = watch_lock_path(ctx);
    let f = open_lock_file(&path)
        .map_err(|e| anyhow::Error::new(PathError::new("open", &path, e)))
        .context("opening watch lock")?;
    flock(&f, libc::LOCK_SH).map_err(|e| anyhow::anyhow!("locking {path}: {}", errno_text(&e)))?;
    Ok(FileLock(f))
}

/// Reports whether a watcher holds the watch lock: (running, checked), where
/// checked is false if it couldn't tell. Two checks at the same instant can
/// see each other as a watcher, which errs toward "running", the side that
/// prints no hint (Go: watcherRunning).
pub(crate) fn watcher_running(ctx: &Ctx) -> (bool, bool) {
    let Ok(f) = open_lock_file(&watch_lock_path(ctx)) else {
        return (false, false);
    };
    match flock(&f, libc::LOCK_EX | libc::LOCK_NB) {
        Ok(()) => {
            let _ = flock(&f, libc::LOCK_UN);
            (false, true)
        }
        Err(e) if would_block(&e) => (true, true),
        Err(_) => (false, false),
    }
}

/// Takes a file's exclusive lock without blocking: Ok(None) if another holds
/// it (for deliver's lock, what names it in errors).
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

/// SIGINT, SIGTERM and SIGHUP caught while it lives, as Go's
/// signal.Notify(ch, os.Interrupt, syscall.SIGTERM): the commands that run
/// until Ctrl-C (watch, events, wait --follow) stop cleanly instead of
/// dying, also when their terminal closes. A SIGHUP already ignored (nohup)
/// stays ignored. Dropping it puts the previous handlers back (Go:
/// signal.Stop).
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

    /// Blocks until a signal comes.
    pub(crate) fn wait(&self) {
        while !self.fired() {
            std::thread::sleep(INTERRUPT_POLL);
        }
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

/// Held by every unit test that runs a command waiting for Ctrl-C (watch,
/// events, wait --follow): INTERRUPTED is one flag for the process, so one
/// test's interrupt would stop another's command, and each Interrupts::new
/// clears it.
#[cfg(test)]
pub(crate) static INTERRUPT_TESTS: std::sync::Mutex<()> = std::sync::Mutex::new(());

/// Interrupts, as Ctrl-C would, the command a test runs on another thread,
/// until done says it has returned. The flag is set again and again, since
/// the command clears it when it starts waiting (Interrupts::new); a real
/// signal could reach the test binary while no handler is installed.
#[cfg(test)]
pub(crate) fn interrupt_until(done: impl Fn() -> bool) {
    let deadline = std::time::Instant::now() + Duration::from_secs(20);
    while !done() {
        assert!(std::time::Instant::now() < deadline, "the command never stopped");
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

#[cfg(test)]
#[path = "watch_test.rs"]
mod watch_test;
