//! Event-driven startup readiness waiter ([`BusStartWaiter`]), [`wait_for_bus`],
//! and session exit-marker detection.

use std::os::fd::{AsRawFd, OwnedFd};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use agent_base::util::ExitWatch;
use agent_bus::Conn;

use crate::cli::bus_dir_watch::BusDirWatcher;
use crate::cli::bus_sock;
use crate::cli::root::Ctx;

use super::connect::{BUS_START_CONNECT_TIMEOUT, connect_as_timeout};
use super::proc::bus_runs_in;
use super::signals::make_nonblocking_pipe;

/// How long bus start, restart and rename wait for the bus they started to
/// answer. On macOS the first launch of a newly installed, newly signed
/// agent and agent-busd can take seconds of signature checks, so it is
/// generous; a bus that fails exits, and that is reported as soon as it is
/// seen. agent-busd's own wait for its ready file
/// (agent_bus::BUSD_READY_TIMEOUT) is shorter, so its error shows here.
pub const BUS_START_TIMEOUT: Duration = Duration::from_secs(30);

/// How long the wait goes before it says the bus is still starting.
const BUS_START_NOTE_AFTER: Duration = Duration::from_secs(5);

/// The timing of wait_for_bus (tests shorten it).
#[derive(Debug, Clone, Copy)]
pub struct BusWaitTiming {
    pub timeout: Duration,
    pub note_after: Duration,
}

impl Default for BusWaitTiming {
    fn default() -> Self {
        BusWaitTiming {
            timeout: BUS_START_TIMEOUT,
            note_after: BUS_START_NOTE_AFTER,
        }
    }
}

/// How wait_for_bus ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BusWait {
    /// The bus answered.
    Up,
    /// The bus command has exited: the shell said so after it, or the
    /// session is gone.
    Exited,
    /// The timeout passed while the bus command still ran: it may yet come up.
    StillStarting,
    /// The timeout passed, and whether the bus command still runs couldn't
    /// be read.
    NoAnswer,
    /// The timeout passed with the bus command neither seen running nor
    /// exited: the shell may not have read it yet, or it exited and the
    /// marker was missed (a shell that doesn't print it, or a screen that
    /// scrolled it away).
    NotSeen,
}

/// What a look at the bus session finds of the bus command.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BusProc {
    /// It runs there.
    Running,
    /// It doesn't run there (not yet, or no more), and hasn't been seen to
    /// exit (its marker not printed yet, or missed).
    NotSeen,
    /// It ran and is done: the shell printed BUS_EXITED_MARKER after it, or
    /// the session is gone.
    Done,
    /// The processes can't be read.
    Unknown,
}

/// Waits for the bus to answer (`answers`), checking with `look` whether the
/// bus command has exited in its session, and calling `note` once if the wait
/// reaches `timing.note_after`. Only `Done` (an exit seen) ends the wait
/// early: a command not seen running may not have started yet (a shell or a
/// newly signed binary slow to start), so it waits to the timeout. Between
/// checks it parks in `wait_until(next_deadline)` on OS events rather than
/// polling on a timer.
pub fn wait_for_bus(
    timing: BusWaitTiming,
    answers: &dyn Fn() -> bool,
    look: &dyn Fn() -> BusProc,
    note: &mut dyn FnMut(),
    wait_until: &mut dyn FnMut(Instant),
) -> BusWait {
    let start = Instant::now();
    wait_for_bus_with_clock(
        timing,
        answers,
        look,
        note,
        &|| start.elapsed(),
        &mut |until| wait_until(start + until),
    )
}

/// Testable core of [`wait_for_bus`] parameterized by a monotonic elapsed
/// clock and event-wait callback (zero sleeps).
pub(super) fn wait_for_bus_with_clock(
    timing: BusWaitTiming,
    answers: &dyn Fn() -> bool,
    look: &dyn Fn() -> BusProc,
    note: &mut dyn FnMut(),
    elapsed: &dyn Fn() -> Duration,
    wait_until: &mut dyn FnMut(Duration),
) -> BusWait {
    let mut noted = false;
    loop {
        if answers() {
            return BusWait::Up;
        }
        let found = look();
        if found == BusProc::Done {
            // One more look: it may have come up and handed over just now.
            if answers() {
                return BusWait::Up;
            }
            return BusWait::Exited;
        }
        let now = elapsed();
        if now >= timing.timeout {
            return match found {
                BusProc::Running => BusWait::StillStarting,
                BusProc::NotSeen => BusWait::NotSeen,
                _ => BusWait::NoAnswer,
            };
        }
        if !noted && now >= timing.note_after {
            noted = true;
            note();
        }
        let next = if !noted {
            timing.note_after.min(timing.timeout)
        } else {
            timing.timeout
        };
        wait_until(next);
    }
}

/// What the shell prints on a line of its own once the bus command has
/// exited, however it ended: run_bus_in types BUS_EXITED_ECHO after it.
pub const BUS_EXITED_MARKER: &str = "rmux-bus-exited";

/// Typed after the bus command. The empty quotes split the marker as typed,
/// so the command's own echo (or its wrapped tail) never shows the marker
/// whole; sh, bash, zsh and fish all print it joined.
pub const BUS_EXITED_ECHO: &str = "; echo rmux-bus\"\"-exited";

/// How many lines of screen are exactly BUS_EXITED_MARKER.
pub fn bus_exited_markers(screen: &str) -> usize {
    screen
        .lines()
        .filter(|l| l.trim() == BUS_EXITED_MARKER)
        .count()
}

/// Looks for the bus command run in session: Done if the session is gone or
/// the screen shows one more exit marker than before (the count before it
/// was typed), else Running if bus_runs_in finds it, NotSeen, or Unknown.
pub fn look_for_bus(termd: &dyn agent_termd::Ops, session: &str, before: usize) -> BusProc {
    if !termd.session_exists(session).unwrap_or(true) {
        return BusProc::Done;
    }
    if termd
        .capture(session, 0)
        .is_ok_and(|screen| bus_exited_markers(&screen) > before)
    {
        return BusProc::Done;
    }
    match bus_runs_in(termd, session) {
        Some(true) => BusProc::Running,
        Some(false) => BusProc::NotSeen,
        None => BusProc::Unknown,
    }
}

/// Identity of `<bus_dir>/bus.sock` by `(dev, ino, ctime_ns)` so unlinking and
/// rebinding the socket with a reused inode is noticed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct SockId {
    pub(super) dev: u64,
    pub(super) ino: u64,
    pub(super) ctime_ns: i128,
}

type SockIdReader = Box<dyn Fn(&std::path::Path) -> Option<SockId>>;

fn read_bus_sock_id(bus_dir: &std::path::Path) -> Option<SockId> {
    use std::os::unix::fs::MetadataExt;
    let md = std::fs::symlink_metadata(bus_dir.join("bus.sock")).ok()?;
    Some(SockId {
        dev: md.dev(),
        ino: md.ino(),
        ctime_ns: i128::from(md.ctime()) * 1_000_000_000 + i128::from(md.ctime_nsec()),
    })
}

struct MatchWatchState {
    watch: Option<agent_bus::QueryableMatchWatch>,
    alive_watch: Option<agent_bus::AliveWatch>,
    conn: Conn,
    sock_id: Option<SockId>,
}

impl Drop for MatchWatchState {
    fn drop(&mut self) {
        self.watch = None;
        self.alive_watch = None;
        self.conn.close();
    }
}

/// Event-driven waiter for [`super::start::run_bus_in_with`]: multiplexes `BusDirWatcher`
/// (inotify/kqueue on `bus_dir`), a Zenoh `matching_listener` on
/// `rmux/<host>/local/bus` once `bus.sock` accepts connections, `g3d-termd`
/// session output/close activity, and an `ExitWatch` on the session shell PID
/// inside a single `poll(2)` bounded by the request/note deadline. Every wake
/// and watch re-arm checks current state directly (level-triggered) and runs
/// the readiness probe on the same Zenoh session holding the matching watch.
pub(super) struct BusStartWaiter {
    bus_dir: std::path::PathBuf,
    host: String,
    termd_ns: String,
    session: String,
    dir_watcher: BusDirWatcher,
    session_watch: Option<agent_termd::SessionActivityWatch>,
    session_watch_pending: bool,
    session_watch_retry_ready: bool,
    session_watch_noted: bool,
    pane_exit: Option<ExitWatch>,
    pane_exited: bool,
    match_pipe: Option<(OwnedFd, Arc<OwnedFd>)>,
    match_pending: Arc<AtomicBool>,
    match_watch: Option<MatchWatchState>,
    connect_pending: bool,
    connect_failed_this_cycle: bool,
    /// True once at least one readiness probe has run while `is_matching()` was
    /// true on the current `match_watch`.
    matched_probe_ran: bool,
    /// True once the single immediate post-failure re-probe has been used for
    /// the current matched session; subsequent retries wake strictly on events
    /// (`rmux/<host>/alive` liveliness Put, `bus_dir`, session output, or
    /// `note_after`/`timeout`), with zero polling timers.
    matched_immediate_retry_used: bool,
    sock_id_reader: SockIdReader,
}

impl BusStartWaiter {
    pub(super) fn open(
        ctx: &Ctx,
        host: &str,
        termd: &dyn agent_termd::Ops,
        session: &str,
        deadline: Instant,
    ) -> Self {
        let bus_dir = std::path::PathBuf::from(ctx.cfg().bus_dir());
        let dir_watcher = BusDirWatcher::open(&bus_dir);
        let termd_ns = termd.namespace().to_string();
        let pane_exit = termd
            .first_pane(session)
            .ok()
            .and_then(|p| ExitWatch::open(p.pid).ok().flatten());
        let mut waiter = Self {
            bus_dir,
            host: host.to_string(),
            termd_ns: termd_ns.clone(),
            session: session.to_string(),
            dir_watcher,
            session_watch: None,
            session_watch_pending: !termd_ns.is_empty(),
            session_watch_retry_ready: false,
            session_watch_noted: false,
            pane_exit,
            pane_exited: false,
            match_pipe: make_nonblocking_pipe()
                .ok()
                .map(|(rd, wr)| (rd, Arc::new(wr))),
            match_pending: Arc::new(AtomicBool::new(false)),
            match_watch: None,
            connect_pending: false,
            connect_failed_this_cycle: false,
            matched_probe_ran: false,
            matched_immediate_retry_used: false,
            sock_id_reader: Box::new(read_bus_sock_id),
        };
        if waiter.session_watch_pending {
            waiter.ensure_session_watch(ctx, deadline);
        }
        waiter
    }

    #[cfg(test)]
    pub(super) fn with_sock_id_reader(
        mut self,
        reader: impl Fn(&std::path::Path) -> Option<SockId> + 'static,
    ) -> Self {
        self.sock_id_reader = Box::new(reader);
        self
    }

    #[cfg(test)]
    pub(super) fn connect_pending(&self) -> bool {
        self.connect_pending
    }

    fn ensure_session_watch(&mut self, ctx: &Ctx, deadline: Instant) {
        if !self.session_watch_pending
            || self.session_watch.is_some()
            || self.termd_ns.is_empty()
        {
            return;
        }
        let left = deadline.saturating_duration_since(Instant::now());
        if left.is_zero() {
            return;
        }
        match agent_termd::watch_session_activity_with(&self.termd_ns, &self.session, left) {
            Ok(sw) => {
                self.session_watch = Some(sw);
                self.session_watch_pending = false;
            }
            Err(e) => {
                self.session_watch_pending = true;
                if !self.session_watch_noted {
                    self.session_watch_noted = true;
                    let _ = writeln!(
                        ctx.err(),
                        "note: couldn't watch session {} activity ({e:#}); retrying on bus events",
                        self.session
                    );
                }
            }
        }
    }

    /// Ensures `match_watch` holds a live Zenoh session and queryable match
    /// listener for the current `bus.sock` `(dev, ino, ctime_ns)`. Returns
    /// `true` when a new session/watch was just armed so the caller knows to
    /// re-check readiness immediately.
    fn ensure_queryable_watch(&mut self, ctx: &Ctx, deadline: Instant) -> bool {
        let Some((_, ref wake_wr)) = self.match_pipe else {
            return false;
        };
        let cur_id = (self.sock_id_reader)(&self.bus_dir);
        if let Some(mw) = &self.match_watch {
            if !self.connect_pending && mw.sock_id == cur_id && !mw.conn.is_closed() {
                self.connect_failed_this_cycle = false;
                return false;
            }
            self.match_watch = None;
            self.matched_probe_ran = false;
            self.matched_immediate_retry_used = false;
        }
        let left = deadline.saturating_duration_since(Instant::now());
        if left.is_zero() {
            self.connect_pending = true;
            self.connect_failed_this_cycle = true;
            return false;
        }
        let connect_timeout = left.min(BUS_START_CONNECT_TIMEOUT);
        let nc = match connect_as_timeout(ctx, &self.host, connect_timeout) {
            Ok(nc) => nc,
            Err(_) => {
                self.connect_pending = true;
                self.connect_failed_this_cycle = true;
                return false;
            }
        };
        let left = deadline.saturating_duration_since(Instant::now());
        if left.is_zero() {
            nc.close();
            self.connect_pending = true;
            self.connect_failed_this_cycle = true;
            return false;
        }
        let pending = Arc::clone(&self.match_pending);
        let wr = Arc::clone(wake_wr);
        let subject = agent_bus::subject_local(&self.host, "bus");
        let watch_timeout = left.min(BUS_START_CONNECT_TIMEOUT);
        let watch = match nc.watch_queryable_timeout(&subject, watch_timeout, move || {
            if !pending.swap(true, Ordering::SeqCst) {
                bus_sock::wake_fd(wr.as_raw_fd());
            }
        }) {
            Ok(watch) => watch,
            Err(_) => {
                nc.close();
                self.connect_pending = true;
                self.connect_failed_this_cycle = true;
                return false;
            }
        };
        // Also watch the own-bus liveliness token (`rmux/<host>/alive`), which
        // `serve_bus` declares once ready, so a failed probe after `matching`
        // wakes again purely on the readiness announcement with zero timers.
        let alive_left = deadline.saturating_duration_since(Instant::now());
        let alive_watch = if alive_left.is_zero() {
            None
        } else {
            let pending_alive = Arc::clone(&self.match_pending);
            let wr_alive = Arc::clone(wake_wr);
            let alive_key = agent_bus::subject_alive(&self.host);
            nc.watch_alive_timeout(
                &alive_key,
                alive_left.min(BUS_START_CONNECT_TIMEOUT),
                move || {
                    if !pending_alive.swap(true, Ordering::SeqCst) {
                        bus_sock::wake_fd(wr_alive.as_raw_fd());
                    }
                },
            )
            .ok()
        };
        self.connect_pending = false;
        self.connect_failed_this_cycle = false;
        self.matched_probe_ran = false;
        self.matched_immediate_retry_used = false;
        self.match_watch = Some(MatchWatchState {
            watch: Some(watch),
            alive_watch,
            conn: nc,
            sock_id: cur_id,
        });
        true
    }

    /// Probes bus readiness on the same Zenoh session that holds the matching
    /// watch, refreshing watches first so no file/socket transition is missed.
    pub(super) fn probe_bus(&mut self, ctx: &Ctx, deadline: Instant) -> bool {
        let host = self.host.clone();
        self.probe_bus_with(ctx, deadline, &mut |nc| {
            let left = deadline.saturating_duration_since(Instant::now());
            let req_timeout = left.min(Duration::from_millis(500));
            if req_timeout.is_zero() {
                return false;
            }
            nc.request(
                &agent_bus::subject_local(&host, "bus"),
                Vec::new(),
                req_timeout,
            )
            .is_ok()
        })
    }

    /// Testable core of [`Self::probe_bus`] allowing tests to inject a
    /// readiness probe callback while keeping the same-session watch logic.
    pub(super) fn probe_bus_with(
        &mut self,
        ctx: &Ctx,
        deadline: Instant,
        probe: &mut dyn FnMut(&Conn) -> bool,
    ) -> bool {
        let _ = self.dir_watcher.refresh(&self.bus_dir);
        let _ = self.ensure_queryable_watch(ctx, deadline);
        let Some(mw) = self.match_watch.as_ref() else {
            return false;
        };
        let matching_before = mw.watch.as_ref().is_some_and(|w| w.is_matching());
        if probe(&mw.conn) {
            self.matched_probe_ran = false;
            self.matched_immediate_retry_used = false;
            return true;
        }
        let cur_id = (self.sock_id_reader)(&self.bus_dir);
        if mw.sock_id != cur_id || mw.conn.is_closed() {
            self.match_watch = None;
            self.connect_pending = true;
            self.connect_failed_this_cycle = false;
            self.matched_probe_ran = false;
            self.matched_immediate_retry_used = false;
        } else if matching_before || mw.watch.as_ref().is_some_and(|w| w.is_matching()) {
            self.matched_probe_ran = true;
        } else {
            self.matched_probe_ran = false;
            self.matched_immediate_retry_used = false;
        }
        false
    }

    pub(super) fn wait_until(&mut self, ctx: &Ctx, deadline: Instant) {
        if deadline.saturating_duration_since(Instant::now()).is_zero() {
            return;
        }
        // If `dir_watcher` upgraded (e.g. parent -> bus_dir) or re-armed after
        // a dead watch, return immediately so the caller re-checks files and
        // sockets created before the new watch was armed.
        if self.dir_watcher.refresh(&self.bus_dir) {
            self.connect_failed_this_cycle = false;
            self.session_watch_retry_ready = true;
            return;
        }
        if self.session_watch_pending && self.session_watch_retry_ready {
            self.session_watch_retry_ready = false;
            self.ensure_session_watch(ctx, deadline);
        }
        if !self.connect_failed_this_cycle && self.ensure_queryable_watch(ctx, deadline) {
            return;
        }

        // Level-triggered check: inspect `matching_status()` directly rather
        // than relying on another false->true edge. If matching flipped true
        // before any matched probe ran, return immediately without spending
        // the one-shot post-failure retry; if a matched probe already failed
        // once, allow one immediate re-probe, then park purely event-driven
        // (waking on `rmux/<host>/alive`, `bus_dir`, session output, or
        // `deadline` — zero polling timers).
        let is_matching = self
            .match_watch
            .as_ref()
            .and_then(|mw| mw.watch.as_ref())
            .is_some_and(|w| w.is_matching());
        if is_matching {
            if !self.matched_probe_ran {
                if let Some((rd, _)) = &self.match_pipe {
                    bus_sock::drain_fd(rd.as_raw_fd());
                    self.match_pending.store(false, Ordering::SeqCst);
                }
                self.connect_failed_this_cycle = false;
                return;
            }
            if !self.matched_immediate_retry_used {
                if let Some((rd, _)) = &self.match_pipe {
                    bus_sock::drain_fd(rd.as_raw_fd());
                    self.match_pending.store(false, Ordering::SeqCst);
                }
                self.matched_immediate_retry_used = true;
                self.connect_failed_this_cycle = false;
                return;
            }
        } else {
            self.matched_probe_ran = false;
            self.matched_immediate_retry_used = false;
        }

        let left = deadline.saturating_duration_since(Instant::now());
        if left.is_zero() {
            return;
        }
        let timeout_ms =
            libc::c_int::try_from(left.as_micros().div_ceil(1000)).unwrap_or(libc::c_int::MAX);

        let mut fds = [libc::pollfd {
            fd: -1,
            events: 0,
            revents: 0,
        }; 4];
        let mut count = 0usize;

        let dir_idx = self.dir_watcher.raw_fd().map(|fd| {
            let idx = count;
            fds[idx] = libc::pollfd {
                fd,
                events: libc::POLLIN,
                revents: 0,
            };
            count += 1;
            idx
        });
        let match_idx = self.match_pipe.as_ref().map(|(rd, _)| {
            let idx = count;
            fds[idx] = libc::pollfd {
                fd: rd.as_raw_fd(),
                events: libc::POLLIN,
                revents: 0,
            };
            count += 1;
            idx
        });
        let session_idx = self.session_watch.as_ref().map(|sw| {
            let idx = count;
            fds[idx] = libc::pollfd {
                fd: sw.raw_fd(),
                events: libc::POLLIN,
                revents: 0,
            };
            count += 1;
            idx
        });
        let pane_idx = if !self.pane_exited {
            self.pane_exit.as_ref().map(|ew| {
                let idx = count;
                fds[idx] = libc::pollfd {
                    fd: ew.raw_fd(),
                    events: libc::POLLIN,
                    revents: 0,
                };
                count += 1;
                idx
            })
        } else {
            None
        };

        // SAFETY: `fds[..count]` holds valid open descriptors owned by `self`.
        let rc = unsafe { libc::poll(fds.as_mut_ptr(), count as libc::nfds_t, timeout_ms) };
        self.connect_failed_this_cycle = false;
        self.session_watch_retry_ready = true;
        if rc <= 0 {
            return;
        }
        if let Some(idx) = dir_idx
            && fds[idx].revents != 0
        {
            self.dir_watcher.drain_events(fds[idx].revents);
        }
        if let Some(idx) = match_idx
            && fds[idx].revents != 0
            && let Some((rd, _)) = &self.match_pipe
        {
            bus_sock::drain_fd(rd.as_raw_fd());
            self.match_pending.store(false, Ordering::SeqCst);
        }
        if let Some(idx) = session_idx
            && fds[idx].revents != 0
        {
            if let Some(sw) = &self.session_watch {
                sw.drain();
            }
            if (fds[idx].revents & (libc::POLLHUP | libc::POLLERR | libc::POLLNVAL)) != 0 {
                self.session_watch = None;
                self.session_watch_pending = !self.termd_ns.is_empty();
                self.session_watch_retry_ready = false;
            }
        }
        if let Some(idx) = pane_idx
            && fds[idx].revents != 0
        {
            self.pane_exited = true;
        }
    }
}

impl Drop for BusStartWaiter {
    fn drop(&mut self) {
        self.match_watch = None;
    }
}
