//! A live, read-only relay of a terminal's screen: what the bus's `screen` op
//! serves (`agent screen NAME@HOST`), and what `agent screen NAME` runs in its
//! own process for an agent on this host.
//!
//! Each stream holds a termd connection of its own, subscribed to one terminal
//! as `watch`, `raw`, `lossy`: a repaint, then the program's output and the
//! terminal's events, all as termd's own frames. The relay reads that
//! connection only while a pull ([`Relay::next`]) is waiting, so a viewer that
//! doesn't pull leaves the bytes in termd's queue for its subscription. Past
//! 4 MiB termd lags it: drops what it queued and, once the viewer reads again,
//! resyncs it with a `lagged` event and a fresh repaint (PROTOCOL.md "Flow
//! control"). Nothing grows here, however slow the viewer.
//!
//! Frames go out as termd sent them, whole, header and all; the relay never
//! reads the VT inside them. A connection termd drops (a restart or upgrade
//! of its engine) is subscribed again (PROTOCOL.md "Restarts"), which brings
//! a fresh repaint; when that fails, the stream fails, saying why.

use std::collections::{HashMap, VecDeque};
use std::io::{self, Read};
use std::os::unix::net::UnixStream;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex, Weak, mpsc};
use std::time::{Duration, Instant};

use agent_base::config::validate_termd_name;
use agent_base::gostd::strconv::quote;
use anyhow::{Result, anyhow, bail};
use g3d_wire::frame::{self, Frame, ty};

use crate::paths::{check_test_server, socket_dir};
use crate::wire::{
    check_socket_dir, dial_namespace_as, format_client, is_not_running, is_wire_code, request,
};

/// A relay's bounds. The bus's are `agent_bus`'s `MAX_SCREEN_STREAMS`,
/// `SCREEN_IDLE`, `SCREEN_POLL` and `MAX_SCREEN_BYTES`, which
/// [`Limits::default`] matches.
#[derive(Clone, Copy, Debug)]
pub struct Limits {
    /// The most streams open at once; one more is refused.
    pub max_streams: usize,
    /// A stream no pull reads for this long closes itself.
    pub idle: Duration,
    /// How long a pull waits for a first frame before returning none.
    pub poll: Duration,
    /// The most bytes one pull returns, and what a pull asking for 0 gets.
    pub max_bytes: usize,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            max_streams: 48,
            idle: Duration::from_secs(60),
            poll: Duration::from_secs(20),
            max_bytes: 256 << 10,
        }
    }
}

/// A stream [`Relay::open`] started: its id, termd's `subscribe` reply, and
/// the namespace's `instance` and `generation` from termd's `WELCOME`.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Opened {
    pub stream: String,
    pub handle: u32,
    pub cols: u16,
    pub rows: u16,
    pub seq: u64,
    pub instance: String,
    pub generation: u64,
}

/// Result of [`Relay::view`]: the stream's scrollback offset (0 = live) and
/// deepest available offset.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct View {
    pub offset: u64,
    pub max: u64,
}

/// One live terminal returned by [`list_terminals`].
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct TerminalInfo {
    pub ns: String,
    pub id: String,
    pub handle: u32,
    pub title: String,
    pub cwd: String,
    pub cols: u16,
    pub rows: u16,
    pub created_at: u64,
    pub instance: String,
    pub generation: u64,
}

/// What one pull read: termd's frames, whole and in order (empty when none
/// came in time), the output position after them, and whether termd resynced
/// the stream (`lagged`) or the terminal is gone (`closed`, and so is the
/// stream). `generation` is termd's brain generation for the frames: a
/// pull never mixes two, since a stream subscribes again only once the
/// frames from before termd dropped it are handed out, and a new generation
/// is reported only with the new subscription's frames (a pull that got none
/// keeps the old one). So a different one than the last pull's means termd's
/// engine restarted in the same namespace instance and the stream rode it,
/// and this pull's frames start with the new subscription's repaint. 0 if
/// termd's `WELCOME` had none.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Pulled {
    pub frames: Vec<u8>,
    pub seq: u64,
    pub lagged: bool,
    pub closed: bool,
    pub generation: u64,
}

/// How long a stream keeps trying to subscribe again after termd dropped its
/// connection, before the stream fails. A pull that subscribes again near its
/// poll's end stops trying [`RESUBSCRIBE_PAST_POLL`] after it, so even an
/// attempt then (a 2s dial, a 5s handshake) answers within a caller's `next`
/// timeout (poll + 10s).
const RESUBSCRIBE_WINDOW: Duration = Duration::from_secs(8);
const RESUBSCRIBE_PAST_POLL: Duration = Duration::from_secs(2);

/// How long termd may take to answer a `subscribe`.
const SUBSCRIBE_REPLY_WAIT: Duration = Duration::from_secs(5);

/// The most scrollback rows a stream's first repaint asks termd for.
pub const MAX_HISTORY_ROWS: u32 = 10_000;

/// Relays terminals' screens, a stream per viewer. Clones share the streams.
#[derive(Clone)]
pub struct Relay {
    inner: Arc<Inner>,
}

#[cfg(feature = "testing")]
type PollWaitHook = Box<dyn Fn() + Send + Sync>;

struct ReapState {
    stopped: bool,
    generation: u64,
    #[cfg(feature = "testing")]
    parked: bool,
    #[cfg(feature = "testing")]
    sweeps: usize,
}

struct Inner {
    limits: Limits,
    streams: Mutex<HashMap<String, Arc<Entry>>>,
    reap_ctrl: Arc<(Mutex<ReapState>, Condvar)>,
    #[cfg(feature = "testing")]
    on_poll_wait: Mutex<Option<PollWaitHook>>,
}

impl Inner {
    /// Wakes `screen-reaper` so it recomputes its next expiry (or parks on
    /// `cv.wait()` when no `idle_reap` streams remain). Never call while
    /// holding `streams`, `sub`, `views`, or `idle`.
    fn notify_reaper(&self) {
        let (lock, cv) = &*self.reap_ctrl;
        let mut st = lock.lock().unwrap();
        st.generation = st.generation.wrapping_add(1);
        #[cfg(feature = "testing")]
        {
            st.parked = false;
        }
        cv.notify_all();
    }
}

impl Drop for Inner {
    fn drop(&mut self) {
        let (lock, cv) = &*self.reap_ctrl;
        lock.lock().unwrap().stopped = true;
        cv.notify_all();
    }
}

/// Nonblocking local socketpair used to wake a `poll()` in [`Sub::pull`]
/// immediately on `close` or `view`, with zero polling latency.
struct Wake {
    rx: UnixStream,
    tx: UnixStream,
}

impl Wake {
    fn new() -> io::Result<Self> {
        let (rx, tx) = UnixStream::pair()?;
        rx.set_nonblocking(true)?;
        tx.set_nonblocking(true)?;
        Ok(Self { rx, tx })
    }

    fn signal(&self) {
        use std::io::Write as _;
        let _ = (&self.tx).write(&[1u8]);
    }

    fn drain(&self) {
        let mut buf = [0u8; 64];
        while (&self.rx).read(&mut buf).is_ok_and(|n| n > 0) {}
    }

    fn fd(&self) -> libc::c_int {
        use std::os::fd::AsRawFd as _;
        self.rx.as_raw_fd()
    }
}

enum PendingControl {
    View {
        delta: Option<i64>,
        live: Option<bool>,
        reply: mpsc::SyncSender<Result<View>>,
    },
    Repaint {
        history_rows: u32,
        reply: mpsc::SyncSender<Result<()>>,
    },
}

struct ViewState {
    queue: VecDeque<PendingControl>,
    /// True while either `Relay::next` or a standalone control op (`view` /
    /// `repaint`) owns `Entry::sub` and promises to drain `queue` before
    /// clearing this flag.
    owner_running: bool,
    closing: bool,
}

struct OwnerGuard<'a> {
    entry: &'a Entry,
    released: bool,
}

impl<'a> OwnerGuard<'a> {
    fn new(entry: &'a Entry) -> Self {
        Self {
            entry,
            released: false,
        }
    }

    fn mark_released(&mut self) {
        self.released = true;
    }
}

impl Drop for OwnerGuard<'_> {
    fn drop(&mut self) {
        if !self.released {
            let mut vs = self.entry.views.lock().unwrap();
            vs.owner_running = false;
            self.entry.views_cv.notify_all();
        }
    }
}

struct IdleState {
    last_pull: Instant,
    /// Number of active `Relay::next` / standalone `Relay::view` calls on this
    /// stream. Strictly encloses `pulling`, `views.owner_running`, and `sub`.
    active: usize,
    /// Set by `reap_step` when it skips a busy `idle_reap` stream, so the last
    /// active caller notifies the reaper once it finishes instead of the reaper
    /// spinning on a zero timeout.
    reap_deferred: bool,
}

struct ActiveGuard<'a> {
    inner: &'a Inner,
    entry: &'a Entry,
}

impl<'a> ActiveGuard<'a> {
    fn new(inner: &'a Inner, entry: &'a Entry) -> Self {
        entry.idle.lock().unwrap().active += 1;
        Self { inner, entry }
    }
}

impl Drop for ActiveGuard<'_> {
    fn drop(&mut self) {
        let notify = {
            let mut st = self.entry.idle.lock().unwrap();
            st.active -= 1;
            self.entry.idle_reap && st.active == 0 && std::mem::take(&mut st.reap_deferred)
        };
        if notify && !self.entry.closing.load(Ordering::SeqCst) {
            self.inner.notify_reaper();
        }
    }
}

struct Entry {
    idle: Mutex<IdleState>,
    /// Whether the 60s idle reaper may close this stream (true for legacy
    /// callers without a viewer liveliness token; false for watched streams).
    idle_reap: bool,
    /// True while a `Relay::next` call owns this stream's pull loop.
    pulling: AtomicBool,
    /// Set by close: a pull waiting on the stream returns immediately.
    closing: AtomicBool,
    wake: Wake,
    views: Mutex<ViewState>,
    views_cv: Condvar,
    sub: Mutex<Sub>,
}

impl Entry {
    fn touch(&self) {
        self.idle.lock().unwrap().last_pull = Instant::now();
    }

    fn run_pending(sub: &mut Sub, req: PendingControl) {
        match req {
            PendingControl::View { delta, live, reply } => {
                let _ = reply.send(sub.view(delta, live));
            }
            PendingControl::Repaint {
                history_rows,
                reply,
            } => {
                let _ = reply.send(sub.repaint(history_rows));
            }
        }
    }

    /// Drains any pending `Op::View` / `Op::Repaint` requests while keeping
    /// ownership of `sub`.
    fn drain_pending_views(&self, sub: &mut Sub) {
        loop {
            let next = {
                let mut vs = self.views.lock().unwrap();
                if vs.closing {
                    vs.queue.clear();
                    return;
                }
                vs.queue.pop_front()
            };
            let Some(pv) = next else {
                break;
            };
            Self::run_pending(sub, pv);
        }
    }

    /// Drains all queued `Op::View` / `Op::Repaint` requests and atomically
    /// clears `owner_running` under `self.views` once the queue is empty, so a
    /// request pushed concurrently can never strand and never has to wait
    /// behind a subsequent pull. Returns `true` if `closing` was set.
    fn drain_and_release(&self, sub: &mut Sub, guard: &mut OwnerGuard<'_>) -> bool {
        loop {
            let pv = {
                let mut vs = self.views.lock().unwrap();
                if vs.closing {
                    vs.queue.clear();
                    vs.owner_running = false;
                    guard.mark_released();
                    self.views_cv.notify_all();
                    return true;
                }
                match vs.queue.pop_front() {
                    Some(pv) => pv,
                    None => {
                        vs.owner_running = false;
                        guard.mark_released();
                        self.views_cv.notify_all();
                        return false;
                    }
                }
            };
            Self::run_pending(sub, pv);
        }
    }

    fn mark_closing(&self) {
        self.closing.store(true, Ordering::SeqCst);
        let mut vs = self.views.lock().unwrap();
        vs.closing = true;
        vs.queue.clear();
        self.views_cv.notify_all();
        drop(vs);
        self.wake.signal();
    }
}

impl Default for Relay {
    fn default() -> Self {
        Self::new(Limits::default())
    }
}

impl Relay {
    /// A relay with no streams. A thread of its own closes the idle ones, for
    /// as long as the relay (or a clone) lives.
    pub fn new(limits: Limits) -> Self {
        let reap_ctrl = Arc::new((
            Mutex::new(ReapState {
                stopped: false,
                generation: 0,
                #[cfg(feature = "testing")]
                parked: false,
                #[cfg(feature = "testing")]
                sweeps: 0,
            }),
            Condvar::new(),
        ));
        let inner = Arc::new(Inner {
            limits,
            streams: Mutex::new(HashMap::new()),
            reap_ctrl: Arc::clone(&reap_ctrl),
            #[cfg(feature = "testing")]
            on_poll_wait: Mutex::new(None),
        });
        let weak = Arc::downgrade(&inner);
        let _ = std::thread::Builder::new()
            .name("screen-reaper".into())
            .spawn(move || reap(weak, reap_ctrl));
        Self { inner }
    }

    /// The relay's bounds.
    pub fn limits(&self) -> Limits {
        self.inner.limits
    }

    /// How many streams are open.
    pub fn len(&self) -> usize {
        self.inner.streams.lock().unwrap().len()
    }

    /// Whether no stream is open.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Whether `stream` is open.
    pub fn has(&self, stream: &str) -> bool {
        self.inner.streams.lock().unwrap().contains_key(stream)
    }

    /// Starts a stream of terminal `id` in termd namespace `ns`: a connection
    /// of its own, subscribed `watch`, `raw`, `lossy`, its first repaint with
    /// up to `history_rows` scrollback rows (at most [`MAX_HISTORY_ROWS`]).
    /// The frames wait for the first [`Relay::next`]. Subject to the idle
    /// reaper (for callers without a viewer liveliness token).
    pub fn open(&self, ns: &str, id: &str, history_rows: u32) -> Result<Opened> {
        self.open_for(ns, id, history_rows, "")
    }

    /// [`Relay::open`] identifying the viewer's device in `HELLO.client` as
    /// `rmuxai-screen/<device>`.
    pub fn open_for(&self, ns: &str, id: &str, history_rows: u32, device: &str) -> Result<Opened> {
        self.open_with_idle(ns, id, history_rows, device, true)
    }

    /// Starts a stream as [`Relay::open`] does, but exempt from the idle
    /// reaper because the caller's liveliness token controls its lifetime.
    pub fn open_watched(&self, ns: &str, id: &str, history_rows: u32) -> Result<Opened> {
        self.open_watched_for(ns, id, history_rows, "")
    }

    /// [`Relay::open_watched`] identifying the viewer's device in
    /// `HELLO.client` as `rmuxai-screen/<device>`.
    pub fn open_watched_for(
        &self,
        ns: &str,
        id: &str,
        history_rows: u32,
        device: &str,
    ) -> Result<Opened> {
        self.open_with_idle(ns, id, history_rows, device, false)
    }

    fn open_with_idle(
        &self,
        ns: &str,
        id: &str,
        history_rows: u32,
        device: &str,
        idle_reap: bool,
    ) -> Result<Opened> {
        self.check_room()?;
        let wake = Wake::new().map_err(|e| anyhow!("creating screen wakeup socket: {e}"))?;
        let client = format_client("rmuxai-screen", device);
        let sub = Sub::subscribe(ns, id, history_rows.min(MAX_HISTORY_ROWS), client)?;
        let opened = Opened {
            stream: random_id()?,
            handle: sub.handle,
            cols: sub.cols,
            rows: sub.rows,
            seq: sub.seq,
            instance: sub.instance.clone().unwrap_or_default(),
            generation: sub.generation,
        };
        let mut streams = self.inner.streams.lock().unwrap();
        if streams.len() >= self.inner.limits.max_streams {
            drop(streams);
            return Err(self.full());
        }
        streams.insert(
            opened.stream.clone(),
            Arc::new(Entry {
                idle: Mutex::new(IdleState {
                    last_pull: Instant::now(),
                    active: 0,
                    reap_deferred: false,
                }),
                idle_reap,
                pulling: AtomicBool::new(false),
                closing: AtomicBool::new(false),
                wake,
                views: Mutex::new(ViewState {
                    queue: VecDeque::new(),
                    owner_running: false,
                    closing: false,
                }),
                views_cv: Condvar::new(),
                sub: Mutex::new(sub),
            }),
        );
        drop(streams);
        if idle_reap {
            self.inner.notify_reaper();
        }
        Ok(opened)
    }

    fn check_room(&self) -> Result<()> {
        if self.len() >= self.inner.limits.max_streams {
            return Err(self.full());
        }
        Ok(())
    }

    fn full(&self) -> anyhow::Error {
        let l = self.inner.limits;
        anyhow!(
            "this host already serves {} screen streams, its most: close one, or wait for one nobody pulls to close after {}s",
            l.max_streams,
            l.idle.as_secs()
        )
    }

    /// Pulls `stream`'s next frames: waits up to the relay's `poll` for one
    /// (returning none then), then takes what else termd has ready, up to
    /// `max_bytes` (0: the relay's most, which also caps it). A frame larger
    /// than that goes alone. `stop` ends the wait early (the server is
    /// stopping); callers that flip `stop()` to `true` without closing the
    /// stream must call [`Relay::wake`] (or [`Relay::wake_all`]) to wake a
    /// waiting pull immediately, since pulls wait on the socket and wake pipe
    /// for the full remaining `poll` with no slicing. A stream whose terminal
    /// closed, or that failed, is gone after this pull.
    pub fn next(&self, stream: &str, max_bytes: usize, stop: &dyn Fn() -> bool) -> Result<Pulled> {
        let limits = self.inner.limits;
        let entry = self
            .inner
            .streams
            .lock()
            .unwrap()
            .get(stream)
            .cloned()
            .ok_or_else(|| {
                anyhow!(
                    "no screen stream {}: it closed, or nobody pulled it for {}s",
                    quote(stream),
                    limits.idle.as_secs()
                )
            })?;
        let _active_guard = ActiveGuard::new(&self.inner, &entry);
        if entry
            .pulling
            .compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
            .is_err()
        {
            bail!("screen stream {} already has a pull waiting", quote(stream));
        }
        struct PullGuard<'a>(&'a AtomicBool);
        impl Drop for PullGuard<'_> {
            fn drop(&mut self) {
                self.0.store(false, Ordering::SeqCst);
            }
        }
        let pull_guard = PullGuard(&entry.pulling);
        {
            let mut vs = entry.views.lock().unwrap();
            while vs.owner_running && !vs.closing {
                vs = entry.views_cv.wait(vs).unwrap();
            }
            if vs.closing {
                bail!("screen stream {} closed", quote(stream));
            }
            vs.owner_running = true;
        }
        let mut owner_guard = OwnerGuard::new(&entry);
        let mut sub = entry.sub.lock().unwrap();
        let max = match max_bytes {
            0 => limits.max_bytes,
            n => n.min(limits.max_bytes),
        };
        entry.touch();
        let res = sub.pull(max, limits.poll, stop, &entry, &self.inner);
        entry.touch();
        let mut closed_by_us = entry.closing.load(Ordering::SeqCst);
        let sub_closed = sub.closed;
        if res.is_err() || sub_closed || closed_by_us {
            entry.closing.store(true, Ordering::SeqCst);
            {
                let mut vs = entry.views.lock().unwrap();
                vs.closing = true;
                vs.queue.clear();
                vs.owner_running = false;
                owner_guard.mark_released();
                entry.views_cv.notify_all();
            }
            sub.conn = None;
            drop(sub);
            drop(pull_guard);
            self.remove(stream, &entry);
        } else {
            if entry.drain_and_release(&mut sub, &mut owner_guard) {
                closed_by_us = true;
                sub.conn = None;
                drop(sub);
                drop(pull_guard);
                self.remove(stream, &entry);
            } else {
                drop(sub);
                drop(pull_guard);
            }
        }
        match res {
            Ok(p) if closed_by_us && !stop() && p.frames.is_empty() => {
                bail!("screen stream {} closed", quote(stream));
            }
            r => r,
        }
    }

    fn enqueue_control<T>(
        &self,
        stream: &str,
        make: impl FnOnce(mpsc::SyncSender<Result<T>>) -> PendingControl,
    ) -> Result<T> {
        let limits = self.inner.limits;
        let entry = self
            .inner
            .streams
            .lock()
            .unwrap()
            .get(stream)
            .cloned()
            .ok_or_else(|| {
                anyhow!(
                    "no screen stream {}: it closed, or nobody pulled it for {}s",
                    quote(stream),
                    limits.idle.as_secs()
                )
            })?;
        let (tx, rx) = mpsc::sync_channel(1);
        let mut active_guard = Some(ActiveGuard::new(&self.inner, &entry));
        let run_ourselves = {
            let mut vs = entry.views.lock().unwrap();
            if vs.closing {
                bail!("screen stream {} closed", quote(stream));
            }
            vs.queue.push_back(make(tx));
            if vs.owner_running {
                false
            } else {
                vs.owner_running = true;
                true
            }
        };
        if run_ourselves {
            let mut owner_guard = OwnerGuard::new(&entry);
            let mut sub = entry.sub.lock().unwrap();
            entry.touch();
            let _ = entry.drain_and_release(&mut sub, &mut owner_guard);
            entry.touch();
            drop(sub);
            drop(owner_guard);
            drop(active_guard);
        } else {
            drop(active_guard.take());
            entry.wake.signal();
        }
        rx.recv()
            .unwrap_or_else(|_| Err(anyhow!("screen stream {} closed", quote(stream))))
    }

    /// Adjusts `stream`'s per-subscriber scrollback view (`Op::View`),
    /// returning the new `(offset, max)`. Never blocks behind a waiting
    /// [`Relay::next`] pull: when a pull (or another control op) owns the
    /// connection, it queues the view and wakes the pull immediately; otherwise
    /// it claims exclusive ownership under the view-state lock and runs the
    /// queue itself.
    pub fn view(&self, stream: &str, delta: Option<i64>, live: Option<bool>) -> Result<View> {
        self.enqueue_control(stream, |reply| PendingControl::View { delta, live, reply })
    }

    /// Requests a fresh `REPAINT` frame on `stream`'s termd subscription
    /// (`Op::Repaint`), delivered in order on subsequent [`Relay::next`] pulls.
    /// `history_rows` is clamped to [`MAX_HISTORY_ROWS`] (0 for none). Never
    /// blocks behind a waiting [`Relay::next`] pull: queues and signals
    /// `entry.wake`, mirroring [`Relay::view`].
    pub fn repaint(&self, stream: &str, history_rows: u32) -> Result<()> {
        self.enqueue_control(stream, |reply| PendingControl::Repaint {
            history_rows,
            reply,
        })
    }

    /// Wakes any [`Relay::next`] pull currently waiting on `stream` (for
    /// example when the caller's `stop` predicate becomes true). Non-blocking.
    pub fn wake(&self, stream: &str) {
        let entry = self.inner.streams.lock().unwrap().get(stream).cloned();
        if let Some(e) = entry {
            e.wake.signal();
        }
    }

    /// Wakes every open stream's waiting [`Relay::next`] pull. Non-blocking.
    pub fn wake_all(&self) {
        let entries: Vec<Arc<Entry>> = self
            .inner
            .streams
            .lock()
            .unwrap()
            .values()
            .cloned()
            .collect();
        for e in entries {
            e.wake.signal();
        }
    }

    /// Closes `stream`; one already gone is no error. A pull waiting on it
    /// returns immediately and drops its termd connection.
    pub fn close(&self, stream: &str) {
        let entry = self.inner.streams.lock().unwrap().remove(stream);
        if let Some(e) = entry {
            e.mark_closing();
            if e.idle_reap {
                self.inner.notify_reaper();
            }
        }
    }

    /// Closes every open stream immediately.
    pub fn close_all(&self) {
        let entries: Vec<Arc<Entry>> = self
            .inner
            .streams
            .lock()
            .unwrap()
            .drain()
            .map(|(_, e)| e)
            .collect();
        let mut any_legacy = false;
        for e in entries {
            any_legacy |= e.idle_reap;
            e.mark_closing();
        }
        if any_legacy {
            self.inner.notify_reaper();
        }
    }

    /// Runs one idle-reap sweep immediately, returning how many streams were
    /// closed. Test helper (enabled by feature `testing`).
    #[cfg(feature = "testing")]
    pub fn reap_now(&self) -> usize {
        reap_step(&self.inner).0
    }

    /// Moves `stream`'s `last_pull` back by `age`, so tests can drive the idle
    /// reaper deterministically without waiting on wall-clock timers.
    #[cfg(feature = "testing")]
    pub fn backdate_last_pull(&self, stream: &str, age: Duration) {
        if let Some(e) = self.inner.streams.lock().unwrap().get(stream).cloned() {
            let mut idle = e.idle.lock().unwrap();
            idle.last_pull = Instant::now().checked_sub(age).unwrap_or(idle.last_pull);
        }
    }

    /// Waits up to `timeout` for `screen-reaper` to process all pending
    /// notifications and park on `cv.wait()` with no timer armed.
    #[cfg(feature = "testing")]
    pub fn wait_reaper_parked(&self, timeout: Duration) -> bool {
        let (lock, cv) = &*self.inner.reap_ctrl;
        let deadline = Instant::now() + timeout;
        let mut st = lock.lock().unwrap();
        while !st.parked && !st.stopped {
            let rem = deadline.saturating_duration_since(Instant::now());
            if rem.is_zero() {
                return false;
            }
            let (next_st, _) = cv.wait_timeout(st, rem).unwrap();
            st = next_st;
        }
        st.parked
    }

    /// Number of sweeps `screen-reaper` has executed since relay creation.
    #[cfg(feature = "testing")]
    pub fn reaper_sweeps(&self) -> usize {
        self.inner.reap_ctrl.0.lock().unwrap().sweeps
    }

    /// Wakes `screen-reaper` immediately so tests can drive a sweep after
    /// [`Relay::backdate_last_pull`] without waiting on wall-clock timers.
    #[cfg(feature = "testing")]
    pub fn wake_reaper(&self) {
        self.inner.notify_reaper();
    }

    /// Installs a callback invoked immediately before `Sub::pull` enters
    /// `poll_readable`, so tests can synchronize on a pull truly waiting.
    #[cfg(feature = "testing")]
    pub fn set_on_poll_wait(&self, hook: Option<impl Fn() + Send + Sync + 'static>) {
        *self.inner.on_poll_wait.lock().unwrap() = hook.map(|f| Box::new(f) as PollWaitHook);
    }

    fn remove(&self, stream: &str, entry: &Arc<Entry>) {
        let removed_legacy = {
            let mut streams = self.inner.streams.lock().unwrap();
            if streams.get(stream).is_some_and(|e| Arc::ptr_eq(e, entry)) {
                streams.remove(stream);
                entry.idle_reap
            } else {
                false
            }
        };
        if removed_legacy {
            self.inner.notify_reaper();
        }
    }
}

fn reap_step(inner: &Inner) -> (usize, Option<Instant>) {
    let idle = inner.limits.idle;
    let now = Instant::now();
    let mut reaped = Vec::new();
    let mut next_deadline: Option<Instant> = None;
    inner.streams.lock().unwrap().retain(|_, e| {
        if !e.idle_reap {
            return true;
        }
        let mut idle_st = e.idle.lock().unwrap();
        // An active pull or standalone view strictly encloses `pulling`,
        // `owner_running`, and `sub`. Defer reaping until it finishes so we
        // never spin with a zero wait while a legacy call outlives `idle`.
        if idle_st.active > 0 {
            idle_st.reap_deferred = true;
            return true;
        }
        if now.saturating_duration_since(idle_st.last_pull) >= idle {
            if e.sub.try_lock().is_ok() {
                reaped.push(Arc::clone(e));
                return false;
            }
            idle_st.reap_deferred = true;
            return true;
        }
        if let Some(expiry) = idle_st.last_pull.checked_add(idle) {
            next_deadline = Some(match next_deadline {
                Some(cur) => cur.min(expiry),
                None => expiry,
            });
        }
        true
    });
    let count = reaped.len();
    for e in reaped {
        e.mark_closing();
    }
    (count, next_deadline)
}

/// Closes the legacy streams nobody pulled for the idle time, until the relay
/// goes. Parks on `cv.wait()` with no timeout whenever zero `idle_reap` streams
/// need a timer, and waits only until the earliest expiry otherwise.
fn reap(weak: Weak<Inner>, ctrl: Arc<(Mutex<ReapState>, Condvar)>) {
    let (lock, cv) = &*ctrl;
    loop {
        let gen_before = {
            let st = lock.lock().unwrap();
            if st.stopped {
                return;
            }
            st.generation
        };
        let Some(inner) = weak.upgrade() else {
            return;
        };
        let (_, next_deadline) = reap_step(&inner);
        drop(inner);

        let mut st = lock.lock().unwrap();
        #[cfg(feature = "testing")]
        {
            st.sweeps += 1;
        }
        loop {
            if st.stopped {
                return;
            }
            if st.generation != gen_before {
                break;
            }
            match next_deadline {
                None => {
                    #[cfg(feature = "testing")]
                    {
                        st.parked = true;
                        cv.notify_all();
                    }
                    st = cv.wait(st).unwrap();
                    #[cfg(feature = "testing")]
                    {
                        st.parked = false;
                    }
                }
                Some(deadline) => {
                    let wait = deadline.saturating_duration_since(Instant::now());
                    if wait.is_zero() {
                        break;
                    }
                    let (next_st, result) = cv.wait_timeout(st, wait).unwrap();
                    st = next_st;
                    if result.timed_out() {
                        break;
                    }
                }
            }
        }
    }
}

/// One stream's subscription.
struct Sub {
    ns: String,
    id: String,
    /// `HELLO.client` name (`rmuxai-screen/<device>`), reused across reconnects.
    client: String,
    conn: Option<g3d::Client>,
    /// The namespace's identity when the stream opened (PROTOCOL.md
    /// "Restarts": the same instance means the same terminals).
    instance: Option<String>,
    /// The brain generation of the frames handed out so far, from termd's
    /// `WELCOME` (0 if absent).
    generation: u64,
    /// The generation of a subscription made again after termd dropped the
    /// connection, until its first frame is handed out: so a pull reports
    /// the new generation only with the new subscription's frames.
    next_generation: Option<u64>,
    handle: u32,
    cols: u16,
    rows: u16,
    /// Where output continues after the frames handed out so far.
    seq: u64,
    /// Frames read but not yet handed out.
    queue: VecDeque<Frame>,
    closed: bool,
    /// Why the connection went, when it went with frames still to hand out:
    /// the next pull subscribes again.
    lost: Option<String>,
    /// Why the connection failed, when it failed with frames still to hand
    /// out: the next pull fails with it.
    failed: Option<String>,
}

impl Sub {
    fn subscribe(ns: &str, id: &str, history_rows: u32, client: String) -> Result<Sub> {
        let (conn, reply, backlog) =
            subscribe(ns, id, history_rows, SUBSCRIBE_REPLY_WAIT, &client)?;
        Ok(Sub {
            ns: ns.to_owned(),
            id: id.to_owned(),
            client,
            instance: conn.welcome.instance.clone(),
            generation: conn.welcome.generation.unwrap_or(0),
            next_generation: None,
            conn: Some(conn),
            handle: reply.handle,
            cols: reply.cols,
            rows: reply.rows,
            seq: reply.seq,
            queue: backlog.into(),
            closed: false,
            lost: None,
            failed: None,
        })
    }

    fn view(&mut self, delta: Option<i64>, live: Option<bool>) -> Result<View> {
        if self.closed {
            bail!("terminal {} closed", quote(&self.id));
        }
        let Some(conn) = self.conn.as_mut() else {
            bail!("termd stream connection is reconnecting");
        };
        let prev_read = conn
            .stream()
            .read_timeout()
            .map_err(|e| anyhow!("termd connection: {e}"))?;
        let prev_write = conn
            .stream()
            .write_timeout()
            .map_err(|e| anyhow!("termd connection: {e}"))?;
        conn.set_read_timeout(Some(SUBSCRIBE_REPLY_WAIT))
            .and_then(|()| conn.stream().set_write_timeout(Some(SUBSCRIBE_REPLY_WAIT)))
            .map_err(|e| anyhow!("termd connection: {e}"))?;
        let res = conn.request::<g3d_wire::ViewReply>(g3d_wire::Op::View(g3d_wire::View {
            handle: self.handle,
            delta,
            live,
        }));
        let _ = conn.set_read_timeout(prev_read);
        let _ = conn.stream().set_write_timeout(prev_write);
        self.queue.extend(conn.take_backlog());
        match res {
            Ok(r) => Ok(View {
                offset: r.offset,
                max: r.max,
            }),
            Err(g3d::ClientError::Wire(we)) if we.code == g3d_wire::code::RESTART => {
                self.conn = None;
                self.lost = Some(format!("termd: {we}"));
                bail!("termd restarted during view: {we}");
            }
            Err(g3d::ClientError::Wire(we)) => {
                Err(anyhow::Error::new(we).context("termd refused view"))
            }
            Err(g3d::ClientError::Io(e)) => {
                let why = e.to_string();
                self.conn = None;
                self.lost = Some(why.clone());
                bail!("termd dropped connection during view ({why})");
            }
            Err(e) => {
                let why = e.to_string();
                self.conn = None;
                self.lost = Some(why.clone());
                bail!("termd view failed: {why}");
            }
        }
    }

    fn repaint(&mut self, history_rows: u32) -> Result<()> {
        if self.closed {
            bail!("terminal {} closed", quote(&self.id));
        }
        let Some(conn) = self.conn.as_mut() else {
            bail!("termd stream connection is reconnecting");
        };
        let prev_read = conn
            .stream()
            .read_timeout()
            .map_err(|e| anyhow!("termd connection: {e}"))?;
        let prev_write = conn
            .stream()
            .write_timeout()
            .map_err(|e| anyhow!("termd connection: {e}"))?;
        conn.set_read_timeout(Some(SUBSCRIBE_REPLY_WAIT))
            .and_then(|()| conn.stream().set_write_timeout(Some(SUBSCRIBE_REPLY_WAIT)))
            .map_err(|e| anyhow!("termd connection: {e}"))?;
        let history_rows = history_rows.min(MAX_HISTORY_ROWS);
        let res = conn.request::<g3d_wire::Empty>(g3d_wire::Op::Repaint(g3d_wire::RepaintOp {
            handle: self.handle,
            history_rows: (history_rows > 0).then_some(history_rows),
        }));
        let _ = conn.set_read_timeout(prev_read);
        let _ = conn.stream().set_write_timeout(prev_write);
        self.queue.extend(conn.take_backlog());
        match res {
            Ok(_) => Ok(()),
            Err(g3d::ClientError::Wire(we)) if we.code == g3d_wire::code::RESTART => {
                self.conn = None;
                self.lost = Some(format!("termd: {we}"));
                bail!("termd restarted during repaint: {we}");
            }
            Err(g3d::ClientError::Wire(we)) => {
                Err(anyhow::Error::new(we).context("termd refused repaint"))
            }
            Err(g3d::ClientError::Io(e)) => {
                let why = e.to_string();
                self.conn = None;
                self.lost = Some(why.clone());
                bail!("termd dropped connection during repaint ({why})");
            }
            Err(e) => {
                let why = e.to_string();
                self.conn = None;
                self.lost = Some(why.clone());
                bail!("termd repaint failed: {why}");
            }
        }
    }

    fn pull(
        &mut self,
        max: usize,
        poll: Duration,
        stop: &dyn Fn() -> bool,
        entry: &Entry,
        inner: &Inner,
    ) -> Result<Pulled> {
        if let Some(e) = self.failed.take() {
            bail!("{e}");
        }
        let stop_or_closing = || stop() || entry.closing.load(Ordering::SeqCst);
        let deadline = Instant::now() + poll;
        let mut out = Vec::new();
        let mut lagged = false;
        #[cfg(not(feature = "testing"))]
        let _ = inner;
        while !self.closed {
            entry.drain_pending_views(self);
            if stop_or_closing() && out.is_empty() {
                break;
            }
            let f = match self.queue.pop_front() {
                Some(f) => f,
                None => {
                    let Some(conn) = self.conn.as_mut() else {
                        if !out.is_empty() {
                            break;
                        }
                        if stop_or_closing() {
                            break;
                        }
                        let why = self.lost.take().unwrap_or_default();
                        let until = (Instant::now() + RESUBSCRIBE_WINDOW)
                            .min(deadline + RESUBSCRIBE_PAST_POLL);
                        if !self.resubscribe(&why, &stop_or_closing, &entry.wake, until)? {
                            // Stopped first: the next pull tries again.
                            self.lost = Some(why);
                            break;
                        }
                        continue;
                    };
                    match read_one(conn) {
                        Got::Frame(f) => f,
                        Got::Nothing if !out.is_empty() => break,
                        Got::Nothing => {
                            let left = deadline.saturating_duration_since(Instant::now());
                            if left.is_zero() || stop_or_closing() {
                                break;
                            }
                            #[cfg(feature = "testing")]
                            if let Some(cb) = &*inner.on_poll_wait.lock().unwrap() {
                                cb();
                            }
                            if let Err(e) = poll_readable(conn.stream(), &entry.wake, left) {
                                return Err(anyhow!("polling termd connection: {e}"));
                            }
                            continue;
                        }
                        Got::Lost(why) => {
                            self.conn = None;
                            self.lost = Some(why);
                            continue;
                        }
                        Got::Failed(e) => {
                            if out.is_empty() {
                                return Err(e);
                            }
                            // Hand out what came first; the next pull fails.
                            self.conn = None;
                            self.failed = Some(format!("{e:#}"));
                            break;
                        }
                    }
                }
            };
            if !matches!(f.ty, ty::OUTPUT | ty::REPAINT | ty::EVENT) || f.stream != self.handle {
                continue;
            }
            let bytes = encode_verbatim(&f);
            if !out.is_empty() && out.len() + bytes.len() > max {
                self.queue.push_front(f);
                break;
            }
            if let Some(g) = self.next_generation.take() {
                self.generation = g;
            }
            self.note(&f, &mut lagged);
            out.extend_from_slice(&bytes);
        }
        Ok(self.pulled(out, lagged))
    }

    fn pulled(&self, frames: Vec<u8>, lagged: bool) -> Pulled {
        Pulled {
            frames,
            seq: self.seq,
            lagged,
            closed: self.closed,
            generation: self.generation,
        }
    }

    /// Follows a frame handed out: where output continues, a resync, the end.
    fn note(&mut self, f: &Frame, lagged: &mut bool) {
        match f.ty {
            ty::OUTPUT => {
                if let Some((seq, bytes)) = frame::parse_output(&f.payload) {
                    self.seq = seq + bytes.len() as u64;
                }
            }
            ty::REPAINT => {
                if let Some((head, _)) = frame::parse_repaint(&f.payload) {
                    self.seq = head.seq;
                    self.cols = head.cols;
                    self.rows = head.rows;
                }
            }
            ty::EVENT => match serde_json::from_slice::<g3d_wire::Event>(&f.payload) {
                Ok(g3d_wire::Event::Lagged { seq, .. }) => {
                    *lagged = true;
                    self.seq = seq;
                }
                Ok(g3d_wire::Event::Exit { seq, .. }) => self.seq = self.seq.max(seq),
                Ok(g3d_wire::Event::Closed { .. }) => self.closed = true,
                _ => {}
            },
            _ => {}
        }
    }

    /// Subscribes again after termd dropped the connection (`why`), as
    /// PROTOCOL.md "Restarts" says: by id, in the same namespace instance,
    /// for the same handle. The new subscription starts with a repaint (no
    /// scrollback: the viewer has it). It retries only what may pass (a
    /// restarting engine, a dropped or slow connection), until `until`; what
    /// means the terminal or namespace is gone, or termd can't serve this,
    /// fails at once. Returns false when `stop` came first.
    fn resubscribe(
        &mut self,
        why: &str,
        stop: &dyn Fn() -> bool,
        wake: &Wake,
        until: Instant,
    ) -> Result<bool> {
        let mut delay = Duration::from_millis(50);
        loop {
            let wake_at = Instant::now() + delay;
            while Instant::now() < wake_at {
                if stop() {
                    return Ok(false);
                }
                poll_wake(wake, wake_at.saturating_duration_since(Instant::now()));
            }
            let wait = until
                .saturating_duration_since(Instant::now())
                .clamp(Duration::from_millis(100), SUBSCRIBE_REPLY_WAIT);
            let err = match subscribe(&self.ns, &self.id, 0, wait, &self.client) {
                Ok((conn, reply, backlog)) => {
                    if self.instance.is_some() && conn.welcome.instance != self.instance {
                        bail!(
                            "termd's namespace {} started over as a new one ({why}): terminal {} isn't the one this stream showed",
                            quote(&self.ns),
                            quote(&self.id)
                        );
                    }
                    if reply.handle != self.handle {
                        bail!(
                            "terminal {} came back as handle {}, not {} ({why})",
                            quote(&self.id),
                            reply.handle,
                            self.handle
                        );
                    }
                    // Reported once the new subscription's first frame is
                    // handed out (`next_generation`), never on a pull without it.
                    self.next_generation = conn.welcome.generation;
                    self.conn = Some(conn);
                    self.queue.extend(backlog);
                    return Ok(true);
                }
                Err(e) if is_wire_code(&e, g3d_wire::code::NO_TERMINAL) || is_not_running(&e) => {
                    bail!(
                        "terminal {} is gone: termd dropped this stream's connection ({why}) and no longer has it ({e:#})",
                        quote(&self.id)
                    );
                }
                Err(e) if !may_pass(&e) => {
                    return Err(e.context(format!(
                        "termd dropped this stream's connection ({why}), and subscribing to terminal {} again failed",
                        quote(&self.id)
                    )));
                }
                Err(e) => e,
            };
            if Instant::now() >= until {
                return Err(err.context(format!(
                    "termd dropped this stream's connection ({why}), and subscribing to terminal {} again kept failing",
                    quote(&self.id)
                )));
            }
            delay = (delay * 2).min(Duration::from_secs(2));
        }
    }
}

/// termd's `subscribe` reply.
#[derive(serde::Deserialize)]
struct SubReply {
    handle: u32,
    seq: u64,
    cols: u16,
    rows: u16,
}

/// Whether a failed subscribe may pass if tried again: termd restarting or
/// busy, or the connection dropped or slow.
pub(crate) fn may_pass(e: &anyhow::Error) -> bool {
    use g3d_wire::code::{BRAIN_FAILED, BUSY, NO_DESCRIPTORS, RESTART};
    if [RESTART, BRAIN_FAILED, BUSY, NO_DESCRIPTORS]
        .iter()
        .any(|c| is_wire_code(e, c))
    {
        return true;
    }
    e.chain().any(|c| {
        c.downcast_ref::<crate::wire::DialError>().is_some()
            || c.downcast_ref::<io::Error>().is_some_and(|ioe| {
                matches!(
                    ioe.kind(),
                    io::ErrorKind::UnexpectedEof
                        | io::ErrorKind::ConnectionReset
                        | io::ErrorKind::ConnectionAborted
                        | io::ErrorKind::BrokenPipe
                        | io::ErrorKind::TimedOut
                        | io::ErrorKind::WouldBlock
                        | io::ErrorKind::Interrupted
                )
            })
    })
}

/// Dials `ns` and subscribes to terminal `id` as a lossy raw watcher, waiting
/// up to `reply_wait` for termd's reply. Returns the connection, termd's
/// reply, and any frames that came before it.
fn subscribe(
    ns: &str,
    id: &str,
    history_rows: u32,
    reply_wait: Duration,
    client: &str,
) -> Result<(g3d::Client, SubReply, Vec<Frame>)> {
    let mut conn = match dial_namespace_as(ns, true, client) {
        Ok(c) => c,
        Err(e) if is_not_running(&e) => {
            return Err(e.context(format!(
                "terminal {} not found: no termd runs in namespace {}",
                quote(id),
                quote(ns)
            )));
        }
        Err(e) => return Err(e),
    };
    conn.set_read_timeout(Some(reply_wait))
        .map_err(|e| anyhow!("termd connection: {e}"))?;
    if !conn.welcome.features.iter().any(|f| f == "raw") {
        bail!(
            "termd daemon {} lacks feature \"raw\"; upgrade g3d-termd",
            conn.welcome.daemon
        );
    }
    let reply: SubReply = match request(
        &mut conn,
        g3d_wire::Op::Subscribe(g3d_wire::Subscribe {
            id: id.to_owned(),
            mode: g3d_wire::Mode::Raw,
            role: g3d_wire::Role::Watch,
            history_rows: (history_rows > 0).then_some(history_rows),
            flow: Some(g3d_wire::Flow::Lossy),
            cols: None,
            rows: None,
            if_vacant: None,
            transient: None,
            lease: None,
            viewport: None,
            state_events: None,
            suspended: None,
            last_created_at: None,
        }),
    ) {
        Ok(r) => r,
        Err(e) if is_wire_code(&e, g3d_wire::code::NO_TERMINAL) => {
            let inst = conn
                .welcome
                .instance
                .as_deref()
                .filter(|s| !s.is_empty())
                .map(|s| format!(" (namespace instance {s})"))
                .unwrap_or_default();
            return Err(e.context(format!("terminal {} not found{inst}", quote(id))));
        }
        Err(e) => return Err(e.context(format!("subscribing to terminal {}", quote(id)))),
    };
    let backlog = conn.take_backlog();
    Ok((conn, reply, backlog))
}

enum Got {
    Frame(Frame),
    /// Nothing came in time.
    Nothing,
    /// termd closed the connection, or said its engine restarts: subscribe
    /// again.
    Lost(String),
    /// termd refused, or sent what can't be read.
    Failed(anyhow::Error),
}

/// Reads one frame from `conn` without blocking (what is already buffered in
/// the decoder or kernel socket buffer).
fn read_one(conn: &mut g3d::Client) -> Got {
    if let Err(e) = conn.stream().set_nonblocking(true) {
        return Got::Failed(anyhow!("termd connection: {e}"));
    }
    let res = conn.read_frame();
    let _ = conn.stream().set_nonblocking(false);
    match res {
        Ok(f) => Got::Frame(f),
        Err(g3d::ClientError::Io(e))
            if matches!(
                e.kind(),
                io::ErrorKind::WouldBlock | io::ErrorKind::TimedOut | io::ErrorKind::Interrupted
            ) =>
        {
            Got::Nothing
        }
        Err(g3d::ClientError::Io(e))
            if matches!(
                e.kind(),
                io::ErrorKind::UnexpectedEof
                    | io::ErrorKind::ConnectionReset
                    | io::ErrorKind::ConnectionAborted
                    | io::ErrorKind::BrokenPipe
            ) =>
        {
            Got::Lost(format!("{e}"))
        }
        Err(g3d::ClientError::Wire(we)) if we.code == g3d_wire::code::RESTART => {
            Got::Lost(format!("termd: {we}"))
        }
        Err(g3d::ClientError::Wire(we)) => {
            Got::Failed(anyhow::Error::new(we).context("termd ended this stream's connection"))
        }
        Err(e) => Got::Failed(anyhow!("termd connection: {e}")),
    }
}

/// Waits up to `wait` until either `sock` or `wake` is readable. Drains `wake`
/// if it fired.
fn poll_readable(sock: &UnixStream, wake: &Wake, wait: Duration) -> io::Result<()> {
    use std::os::fd::AsRawFd as _;
    let mut fds = [
        libc::pollfd {
            fd: sock.as_raw_fd(),
            events: libc::POLLIN,
            revents: 0,
        },
        libc::pollfd {
            fd: wake.fd(),
            events: libc::POLLIN,
            revents: 0,
        },
    ];
    let ms = libc::c_int::try_from(wait.as_millis().max(1)).unwrap_or(libc::c_int::MAX);
    // SAFETY: `fds` is a valid 2-element pollfd array for open descriptors we hold.
    let rc = unsafe { libc::poll(fds.as_mut_ptr(), fds.len() as libc::nfds_t, ms) };
    if rc < 0 {
        let e = io::Error::last_os_error();
        if e.kind() == io::ErrorKind::Interrupted {
            return Ok(());
        }
        return Err(e);
    }
    if fds[1].revents != 0 {
        wake.drain();
    }
    Ok(())
}

/// Waits up to `wait` on `wake` alone (used during bounded resubscribe backoff
/// so close or cancellation ends the wait immediately without 50 ms slicing).
fn poll_wake(wake: &Wake, wait: Duration) {
    let deadline = Instant::now() + wait;
    loop {
        let left = deadline.saturating_duration_since(Instant::now());
        if left.is_zero() {
            return;
        }
        let mut pfd = libc::pollfd {
            fd: wake.fd(),
            events: libc::POLLIN,
            revents: 0,
        };
        let ms = libc::c_int::try_from(left.as_millis().max(1)).unwrap_or(libc::c_int::MAX);
        // SAFETY: `pfd` references `wake`'s open non-blocking socketpair fd.
        let rc = unsafe { libc::poll(&mut pfd, 1, ms) };
        if rc < 0 {
            if io::Error::last_os_error().kind() == io::ErrorKind::Interrupted {
                continue;
            }
            return;
        }
        if rc > 0 {
            wake.drain();
        }
        return;
    }
}

/// Lists live terminals in namespace `ns` on this host, or across every live
/// termd socket in this host's socket dir when `ns == "*"`. When
/// `allow_non_agent` is false, only `agents_ns` is served (an explicit request
/// for any other namespace is refused, and `"*"` returns only `agents_ns`).
/// Never auto-starts a daemon.
pub fn list_terminals(
    ns: &str,
    allow_non_agent: bool,
    agents_ns: &str,
) -> Result<Vec<TerminalInfo>> {
    let agents_ns = if agents_ns.is_empty() {
        crate::client::DEFAULT_NAMESPACE
    } else {
        agents_ns
    };
    list_terminals_with_allowed(ns, allow_non_agent, &[agents_ns.to_string()])
}

/// Lists terminals in `ns` (or all running namespaces when `ns == "*"`). When
/// `allow_non_agent` is false, only namespaces listed in
/// `allowed_agent_namespaces` are permitted (and each must pass
/// [`agent_base::config::validate_termd_namespace`] unless it is the host's
/// configured primary agents namespace).
pub fn list_terminals_with_allowed(
    ns: &str,
    allow_non_agent: bool,
    allowed_agent_namespaces: &[String],
) -> Result<Vec<TerminalInfo>> {
    check_test_server()?;
    let is_allowed = |cand: &str| -> bool {
        if allow_non_agent {
            return true;
        }
        if allowed_agent_namespaces.is_empty() {
            return cand == crate::client::DEFAULT_NAMESPACE;
        }
        allowed_agent_namespaces.iter().enumerate().any(|(i, a)| {
            let eff = if a.is_empty() {
                crate::client::DEFAULT_NAMESPACE
            } else {
                a.as_str()
            };
            eff == cand && (i == 0 || agent_base::config::validate_termd_namespace(cand).is_ok())
        })
    };
    if ns != "*" {
        validate_termd_name("termd namespace", ns)?;
        if !is_allowed(ns) {
            bail!(
                "refused: this host doesn't serve non-agent namespace {} over the bus (enable with: agent bus restart --non-agent-namespaces on)",
                quote(ns)
            );
        }
        return list_one_namespace(ns, false);
    }
    let dir = socket_dir();
    if let Err(err) = check_socket_dir(&dir) {
        if err.chain().any(|e| {
            e.downcast_ref::<io::Error>()
                .is_some_and(|ioe| ioe.kind() == io::ErrorKind::NotFound)
        }) {
            return Ok(Vec::new());
        }
        return Err(err);
    }
    let entries = match std::fs::read_dir(&dir) {
        Ok(rd) => rd,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(e) => return Err(e.into()),
    };
    let mut namespaces = Vec::new();
    for entry in entries.flatten() {
        let name = entry.file_name();
        let Some(s) = name.to_str() else {
            continue;
        };
        let Some(ns_name) = s
            .strip_prefix("termd-")
            .and_then(|r| r.strip_suffix(".sock"))
        else {
            continue;
        };
        if validate_termd_name("termd namespace", ns_name).is_err() {
            continue;
        }
        if !is_allowed(ns_name) {
            continue;
        }
        namespaces.push(ns_name.to_owned());
    }
    namespaces.sort();
    namespaces.dedup();
    let mut out = Vec::new();
    for ns_name in namespaces {
        out.extend(list_one_namespace(&ns_name, true)?);
    }
    out.sort_by(|a, b| a.ns.cmp(&b.ns).then_with(|| a.id.cmp(&b.id)));
    Ok(out)
}

fn list_one_namespace(ns: &str, skip_broken: bool) -> Result<Vec<TerminalInfo>> {
    let mut conn = match dial_namespace_as(ns, true, "rmuxai-screen") {
        Ok(c) => c,
        Err(e) if is_not_running(&e) => return Ok(Vec::new()),
        Err(e)
            if skip_broken
                && (is_wire_code(&e, g3d_wire::code::EXITING)
                    || is_wire_code(&e, g3d_wire::code::BRAIN_FAILED)) =>
        {
            return Ok(Vec::new());
        }
        Err(e) => return Err(e),
    };
    let instance = conn.welcome.instance.clone().unwrap_or_default();
    let generation = conn.welcome.generation.unwrap_or(0);
    let reply: g3d_wire::ListReply = match request(&mut conn, g3d_wire::Op::List) {
        Ok(r) => r,
        Err(e)
            if skip_broken
                && (is_wire_code(&e, g3d_wire::code::EXITING)
                    || is_wire_code(&e, g3d_wire::code::BRAIN_FAILED)) =>
        {
            return Ok(Vec::new());
        }
        Err(e) => return Err(e.context(format!("listing terminals in namespace {}", quote(ns)))),
    };
    let mut out: Vec<TerminalInfo> = reply
        .terminals
        .into_iter()
        .map(|t| TerminalInfo {
            ns: ns.to_owned(),
            id: t.id,
            handle: t.handle,
            title: t.title,
            cwd: t.cwd,
            cols: t.cols,
            rows: t.rows,
            created_at: t.created_at,
            instance: instance.clone(),
            generation,
        })
        .collect();
    out.sort_by(|a, b| a.id.cmp(&b.id));
    Ok(out)
}

/// `f` as termd sent it: its header (flags included) and payload.
pub fn encode_verbatim(f: &Frame) -> Vec<u8> {
    let mut out = frame::encode(f.ty, f.stream, &f.payload);
    out[5] = f.flags;
    out
}

/// A stream (or input session) id: 32 random hex digits.
pub(crate) fn random_id() -> Result<String> {
    let mut b = [0u8; 16];
    std::fs::File::open("/dev/urandom")
        .and_then(|mut f| f.read_exact(&mut b))
        .map_err(|e| anyhow!("reading /dev/urandom: {e}"))?;
    Ok(b.iter().map(|x| format!("{x:02x}")).collect())
}
