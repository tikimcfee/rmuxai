//! Typing into a terminal for a viewer elsewhere: what the bus's `input` op
//! serves (`agent screen NAME@HOST` and `bus/mux.sock` with views that type),
//! and what `agent screen NAME` runs in its own process for an agent on this
//! host.
//!
//! Each session holds a termd connection of its own, subscribed to one
//! terminal as `attach` with `mode: "none"` (carrying optional 1.9 advisory
//! `viewport`): termd's input-only subscription, which may send `INPUT`,
//! `key`, `paste`, and `mouse` but gets no output. The screen a viewer sees
//! comes from a separate `watch` stream (`crate::screen`), which this never
//! touches.
//!
//! A batch of items is applied in order on that one connection: bytes as
//! `INPUT`, a key event as termd's `key`, a paste as its `paste`, a pointer
//! event as its `mouse`. termd answers `key`, `paste`, and `mouse`, but not
//! `INPUT`: a refused `INPUT` comes back as an `error` event. So after each
//! `INPUT` the session sends termd 1.9's `sync` op as a barrier (falling back
//! to `repaint`, which an input-only subscription is refused harmlessly, on
//! 1.8 daemons lacking feature `sync`): termd's terminal thread handles a
//! connection's input and that request in order, so an `error` event for the
//! `INPUT` arrives before the barrier's reply. The first item termd refuses
//! ends the batch; the items after it aren't sent.
//!
//! Each batch carries a `seq`, applied once per session: a repeat of the last
//! one gets the same answer without being applied again, and an older one
//! answers as a duplicate. Input is at most once: an item whose connection
//! dropped under it is reported, never sent again. A write or a reply that
//! doesn't finish in time drops the connection too (the next use dials
//! again): a write cut short would leave part of a frame for termd to read
//! the next one's bytes into, and a late reply would be taken for the next
//! request's.
//!
//! A session may take ownership (`take`, durable or transient lease, with
//! `if_vacant` and same-generation `lease` recall on 1.9), `resize`, `release`
//! in place (with optional `restore`), and record an advisory `viewport`. On
//! 1.9, termd itself handles `if_vacant`, `pre_lease_size` restore,
//! `prior_owner` reinstatement, and `last_lease` recall; on 1.8 daemons, the
//! relay keeps the legacy `list` + `take`, sibling-chain `before` restore, and
//! `vacate()` fallback.

use std::collections::HashMap;
use std::io;
use std::sync::{Arc, Condvar, Mutex, Weak};
use std::time::{Duration, Instant, SystemTime};

use agent_base::gostd::strconv::quote;
use anyhow::{Result, anyhow, bail};
pub use g3d_wire::OwnerInfo;
use g3d_wire::frame::{Frame, ty};
use g3d_wire::{Event, Op, Role, code};

use crate::screen::{may_pass, random_id};
use crate::wire::{
    dial_namespace_as, format_client, is_not_running, is_wire_code, sanitize_client,
};

/// A relay's bounds. The bus's are `agent_bus`'s `MAX_INPUT_SESSIONS`,
/// `INPUT_IDLE` and `MAX_INPUT_BATCH`, which [`Limits::default`] matches.
#[derive(Clone, Copy, Debug)]
pub struct Limits {
    /// The most sessions open at once; one more is refused.
    pub max_sessions: usize,
    /// A session nothing sends, takes or resizes on for this long closes
    /// itself.
    pub idle: Duration,
    /// The most bytes one batch carries (bytes, key text, paste text).
    pub max_batch: usize,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            max_sessions: 48,
            idle: Duration::from_secs(60),
            max_batch: 64 << 10,
        }
    }
}

/// The most items one batch carries.
pub const MAX_ITEMS: usize = 4096;

/// One thing typed: bytes as a terminal sends them (termd's `INPUT`), a key
/// event for termd to encode in the program's modes (`key`; its `handle` is
/// the session's, whatever it says), text to paste (`paste`), or a pointer
/// event (`mouse`).
#[derive(Clone, Debug, PartialEq)]
pub enum Item {
    Bytes(Vec<u8>),
    Key(g3d_wire::Key),
    Paste { text: String, allow_unsafe: bool },
    Mouse(g3d_wire::Mouse),
}

impl Item {
    /// What the item counts against a batch's [`Limits::max_batch`].
    pub fn size(&self) -> usize {
        match self {
            Item::Bytes(b) => b.len(),
            Item::Key(k) => {
                k.code.len()
                    + k.key.len()
                    + k.text.len()
                    + k.mods.iter().map(String::len).sum::<usize>()
            }
            Item::Paste { text, .. } => text.len(),
            Item::Mouse(m) => 16 + m.mods.iter().map(String::len).sum::<usize>(),
        }
    }
}

/// A session [`Relay::open`] started, the terminal's handle and size, and the
/// namespace's `instance` and `generation` from termd's `WELCOME`.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Opened {
    pub session: String,
    pub handle: u32,
    pub cols: u16,
    pub rows: u16,
    pub instance: String,
    pub generation: u64,
    /// True when the termd daemon advertised `lease_recall` (so `take` with
    /// `recall: true` is supported without risking a fresh lease).
    pub lease_recall: bool,
    /// Termd connection id (`WELCOME.conn`, `0` when absent on older daemons).
    pub conn: u64,
    /// Per-brain monotonic ownership sequence from `SubscribeReply.owner_seq` (`0` when absent).
    pub owner_seq: u64,
}

/// What a batch did: the bytes termd wrote for each item applied (an
/// `INPUT`'s own length), and the item termd refused, if one was (the items
/// after it weren't sent). `duplicate`: the batch's `seq` was applied before,
/// so nothing was this time (for the last `seq`, the answer is that batch's).
/// `owner`: whether the session owns the terminal after it (someone else's
/// take ends that; a take whose answer was lost may have begun it).
/// `generation`: termd's brain generation after the batch (0 if absent).
/// `role_reason`: additive `reason` from the most recent `EVENT role`
/// transition seen on this session (`"upgrade"`, `"take"`, `"release"`, etc.),
/// sanitized.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Sent {
    pub seq: u64,
    pub written: Vec<u64>,
    pub duplicate: bool,
    pub failed: Option<Failed>,
    pub owner: bool,
    pub generation: u64,
    pub role_reason: Option<String>,
    pub conn: u64,
    pub owner_seq: u64,
}

/// The item of a batch that wasn't applied: its index, and termd's error
/// code and message (`restart` when termd dropped the connection under it,
/// `timeout` when termd didn't answer in time).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Failed {
    pub item: usize,
    pub code: String,
    pub message: String,
}

/// A terminal's size.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Size {
    pub cols: u16,
    pub rows: u16,
}

/// Parameters for [`Relay::take_with`].
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct TakeOptions {
    pub cols: Option<u16>,
    pub rows: Option<u16>,
    /// When true, refuse with [`TakeOutcome::Owned`] without resizing if
    /// another connection owns the terminal.
    pub if_vacant: bool,
    /// When true, take a timerless transient lease instead of durable ownership.
    pub transient: bool,
    /// Same-generation recall token returned by an earlier transient lease.
    pub lease: Option<String>,
    /// When true (1.9 feature `lease_recall`), re-grant only a matching
    /// same-generation `last_lease` and otherwise refuse with [`NO_LEASE`]
    /// without touching PTY size, ownership, or events. Requires
    /// `transient: true` and `lease: Some(...)`.
    pub recall: bool,
}

/// Result of a successful [`Relay::take_with`].
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Taken {
    pub cols: u16,
    pub rows: u16,
    /// Whether ownership is a transient lease (`Some(...)` on 1.9; `None` on 1.8).
    pub transient: Option<bool>,
    /// Brain generation from termd's reply or `WELCOME` (0 if absent).
    pub generation: u64,
    /// Recall token returned by termd when `transient` is true.
    pub lease: Option<String>,
    /// Termd connection id (`WELCOME.conn`, `0` when absent).
    pub conn: u64,
    /// Per-brain monotonic ownership sequence from `TakeReply.owner_seq` (`0` when absent).
    pub owner_seq: u64,
}

/// Outcome of [`Relay::take_with`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TakeOutcome {
    Taken(Taken),
    /// Refused because `if_vacant` was true and another connection owns the terminal.
    Owned {
        message: String,
        owner: Option<OwnerInfo>,
    },
}

/// Result of [`Relay::resize_with`] or [`Relay::release_with`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Sized {
    pub cols: u16,
    pub rows: u16,
    pub generation: u64,
    pub conn: u64,
    pub owner_seq: u64,
}

/// Who opened a session, for whom: what the relay's hook is told when it
/// closes.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Label {
    pub agent: String,
    pub from: String,
}

/// A session that closed, for the relay's hook.
pub struct Closed<'a> {
    pub session: &'a str,
    pub label: &'a Label,
    pub opened_at: SystemTime,
    pub open_for: Duration,
    /// Why: `"closed"`, `"idle"`, or what ended it.
    pub why: &'a str,
}

/// Told of each session that closes, however it closed.
pub type CloseHook = Box<dyn Fn(&Closed<'_>) + Send + Sync>;

/// What a take refused because the terminal has an owner says, so a caller
/// elsewhere can tell it from other failures.
pub const OWNED: &str = "already has an owner";

/// What a resize or release refused because the session doesn't own the terminal says.
pub const NOT_OWNER: &str = "isn't the owner";

/// What an op refused because the daemon lacks the required 1.9 feature says.
pub const UNSUPPORTED: &str = "unsupported";

/// What a recall-only `take` (`recall: true`) refused because no matching
/// same-generation `last_lease` exists says (`g3d_wire::code::NO_LEASE`).
pub const NO_LEASE: &str = code::NO_LEASE;

/// How long termd may take to answer one of a session's requests.
const REPLY_WAIT: Duration = Duration::from_secs(5);

/// How long a session keeps trying to subscribe again after termd dropped
/// its connection.
const RESUBSCRIBE_WINDOW: Duration = Duration::from_secs(5);

/// Types into terminals, a session per viewer. Clones share the sessions.
#[derive(Clone)]
pub struct Relay {
    inner: Arc<Inner>,
}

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
    sessions: Mutex<HashMap<String, Arc<Entry>>>,
    owners: Owners,
    on_close: Option<CloseHook>,
    reap_ctrl: Arc<(Mutex<ReapState>, Condvar)>,
}

impl Drop for Inner {
    fn drop(&mut self) {
        let (lock, cv) = &*self.reap_ctrl;
        lock.lock().unwrap().stopped = true;
        cv.notify_all();
    }
}

/// Which of a relay's sessions owns which terminal (namespace, id), and the
/// size it puts back: a forced take that displaces one of them puts back
/// that one's size, not the size the displaced take set.
type Owners = Arc<Mutex<HashMap<(String, String), (String, Size)>>>;

struct IdleState {
    last_use: Instant,
    /// Number of active `Relay::with` calls on this session. Strictly encloses
    /// `sess` while a session is still in `Inner::sessions`.
    active: usize,
    /// Set by `reap_step` when it skips a busy `idle_reap` session, so the last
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
        if notify {
            self.inner.notify_reaper();
        }
    }
}

struct Entry {
    id: String,
    label: Label,
    opened_at: SystemTime,
    opened: Instant,
    /// Whether the 60s idle reaper may close this session (true for legacy
    /// callers without a viewer liveliness token; false for watched sessions).
    idle_reap: bool,
    idle: Mutex<IdleState>,
    sess: Mutex<Session>,
}

impl Entry {
    fn touch(&self) {
        self.idle.lock().unwrap().last_use = Instant::now();
    }
}

impl Default for Relay {
    fn default() -> Self {
        Self::new(Limits::default())
    }
}

impl Relay {
    /// A relay with no sessions. A thread of its own closes the idle ones,
    /// for as long as the relay (or a clone) lives.
    pub fn new(limits: Limits) -> Self {
        Self::with_hook(limits, None)
    }

    /// [`Relay::new`], telling `on_close` of each session that closes.
    pub fn with_hook(limits: Limits, on_close: Option<CloseHook>) -> Self {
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
            sessions: Mutex::new(HashMap::new()),
            owners: Arc::default(),
            on_close,
            reap_ctrl: Arc::clone(&reap_ctrl),
        });
        let weak = Arc::downgrade(&inner);
        let _ = std::thread::Builder::new()
            .name("input-reaper".into())
            .spawn(move || reap(weak, reap_ctrl));
        Self { inner }
    }

    /// The relay's bounds.
    pub fn limits(&self) -> Limits {
        self.inner.limits
    }

    /// How many sessions are open.
    pub fn len(&self) -> usize {
        self.inner.sessions.lock().unwrap().len()
    }

    /// Whether no session is open.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Whether `session` is open.
    pub fn has(&self, session: &str) -> bool {
        self.inner.sessions.lock().unwrap().contains_key(session)
    }

    /// Starts a session typing into terminal `id` in termd namespace `ns`: a
    /// connection of its own, subscribed `attach`, `mode: "none"`. Subject to
    /// the idle reaper (for callers without a viewer liveliness token).
    pub fn open(&self, ns: &str, id: &str, label: Label) -> Result<Opened> {
        self.open_for(ns, id, label, "")
    }

    /// [`Relay::open`] identifying the viewer's device in `HELLO.client` as
    /// `rmuxai-input/<device>`.
    pub fn open_for(&self, ns: &str, id: &str, label: Label, device: &str) -> Result<Opened> {
        self.open_with_options(ns, id, label, device, None, true)
    }

    /// Starts a session as [`Relay::open`] does, but exempt from the idle
    /// reaper because the caller's liveliness token controls its lifetime.
    pub fn open_watched(&self, ns: &str, id: &str, label: Label) -> Result<Opened> {
        self.open_watched_for(ns, id, label, "")
    }

    /// [`Relay::open_watched`] identifying the viewer's device in
    /// `HELLO.client` as `rmuxai-input/<device>`.
    pub fn open_watched_for(
        &self,
        ns: &str,
        id: &str,
        label: Label,
        device: &str,
    ) -> Result<Opened> {
        self.open_with_options(ns, id, label, device, None, false)
    }

    /// Starts a session with explicit device, optional initial advisory
    /// viewport (sent on 1.9 `subscribe` when supported), and idle-reap flag.
    pub fn open_with_options(
        &self,
        ns: &str,
        id: &str,
        label: Label,
        device: &str,
        viewport: Option<Size>,
        idle_reap: bool,
    ) -> Result<Opened> {
        if self.len() >= self.inner.limits.max_sessions {
            return Err(self.full());
        }
        let sid = random_id()?;
        let client = format_client("rmuxai-input", device);
        let sess = Session::open(
            ns,
            id,
            &sid,
            client,
            viewport,
            Arc::clone(&self.inner.owners),
        )?;
        let opened = Opened {
            session: sid,
            handle: sess.handle,
            cols: sess.size.cols,
            rows: sess.size.rows,
            instance: sess.instance.clone().unwrap_or_default(),
            generation: sess.generation,
            lease_recall: sess.features.lease_recall,
            conn: sess.conn_id,
            owner_seq: sess.owner_seq,
        };
        let mut sessions = self.inner.sessions.lock().unwrap();
        if sessions.len() >= self.inner.limits.max_sessions {
            drop(sessions);
            return Err(self.full());
        }
        sessions.insert(
            opened.session.clone(),
            Arc::new(Entry {
                id: opened.session.clone(),
                label,
                opened_at: SystemTime::now(),
                opened: Instant::now(),
                idle_reap,
                idle: Mutex::new(IdleState {
                    last_use: Instant::now(),
                    active: 0,
                    reap_deferred: false,
                }),
                sess: Mutex::new(sess),
            }),
        );
        drop(sessions);
        if idle_reap {
            self.inner.notify_reaper();
        }
        Ok(opened)
    }

    fn full(&self) -> anyhow::Error {
        let l = self.inner.limits;
        anyhow!(
            "this host already serves {} input sessions, its most: close one, or wait for an unused one to close after {}s",
            l.max_sessions,
            l.idle.as_secs()
        )
    }

    fn entry(&self, session: &str) -> Result<Arc<Entry>> {
        self.inner
            .sessions
            .lock()
            .unwrap()
            .get(session)
            .cloned()
            .ok_or_else(|| {
                anyhow!(
                    "no input session {}: it closed, or nothing used it for {}s",
                    quote(session),
                    self.inner.limits.idle.as_secs()
                )
            })
    }

    /// Runs `f` on `session`'s state, as a use of it; a session whose
    /// terminal is gone (or that can't go on) closes after.
    fn with<T>(&self, session: &str, f: impl FnOnce(&mut Session) -> Result<T>) -> Result<T> {
        let entry = self.entry(session)?;
        let _active_guard = ActiveGuard::new(&self.inner, &entry);
        let mut sess = entry.sess.lock().unwrap();
        entry.touch();
        let res = f(&mut sess);
        entry.touch();
        let gone = sess.gone.clone();
        drop(sess);
        if let Some(why) = gone {
            let removed = {
                let mut sessions = self.inner.sessions.lock().unwrap();
                match sessions.get(session) {
                    Some(e) if Arc::ptr_eq(e, &entry) => sessions.remove(session),
                    _ => None,
                }
            };
            if removed.is_some() {
                if entry.idle_reap {
                    self.inner.notify_reaper();
                }
                self.inner.finish(&entry, &why);
            }
        }
        res
    }

    /// Applies `items` in order, once for `seq` (see [`Sent`]). A batch over
    /// the relay's `max_batch` bytes, or [`MAX_ITEMS`] items, is refused
    /// whole.
    pub fn send(&self, session: &str, seq: u64, items: Vec<Item>) -> Result<Sent> {
        if items.len() > MAX_ITEMS {
            bail!("a batch of {} items (most {MAX_ITEMS})", items.len());
        }
        let size: usize = items.iter().map(Item::size).sum();
        let max = self.inner.limits.max_batch;
        if size > max {
            bail!("a batch of {size} bytes (most {max}): send it in parts");
        }
        self.with(session, |s| s.send(seq, items))
    }

    /// Makes the session the terminal's owner, resized to `cols`x`rows` if
    /// given. Refused when another subscriber owns it, unless `force`. Legacy
    /// transient helper; new callers should use [`Relay::take_with`].
    pub fn take(
        &self,
        session: &str,
        cols: Option<u16>,
        rows: Option<u16>,
        force: bool,
    ) -> Result<Size> {
        match self.take_with(
            session,
            TakeOptions {
                cols,
                rows,
                if_vacant: !force,
                transient: true,
                lease: None,
                recall: false,
            },
        )? {
            TakeOutcome::Taken(t) => Ok(Size {
                cols: t.cols,
                rows: t.rows,
            }),
            TakeOutcome::Owned { message, .. } => {
                if message.contains(OWNED) {
                    bail!("{message}");
                }
                bail!("{OWNED}: {message}");
            }
        }
    }

    /// Takes ownership (durable or transient lease, optionally `if_vacant` or
    /// with a same-generation `lease` recall token). Uses 1.9 `take` directly
    /// when termd advertises `take_if_vacant` + `transient_take`, falling back
    /// to 1.8 `list` + `take` otherwise.
    pub fn take_with(&self, session: &str, opts: TakeOptions) -> Result<TakeOutcome> {
        self.with(session, |s| s.take(opts))
    }

    /// Resizes the terminal: only for a session that owns it.
    pub fn resize(&self, session: &str, cols: u16, rows: u16) -> Result<Size> {
        let r = self.resize_with(session, cols, rows)?;
        Ok(Size {
            cols: r.cols,
            rows: r.rows,
        })
    }

    /// Resizes the terminal, returning its size and brain generation.
    pub fn resize_with(&self, session: &str, cols: u16, rows: u16) -> Result<Sized> {
        self.with(session, |s| s.resize(cols, rows))
    }

    /// Lets go of the terminal: puts its size back (for a transient lease) and
    /// leaves it without an owner (or reinstates `prior_owner` on 1.9).
    pub fn release(&self, session: &str) -> Result<Size> {
        let r = self.release_with(session, None)?;
        Ok(Size {
            cols: r.cols,
            rows: r.rows,
        })
    }

    /// Releases ownership in place (1.9 `release` op, or 1.8 resize + vacate),
    /// with an optional explicit `restore` size.
    pub fn release_with(&self, session: &str, restore: Option<Size>) -> Result<Sized> {
        self.with(session, |s| s.release(restore))
    }

    /// Records the viewer's advisory viewport dimensions on 1.9 (refused with
    /// [`UNSUPPORTED`] on 1.8 daemons lacking feature `viewport`).
    pub fn viewport(&self, session: &str, cols: u16, rows: u16) -> Result<()> {
        self.with(session, |s| s.viewport(cols, rows))
    }

    /// Whether the session owns its terminal.
    pub fn owns(&self, session: &str) -> Result<bool> {
        self.with(session, |s| {
            s.settle();
            Ok(s.owned.is_some())
        })
    }

    /// Closes `session`, letting go of the terminal as [`Relay::release`]
    /// does; one already gone is no error.
    pub fn close(&self, session: &str) {
        self.close_with_reason(session, "closed");
    }

    /// Closes `session` with `why` recorded for the close hook.
    pub fn close_with_reason(&self, session: &str, why: &str) {
        let entry = self.inner.sessions.lock().unwrap().remove(session);
        if let Some(e) = entry {
            if e.idle_reap {
                self.inner.notify_reaper();
            }
            self.inner.finish(&e, why);
        }
    }

    /// Closes every open session with `why` recorded for the close hook.
    pub fn close_all(&self, why: &str) {
        let entries: Vec<Arc<Entry>> = self
            .inner
            .sessions
            .lock()
            .unwrap()
            .drain()
            .map(|(_, e)| e)
            .collect();
        let any_legacy = entries.iter().any(|e| e.idle_reap);
        if any_legacy {
            self.inner.notify_reaper();
        }
        for e in entries {
            self.inner.finish(&e, why);
        }
    }

    /// Runs one idle-reap sweep immediately, returning how many sessions were
    /// closed. Test helper (enabled by feature `testing`).
    #[cfg(feature = "testing")]
    pub fn reap_now(&self) -> usize {
        reap_step(&self.inner).0
    }

    /// Moves `session`'s `last_use` back by `age`, so tests can drive the idle
    /// reaper deterministically without waiting on wall-clock timers.
    #[cfg(feature = "testing")]
    pub fn backdate_last_use(&self, session: &str, age: Duration) {
        if let Some(e) = self.inner.sessions.lock().unwrap().get(session).cloned() {
            let mut idle = e.idle.lock().unwrap();
            idle.last_use = Instant::now().checked_sub(age).unwrap_or(idle.last_use);
        }
    }

    /// Waits up to `timeout` for `input-reaper` to process all pending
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

    /// Number of sweeps `input-reaper` has executed since relay creation.
    #[cfg(feature = "testing")]
    pub fn reaper_sweeps(&self) -> usize {
        self.inner.reap_ctrl.0.lock().unwrap().sweeps
    }
}

impl Inner {
    /// Wakes `input-reaper` so it recomputes its next expiry (or parks on
    /// `cv.wait()` when no `idle_reap` sessions remain). Never call while
    /// holding `sessions`, `sess`, or `idle`.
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

    /// Lets go of a session taken out of the map, and tells the hook (with
    /// why a size it should have put back wasn't).
    fn finish(&self, entry: &Entry, why: &str) {
        let note = entry.sess.lock().unwrap().shutdown();
        let why = match note {
            Some(n) => format!("{why}; {n}"),
            None => why.to_owned(),
        };
        if let Some(hook) = &self.on_close {
            hook(&Closed {
                session: &entry.id,
                label: &entry.label,
                opened_at: entry.opened_at,
                open_for: entry.opened.elapsed(),
                why: &why,
            });
        }
    }
}

fn reap_step(inner: &Inner) -> (usize, Option<Instant>) {
    let idle = inner.limits.idle;
    let now = Instant::now();
    let mut stale = Vec::new();
    let mut next_deadline: Option<Instant> = None;
    inner.sessions.lock().unwrap().retain(|_, e| {
        if !e.idle_reap {
            return true;
        }
        let mut idle_st = e.idle.lock().unwrap();
        // A session in use holds an `ActiveGuard`. Defer reaping until it
        // finishes so we never spin with a zero wait while a call outlives `idle`.
        if idle_st.active > 0 {
            idle_st.reap_deferred = true;
            return true;
        }
        if now.saturating_duration_since(idle_st.last_use) >= idle {
            if e.sess.try_lock().is_ok() {
                stale.push(Arc::clone(e));
                return false;
            }
            idle_st.reap_deferred = true;
            return true;
        }
        if let Some(expiry) = idle_st.last_use.checked_add(idle) {
            next_deadline = Some(match next_deadline {
                Some(cur) => cur.min(expiry),
                None => expiry,
            });
        }
        true
    });
    let count = stale.len();
    for e in stale {
        inner.finish(&e, "idle");
    }
    (count, next_deadline)
}

/// Closes the legacy sessions nothing used for the idle time, until the relay
/// goes. Parks on `cv.wait()` with no timeout whenever zero `idle_reap`
/// sessions need a timer, and waits only until the earliest expiry otherwise.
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

/// Protocol 1.9 features advertised in termd's `WELCOME.features`.
#[derive(Clone, Copy, Debug, Default)]
struct Features {
    take_if_vacant: bool,
    release: bool,
    transient_take: bool,
    lease_recall: bool,
    viewport: bool,
    sync: bool,
}

impl Features {
    fn from_welcome(w: &g3d_wire::Welcome) -> Self {
        let has = |name: &str| w.features.iter().any(|f| f == name);
        Self {
            take_if_vacant: has("take_if_vacant"),
            release: has("release"),
            transient_take: has("transient_take"),
            lease_recall: has("lease_recall"),
            viewport: has("viewport"),
            sync: has("sync"),
        }
    }

    fn has_1_9_take(self) -> bool {
        self.take_if_vacant && self.transient_take
    }
}

/// How this session owns its terminal, when it does.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Ownership {
    /// 1.9 durable ownership (termd keeps size on disconnect; never restore on close).
    Durable,
    /// 1.9 timerless transient lease (termd restores `pre_lease_size` and
    /// reinstates `prior_owner` on `release`, `unsubscribe`, EOF, or upgrade cut).
    Transient,
    /// 1.8 emulated ownership (the relay tracks `before` and restores on
    /// release/close when `restore_on_close` is true).
    Legacy {
        before: Size,
        restore_on_close: bool,
    },
}

/// One session's subscription.
struct Session {
    ns: String,
    id: String,
    /// `HELLO.client` name (`rmuxai-input/<device>`), reused across reconnects.
    client: String,
    /// The session's own id, as the relay's owners know it.
    sid: String,
    owners: Owners,
    conn: Option<g3d::Client>,
    features: Features,
    /// The namespace's identity when the session opened (PROTOCOL.md
    /// "Restarts": the same instance means the same terminals).
    instance: Option<String>,
    /// The brain generation from termd's `WELCOME` (0 if absent).
    generation: u64,
    /// This connection's id from termd's `WELCOME.conn` (0 if absent).
    conn_id: u64,
    /// Highest per-brain `owner_seq` observed on this connection (0 if absent).
    owner_seq: u64,
    handle: u32,
    /// The terminal's size as last heard.
    size: Size,
    /// Last advisory viewport set on this session, re-sent on reconnect if supported.
    viewport: Option<Size>,
    last_seq: Option<u64>,
    last_sent: Option<Sent>,
    /// Current ownership state.
    owned: Option<Ownership>,
    /// Size this session promised to restore from a 1.8 transient take
    /// (`restore_on_close: true`), carried forward across a 1.8->1.9 upgrade
    /// and subsequent transient takes until a durable take, release, close, or
    /// disown.
    legacy_restore: Option<Size>,
    /// True after a 1.9 durable owner was demoted (it may be reinstated when a
    /// transient lessee releases or disconnects, so `settle` flushes role events).
    may_be_reinstated: bool,
    /// Additive `reason` from the latest `EVENT role` transition (sanitized).
    role_reason: Option<String>,
    /// Generation at which an active 1.9 transient lease was acquired (0 if none),
    /// so an upgrade cut on daemons predating `EVENT role.reason` still reports
    /// `reason: "upgrade"` when `resubscribe` observes the generation bump.
    transient_gen: u64,
    /// Why the connection went, when it went: the next use subscribes again.
    lost: Option<String>,
    /// Why the session can't go on (its terminal closed): it closes.
    gone: Option<String>,
}

/// termd's `subscribe` reply.
#[derive(serde::Deserialize)]
struct SubReply {
    handle: u32,
    cols: u16,
    rows: u16,
    #[serde(default)]
    owner_seq: Option<u64>,
}

/// termd's `key` and `paste` replies.
#[derive(serde::Deserialize)]
struct Written {
    #[serde(default)]
    written: u64,
}

/// A request's failure, as a session acts on it.
enum Fail {
    /// The connection is gone (or termd restarts): subscribe again later.
    Lost(String),
    /// 1.9 `take` with `if_vacant: true` refused because another connection owns it.
    Owned {
        message: String,
        owner: Option<OwnerInfo>,
    },
    /// termd refused: its code and message.
    Refused(String, String),
    /// No reply in time, or a write that didn't finish in time. Either way
    /// the connection is dropped (and dialed again at the next use): a write
    /// cut short leaves part of a frame on the socket, which termd would
    /// read the next frame's bytes into (and type them), and a reply that
    /// comes late would be read as the next request's.
    Timeout,
}

fn classify(e: g3d::ClientError) -> Fail {
    match e {
        g3d::ClientError::Io(e)
            if matches!(
                e.kind(),
                io::ErrorKind::WouldBlock | io::ErrorKind::TimedOut
            ) =>
        {
            Fail::Timeout
        }
        g3d::ClientError::Io(e) => Fail::Lost(e.to_string()),
        g3d::ClientError::Wire(we)
            if [code::RESTART, code::EXITING, code::BRAIN_FAILED].contains(&we.code.as_str()) =>
        {
            Fail::Lost(format!("termd: {we}"))
        }
        g3d::ClientError::Wire(we) if we.code == code::OWNED => Fail::Owned {
            message: we.message,
            owner: we.owner,
        },
        g3d::ClientError::Wire(we) => Fail::Refused(we.code, we.message),
        g3d::ClientError::Protocol(m) => Fail::Lost(format!("termd: protocol: {m}")),
    }
}

impl Session {
    fn open(
        ns: &str,
        id: &str,
        sid: &str,
        client: String,
        viewport: Option<Size>,
        owners: Owners,
    ) -> Result<Session> {
        let (conn, reply) = attach(ns, id, &client, viewport, REPLY_WAIT)?;
        let features = Features::from_welcome(&conn.welcome);
        Ok(Session {
            ns: ns.to_owned(),
            id: id.to_owned(),
            client,
            sid: sid.to_owned(),
            owners,
            features,
            instance: conn.welcome.instance.clone(),
            generation: conn.welcome.generation.unwrap_or(0),
            conn_id: conn.welcome.conn.unwrap_or(0),
            owner_seq: reply.owner_seq.unwrap_or(0),
            conn: Some(conn),
            handle: reply.handle,
            size: Size {
                cols: reply.cols,
                rows: reply.rows,
            },
            viewport,
            last_seq: None,
            last_sent: None,
            owned: None,
            legacy_restore: None,
            may_be_reinstated: false,
            role_reason: None,
            transient_gen: 0,
            lost: None,
            gone: None,
        })
    }

    /// Reads what termd sent meanwhile (events: a role taken away or
    /// reinstated, a size, the terminal closing), without waiting; a
    /// connection found gone is noted, for [`Session::live`] to subscribe
    /// again.
    fn drain(&mut self) {
        let Some(conn) = self.conn.as_mut() else {
            return;
        };
        let mut frames = conn.take_backlog();
        let mut lost = None;
        loop {
            if let Err(e) = conn.stream().set_nonblocking(true) {
                lost = Some(format!("termd connection: {e}"));
                break;
            }
            let res = conn.read_frame();
            let _ = conn.stream().set_nonblocking(false);
            match res {
                Ok(f) => frames.push(f),
                Err(e) => {
                    match classify(e) {
                        Fail::Timeout => {}
                        Fail::Lost(why) => lost = Some(why),
                        Fail::Owned { message, .. } => {
                            lost = Some(format!("termd: owned: {message}"))
                        }
                        Fail::Refused(c, m) => lost = Some(format!("termd: {c}: {m}")),
                    }
                    break;
                }
            }
        }
        for f in &frames {
            self.note(f);
        }
        if let Some(why) = lost {
            self.lose(why);
        }
    }

    /// [`Session::drain`], after a round trip when the session owns the
    /// terminal (or was a durable owner that may have been reinstated), so
    /// what it says about owning orders after anything its caller saw before
    /// asking. termd writes a connection's frames in the order it queued them,
    /// so a `ping`'s reply comes after any queued `role` event.
    fn settle(&mut self) {
        self.drain();
        if (self.owned.is_some() || self.may_be_reinstated) && self.conn.is_some() {
            let _ = self.request::<g3d_wire::Empty>(Op::Ping);
            self.drain();
        }
    }

    /// Follows an event: a role taken away or reinstated, a new size, the
    /// terminal gone.
    fn note(&mut self, f: &Frame) {
        if f.ty != ty::EVENT || f.stream != self.handle {
            return;
        }
        // Parse `role` and `owner` from JSON directly so additive 1.9 fields
        // (`role.reason`, `owner.owner_seq`) are preserved regardless of
        // pinned `g3d-wire` struct fields.
        if let Ok(v) = serde_json::from_slice::<serde_json::Value>(&f.payload) {
            match v.get("ev").and_then(|e| e.as_str()) {
                Some("role") => {
                    if let Some(role) = v.get("role").and_then(|r| r.as_str()) {
                        let reason = v
                            .get("reason")
                            .and_then(|r| r.as_str())
                            .map(sanitize_client)
                            .filter(|s| !s.is_empty());
                        if role == "own" {
                            self.may_be_reinstated = false;
                            if self.owned.is_none() {
                                self.owned = Some(Ownership::Durable);
                            }
                            self.role_reason = reason;
                        } else {
                            // `role: "attach"` with `reason: "upgrade"` marks a transient
                            // lease ending at an engine restart: same path as a generation
                            // change (disown outright, never reinstate or reuse the lease).
                            let is_upgrade = reason.as_deref() == Some("upgrade");
                            let was_durable = matches!(self.owned, Some(Ownership::Durable));
                            self.disown();
                            if was_durable && !is_upgrade {
                                self.may_be_reinstated = true;
                            }
                            self.role_reason = reason;
                        }
                        return;
                    }
                }
                Some("owner") => {
                    if let Some(seq) = v.get("owner_seq").and_then(|n| n.as_u64())
                        && seq > self.owner_seq
                    {
                        self.owner_seq = seq;
                    }
                    return;
                }
                _ => {}
            }
        }
        match serde_json::from_slice::<Event>(&f.payload) {
            Ok(Event::Size { cols, rows, .. }) => self.size = Size { cols, rows },
            Ok(Event::Closed { .. }) => {
                self.gone = Some(format!("terminal {} closed", quote(&self.id)));
            }
            _ => {}
        }
    }

    fn lose(&mut self, why: String) {
        self.conn = None;
        self.lost = Some(why);
    }

    /// Acts on a request's failure: a lost connection, or one that timed out
    /// (see [`Fail::Timeout`]), is dropped, to be dialed again.
    fn failed(&mut self, f: Fail) -> Fail {
        match &f {
            Fail::Lost(why) => self.lose(why.clone()),
            Fail::Timeout => self.lose(format!(
                "termd didn't answer in {}s, so the connection was dropped",
                REPLY_WAIT.as_secs()
            )),
            Fail::Owned { .. } | Fail::Refused(..) => {}
        }
        f
    }

    fn key(&self) -> (String, String) {
        (self.ns.clone(), self.id.clone())
    }

    /// 1.8 legacy ownership tracking: records `before` in `self.owners` when
    /// `restore_on_close` is true so chained forced takes restore the first size.
    fn own_legacy(&mut self, before: Size, restore_on_close: bool) {
        self.may_be_reinstated = false;
        self.owned = Some(Ownership::Legacy {
            before,
            restore_on_close,
        });
        if restore_on_close {
            self.legacy_restore.get_or_insert(before);
            self.owners
                .lock()
                .unwrap()
                .insert(self.key(), (self.sid.clone(), before));
        } else {
            // A durable take keeps the size; drop any promised legacy restore.
            self.legacy_restore = None;
            self.remove_owner_entry();
        }
    }

    fn remove_owner_entry(&self) {
        let mut owners = self.owners.lock().unwrap();
        let key = self.key();
        if owners.get(&key).is_some_and(|(sid, _)| *sid == self.sid) {
            owners.remove(&key);
        }
    }

    /// The session no longer owns the terminal.
    fn disown(&mut self) {
        self.owned = None;
        self.legacy_restore = None;
        self.may_be_reinstated = false;
        self.remove_owner_entry();
    }

    /// Makes sure the session has a live subscription: what termd sent is
    /// read ([`Session::settle`]), and a connection termd dropped is
    /// subscribed again.
    fn live(&mut self) -> Result<()> {
        if let Some(why) = &self.gone {
            bail!("{why}");
        }
        self.settle();
        if self.conn.is_none() {
            self.resubscribe()?;
        }
        if let Some(why) = &self.gone {
            bail!("{why}");
        }
        Ok(())
    }

    /// Subscribes again after termd dropped the connection, as PROTOCOL.md
    /// "Restarts" says: by id, in the same namespace instance, for the same
    /// handle. On 1.9, ownership (durable or transient) is cleared rather than
    /// guessed with `retake()` — a transient lease from before an engine
    /// restart was already restored and dropped at the cut, and the relay
    /// never caches or reuses lease tokens. On 1.8, keeps the legacy
    /// `retake()` heuristic.
    fn resubscribe(&mut self) -> Result<()> {
        let why = self
            .lost
            .take()
            .unwrap_or_else(|| "the connection closed".into());
        let until = Instant::now() + RESUBSCRIBE_WINDOW;
        let mut delay = Duration::from_millis(50);
        loop {
            let err = match attach(&self.ns, &self.id, &self.client, self.viewport, REPLY_WAIT) {
                Ok((conn, reply)) => {
                    if self.instance.is_some() && conn.welcome.instance != self.instance {
                        self.gone = Some(format!(
                            "termd's namespace {} started over as a new one ({why}): terminal {} isn't the one this session typed into",
                            quote(&self.ns),
                            quote(&self.id)
                        ));
                        bail!("{}", self.gone.as_deref().unwrap_or_default());
                    }
                    if reply.handle != self.handle {
                        self.gone = Some(format!(
                            "terminal {} came back as handle {}, not {} ({why})",
                            quote(&self.id),
                            reply.handle,
                            self.handle
                        ));
                        bail!("{}", self.gone.as_deref().unwrap_or_default());
                    }
                    self.features = Features::from_welcome(&conn.welcome);
                    let prev_gen = self.generation;
                    self.generation = conn.welcome.generation.unwrap_or(self.generation);
                    self.conn_id = conn.welcome.conn.unwrap_or(0);
                    self.owner_seq = reply.owner_seq.unwrap_or(0);
                    let gen_changed =
                        prev_gen > 0 && self.generation > 0 && self.generation != prev_gen;
                    self.conn = Some(conn);
                    let was = self.size;
                    self.size = Size {
                        cols: reply.cols,
                        rows: reply.rows,
                    };
                    if matches!(self.owned, Some(Ownership::Legacy { .. })) {
                        // A session holding 1.8 Legacy ownership that rides a
                        // live 1.8->1.9 engine upgrade must keep the legacy
                        // retake/restore heuristic regardless of the new
                        // daemon's version, because the 1.8 engine did not
                        // restore `before` at the upgrade cut.
                        self.retake_18(was);
                    } else if self.features.has_1_9_take() {
                        // 1.9 retires the `retake()` heuristic: transient leases
                        // are restored and dropped at the upgrade cut (or EOF),
                        // and durable ownership is vacant until explicitly
                        // taken again. Never reuse an old lease token.
                        if gen_changed
                            && (matches!(self.owned, Some(Ownership::Transient))
                                || (self.transient_gen > 0 && self.transient_gen == prev_gen))
                            && self.role_reason.is_none()
                        {
                            self.role_reason = Some("upgrade".to_string());
                        }
                        self.transient_gen = 0;
                        self.disown();
                    } else {
                        self.disown();
                    }
                    return Ok(());
                }
                Err(e) if is_wire_code(&e, code::NO_TERMINAL) || is_not_running(&e) => {
                    self.gone = Some(format!(
                        "terminal {} is gone: termd dropped this session's connection ({why}) and no longer has it",
                        quote(&self.id)
                    ));
                    return Err(e.context(self.gone.clone().unwrap_or_default()));
                }
                Err(e) if !may_pass(&e) => {
                    self.lost = Some(why.clone());
                    return Err(e.context(format!(
                        "termd dropped this session's connection ({why}), and subscribing to terminal {} again failed",
                        quote(&self.id)
                    )));
                }
                Err(e) => e,
            };
            if Instant::now() >= until {
                self.lost = Some(why.clone());
                return Err(err.context(format!(
                    "termd dropped this session's connection ({why}), and subscribing to terminal {} again kept failing",
                    quote(&self.id)
                )));
            }
            std::thread::sleep(delay);
            delay = (delay * 2).min(Duration::from_secs(1));
        }
    }

    /// 1.8 fallback only: after a new subscription, takes the terminal back if
    /// nobody owns it and its size is the one the session left (`was`); else
    /// lets the take go, without putting a size back.
    fn retake_18(&mut self, was: Size) {
        let Some(Ownership::Legacy {
            before,
            restore_on_close,
        }) = self.owned
        else {
            return;
        };
        let ours = self.info().is_ok_and(|t| {
            t.subscribers.own == 0
                && Size {
                    cols: t.cols,
                    rows: t.rows,
                } == was
        });
        if !ours {
            self.disown();
            return;
        }
        let back = Op::Take(take_op_18(self.handle, None, None));
        if self.request::<serde_json::Value>(back).is_ok() {
            return;
        }
        self.disown();
        if !restore_on_close || self.conn.is_none() {
            return;
        }
        let restore = Op::Take(take_op_18(
            self.handle,
            Some(before.cols),
            Some(before.rows),
        ));
        if self.request::<serde_json::Value>(restore).is_ok() {
            self.size = before;
            let _ = self.vacate();
        }
    }

    /// Sends `op` and waits for its reply; what else comes first is kept for
    /// the next drain. A dropped (or timed-out) connection is dropped.
    fn request<T: serde::de::DeserializeOwned>(&mut self, op: Op) -> Result<T, Fail> {
        let Some(conn) = self.conn.as_mut() else {
            return Err(Fail::Lost(
                self.lost.clone().unwrap_or_else(|| "no connection".into()),
            ));
        };
        let res = conn.request::<T>(op);
        res.map_err(|e| self.failed(classify(e)))
    }

    /// The terminal as termd's `list` shows it (1.8 fallback).
    fn info(&mut self) -> Result<g3d_wire::TermInfo> {
        let list: g3d_wire::ListReply = self.request(Op::List).map_err(|f| fail_err("list", f))?;
        list.terminals
            .into_iter()
            .find(|t| t.id == self.id)
            .ok_or_else(|| anyhow!("terminal {} not found", quote(&self.id)))
    }

    fn send(&mut self, seq: u64, items: Vec<Item>) -> Result<Sent> {
        if let Some(last) = self.last_seq
            && seq <= last
        {
            self.settle();
            let owner = self.owned.is_some();
            let generation = self.generation;
            let conn = self.conn_id;
            let owner_seq = self.owner_seq;
            if seq == last
                && let Some(s) = &self.last_sent
            {
                return Ok(Sent {
                    duplicate: true,
                    owner,
                    generation,
                    conn,
                    owner_seq,
                    ..s.clone()
                });
            }
            return Ok(Sent {
                seq,
                duplicate: true,
                owner,
                generation,
                conn,
                owner_seq,
                ..Default::default()
            });
        }
        self.live()?;
        let mut sent = Sent {
            seq,
            ..Default::default()
        };
        for (i, item) in items.into_iter().enumerate() {
            match self.apply(item) {
                Ok(n) => sent.written.push(n),
                Err((code, message)) => {
                    sent.failed = Some(Failed {
                        item: i,
                        code,
                        message,
                    });
                    break;
                }
            }
        }
        // What termd said meanwhile: a take that ended or was reinstated, say.
        self.drain();
        sent.owner = self.owned.is_some();
        if !sent.owner {
            self.transient_gen = 0;
        }
        sent.generation = self.generation;
        sent.role_reason = self.role_reason.take();
        sent.conn = self.conn_id;
        sent.owner_seq = self.owner_seq;
        self.last_seq = Some(seq);
        self.last_sent = Some(sent.clone());
        Ok(sent)
    }

    /// Applies one item: the bytes termd wrote for the program, or termd's
    /// error code and message.
    fn apply(&mut self, item: Item) -> Result<u64, (String, String)> {
        let handle = self.handle;
        let fail = |f: Fail| match f {
            Fail::Lost(why) => (
                code::RESTART.to_string(),
                format!(
                    "termd dropped the input connection ({why}): this may not have reached the program, and isn't sent again"
                ),
            ),
            Fail::Owned { message, .. } => (code::OWNED.to_string(), message),
            Fail::Refused(c, m) => (c, m),
            Fail::Timeout => (
                "timeout".to_string(),
                format!(
                    "termd didn't answer in {}s: this may still reach the program",
                    REPLY_WAIT.as_secs()
                ),
            ),
        };
        match item {
            Item::Bytes(b) => self.input(&b).map_err(fail),
            Item::Key(mut k) => {
                k.handle = handle;
                self.request::<Written>(Op::Key(k))
                    .map(|w| w.written)
                    .map_err(fail)
            }
            Item::Paste { text, allow_unsafe } => self
                .request::<Written>(Op::Paste(g3d_wire::Paste {
                    handle,
                    text,
                    allow_unsafe: allow_unsafe.then_some(true),
                    more: None,
                }))
                .map(|w| w.written)
                .map_err(fail),
            Item::Mouse(mut m) => {
                if !m.col.is_finite() || !m.row.is_finite() {
                    return Err((
                        code::BAD_REQUEST.to_string(),
                        "mouse coordinates must be finite numbers".to_string(),
                    ));
                }
                m.handle = handle;
                self.request::<Written>(Op::Mouse(m))
                    .map(|w| w.written)
                    .map_err(fail)
            }
        }
    }

    /// Writes `bytes` as `INPUT`, then waits on a barrier request (`Op::Sync`
    /// on 1.9; `Op::Repaint` fallback on 1.8) for what termd made of them: an
    /// `error` event for the handle before the barrier's reply is the
    /// `INPUT`'s refusal.
    fn input(&mut self, bytes: &[u8]) -> Result<u64, Fail> {
        if bytes.is_empty() {
            return Ok(0);
        }
        let handle = self.handle;
        let use_sync = self.features.sync;
        let Some(conn) = self.conn.as_mut() else {
            return Err(Fail::Lost(
                self.lost.clone().unwrap_or_else(|| "no connection".into()),
            ));
        };
        let barrier_op = if use_sync {
            Op::Sync(g3d_wire::HandleOnly { handle })
        } else {
            Op::Repaint(g3d_wire::RepaintOp {
                handle,
                history_rows: None,
            })
        };
        let barrier = conn
            .input(handle, bytes)
            .map_err(g3d::ClientError::Io)
            .and_then(|()| conn.send_request(barrier_op));
        let req = match barrier {
            Ok(r) => r,
            Err(e) => return Err(self.failed(classify(e))),
        };
        // The barrier's reply within REPLY_WAIT in all, however many events
        // come first.
        let deadline = Instant::now() + REPLY_WAIT;
        let mut seen = Vec::new();
        let mut refused = None;
        let outcome = loop {
            let left = deadline.saturating_duration_since(Instant::now());
            if left.is_zero() {
                break Err(Fail::Timeout);
            }
            if let Err(e) = conn.set_read_timeout(Some(left.max(Duration::from_millis(1)))) {
                break Err(Fail::Lost(format!("termd connection: {e}")));
            }
            match conn.read_frame() {
                Ok(f) if f.ty == ty::REPLY => {
                    let reply: serde_json::Value =
                        serde_json::from_slice(&f.payload).unwrap_or_default();
                    if reply["req"].as_u64() != Some(req) {
                        continue;
                    }
                    let ok = reply["ok"].as_bool().unwrap_or(false);
                    let err_code = reply["error"]["code"].as_str().unwrap_or_default();
                    if use_sync {
                        if !ok && refused.is_none() {
                            let message = reply["error"]["message"]
                                .as_str()
                                .unwrap_or_default()
                                .to_string();
                            let c = if err_code.is_empty() {
                                "bad_request".to_string()
                            } else {
                                err_code.to_string()
                            };
                            refused = Some((c, message));
                        }
                    } else if refused.is_none()
                        && [code::NO_TERMINAL, code::NOT_SUBSCRIBED].contains(&err_code)
                    {
                        // 1.8 Repaint barrier is refused harmlessly on mode:"none";
                        // only NO_TERMINAL / NOT_SUBSCRIBED means the sub is gone.
                        let message = reply["error"]["message"].as_str().unwrap_or_default();
                        refused = Some((err_code.to_string(), message.to_string()));
                    }
                    break Ok(());
                }
                Ok(f) => {
                    if f.ty == ty::EVENT
                        && f.stream == handle
                        && refused.is_none()
                        && let Ok(Event::Error { code, message }) =
                            serde_json::from_slice::<Event>(&f.payload)
                    {
                        refused = Some((code, message));
                    } else {
                        seen.push(f);
                    }
                }
                Err(e) => break Err(classify(e)),
            }
        };
        let _ = conn.set_read_timeout(Some(REPLY_WAIT));
        for f in &seen {
            self.note(f);
        }
        match outcome {
            Err(f) => Err(self.failed(f)),
            Ok(()) => match refused {
                Some((c, m)) => Err(Fail::Refused(c, m)),
                None => Ok(bytes.len() as u64),
            },
        }
    }

    fn take(&mut self, opts: TakeOptions) -> Result<TakeOutcome> {
        if !opts.transient && opts.lease.is_some() {
            bail!("bad_request: lease requires transient: true");
        }
        if opts.recall && (!opts.transient || opts.lease.is_none()) {
            bail!("bad_request: recall requires transient: true and lease");
        }
        self.live()?;
        if opts.recall && !self.features.lease_recall {
            bail!("{UNSUPPORTED}: termd daemon lacks feature \"lease_recall\"");
        }
        // Resolve one-sided legacy sizes against current PTY size so termd 1.9
        // always receives either both sides or neither (take at current size).
        let (cols, rows) = match (opts.cols, opts.rows) {
            (Some(c), Some(r)) => (Some(c), Some(r)),
            (None, None) => (None, None),
            (Some(c), None) => (Some(c), Some(self.size.rows)),
            (None, Some(r)) => (Some(self.size.cols), Some(r)),
        };

        if self.features.has_1_9_take() {
            let op = Op::Take(g3d_wire::Take {
                handle: self.handle,
                cols,
                rows,
                if_vacant: opts.if_vacant.then_some(true),
                transient: opts.transient.then_some(true),
                lease: opts.lease,
                recall: opts.recall.then_some(true),
            });
            return match self.request::<g3d_wire::TakeReply>(op) {
                Ok(reply) => {
                    self.size = Size {
                        cols: reply.cols.or(cols).unwrap_or(self.size.cols),
                        rows: reply.rows.or(rows).unwrap_or(self.size.rows),
                    };
                    let is_transient = reply.transient.unwrap_or(opts.transient);
                    self.may_be_reinstated = false;
                    self.role_reason = None;
                    if !is_transient {
                        // A durable take keeps the size; drop any promised 1.8 legacy restore.
                        self.legacy_restore = None;
                    }
                    self.owned = Some(if is_transient {
                        Ownership::Transient
                    } else {
                        Ownership::Durable
                    });
                    self.remove_owner_entry();
                    if let Some(g) = reply.generation {
                        self.generation = g;
                    }
                    if let Some(s) = reply.owner_seq
                        && s > self.owner_seq
                    {
                        self.owner_seq = s;
                    }
                    self.transient_gen = if is_transient { self.generation } else { 0 };
                    Ok(TakeOutcome::Taken(Taken {
                        cols: self.size.cols,
                        rows: self.size.rows,
                        transient: reply.transient,
                        generation: reply.generation.unwrap_or(self.generation),
                        lease: reply.lease,
                        conn: self.conn_id,
                        owner_seq: self.owner_seq,
                    }))
                }
                Err(Fail::Owned { message, owner }) => Ok(TakeOutcome::Owned { message, owner }),
                Err(f) => Err(fail_err("take", f)),
            };
        }

        // 1.8 fallback: list + take (with relay-side chain preservation).
        if let Some(Ownership::Legacy {
            before,
            restore_on_close,
        }) = self.owned
        {
            if !restore_on_close && opts.transient {
                bail!("bad_request: already durable owner; release first");
            }
            if let (Some(c), Some(r)) = (cols, rows) {
                self.resize(c, r)?;
            }
            if restore_on_close && !opts.transient {
                self.own_legacy(before, false);
            }
            return Ok(TakeOutcome::Taken(Taken {
                cols: self.size.cols,
                rows: self.size.rows,
                transient: None,
                generation: self.generation,
                lease: None,
                conn: self.conn_id,
                owner_seq: self.owner_seq,
            }));
        }

        let t = self.info()?;
        if t.subscribers.own > 0 && opts.if_vacant {
            return Ok(TakeOutcome::Owned {
                message: format!(
                    "terminal {} {OWNED}: take it with force to take it from them",
                    quote(&self.id)
                ),
                owner: None,
            });
        }
        let sibling = if t.subscribers.own > 0 {
            self.owners
                .lock()
                .unwrap()
                .get(&self.key())
                .filter(|(sid, _)| *sid != self.sid)
                .map(|(_, before)| *before)
        } else {
            None
        };
        let before = sibling.unwrap_or(Size {
            cols: t.cols,
            rows: t.rows,
        });
        self.request::<serde_json::Value>(Op::Take(take_op_18(self.handle, cols, rows)))
            .map_err(|f| fail_err("take", f))?;
        self.own_legacy(before, opts.transient);
        self.size = Size {
            cols: cols.unwrap_or(t.cols),
            rows: rows.unwrap_or(t.rows),
        };
        Ok(TakeOutcome::Taken(Taken {
            cols: self.size.cols,
            rows: self.size.rows,
            transient: None,
            generation: self.generation,
            lease: None,
            conn: self.conn_id,
            owner_seq: self.owner_seq,
        }))
    }

    fn resize(&mut self, cols: u16, rows: u16) -> Result<Sized> {
        self.live()?;
        if !self.features.has_1_9_take() && self.owned.is_none() {
            bail!(
                "this session {NOT_OWNER} of terminal {}: take it first",
                quote(&self.id)
            );
        }
        match self.request::<serde_json::Value>(Op::Resize(g3d_wire::Resize {
            handle: self.handle,
            cols,
            rows,
        })) {
            Ok(_) => {
                // Drain frames queued strictly before Resize's reply (e.g. a
                // durable reinstatement `EVENT owner`) so `self.owner_seq` is
                // up to date without an extra syscall.
                if let Some(conn) = self.conn.as_mut() {
                    for f in conn.take_backlog() {
                        self.note(&f);
                    }
                }
                self.size = Size { cols, rows };
                self.may_be_reinstated = false;
                if self.owned.is_none() {
                    // Succeeded after 1.9 reinstated this durable owner before
                    // its `EVENT role own` was drained.
                    self.owned = Some(Ownership::Durable);
                }
                Ok(Sized {
                    cols,
                    rows,
                    generation: self.generation,
                    conn: self.conn_id,
                    owner_seq: self.owner_seq,
                })
            }
            Err(Fail::Refused(c, m)) if c == code::NOT_OWNER => {
                self.disown();
                bail!(
                    "this session {NOT_OWNER} of terminal {}: take it first ({m})",
                    quote(&self.id)
                );
            }
            Err(f) => Err(fail_err("resize", f)),
        }
    }

    /// Releases ownership in place: uses 1.9 `Op::Release` when advertised,
    /// else 1.8 resize (to `restore` or transient `before`) + `vacate()`.
    fn release(&mut self, restore: Option<Size>) -> Result<Sized> {
        self.live()?;
        if self.features.release {
            // If this session promised to restore a 1.8 pre-take size (even
            // across a 1.8->1.9 upgrade and subsequent takes), pass that size
            // explicitly as `restore` unless the caller supplied one.
            let effective_restore = restore.or(self.legacy_restore);
            let op = Op::Release(g3d_wire::Release {
                handle: self.handle,
                restore: effective_restore.map(|s| g3d_wire::Size {
                    cols: s.cols,
                    rows: s.rows,
                }),
            });
            return match self.request::<g3d_wire::ReleaseReply>(op) {
                Ok(reply) => {
                    self.disown();
                    self.role_reason = None;
                    self.transient_gen = 0;
                    if let Some(s) = reply.owner_seq
                        && s > self.owner_seq
                    {
                        self.owner_seq = s;
                    }
                    self.size = Size {
                        cols: reply.cols,
                        rows: reply.rows,
                    };
                    Ok(Sized {
                        cols: reply.cols,
                        rows: reply.rows,
                        generation: self.generation,
                        conn: self.conn_id,
                        owner_seq: self.owner_seq,
                    })
                }
                Err(Fail::Refused(c, m)) if c == code::NOT_OWNER => {
                    self.disown();
                    bail!(
                        "this session {NOT_OWNER} of terminal {}: {m}",
                        quote(&self.id)
                    );
                }
                Err(f) => Err(fail_err("release", f)),
            };
        }

        // 1.8 fallback: resize if restoring, then unsubscribe + resubscribe.
        if self.owned.is_none() {
            bail!(
                "this session {NOT_OWNER} of terminal {}: only the owner can release ownership",
                quote(&self.id)
            );
        }
        let target = restore.or(self.legacy_restore);
        if let Some(sz) = target {
            self.resize(sz.cols, sz.rows).map_err(|e| {
                e.context(
                    "putting back the size from before the take: the session still owns the terminal, and tries again when it closes",
                )
            })?;
        }
        self.vacate()?;
        Ok(Sized {
            cols: self.size.cols,
            rows: self.size.rows,
            generation: self.generation,
            conn: self.conn_id,
            owner_seq: self.owner_seq,
        })
    }

    fn viewport(&mut self, cols: u16, rows: u16) -> Result<()> {
        self.live()?;
        if !self.features.viewport {
            bail!("{UNSUPPORTED}: termd daemon lacks feature \"viewport\"");
        }
        self.request::<serde_json::Value>(Op::Viewport(g3d_wire::Viewport {
            handle: self.handle,
            cols,
            rows,
        }))
        .map_err(|f| fail_err("viewport", f))?;
        self.viewport = Some(Size { cols, rows });
        Ok(())
    }

    /// 1.8 fallback only: leaves the terminal without an owner by unsubscribing
    /// and subscribing again as `attach`.
    fn vacate(&mut self) -> Result<()> {
        self.disown();
        let res = self
            .request::<serde_json::Value>(Op::Unsubscribe(g3d_wire::HandleOnly {
                handle: self.handle,
            }))
            .map_err(|f| fail_err("unsubscribe", f))
            .and_then(|_| {
                self.request::<SubReply>(subscribe_op(&self.id, None))
                    .map_err(|f| fail_err("subscribe", f))
            });
        match res {
            Ok(reply) => {
                self.size = Size {
                    cols: reply.cols,
                    rows: reply.rows,
                };
                Ok(())
            }
            Err(e) => {
                self.gone = Some(format!(
                    "leaving terminal {} without an owner failed: {e:#}",
                    quote(&self.id)
                ));
                Err(e)
            }
        }
    }

    /// Ends the session:
    /// - 1.9 durable: unsubscribe without restoring size.
    /// - 1.9 transient: `Op::Unsubscribe` (NOT `Op::Release` and NOT manual
    ///   `resize`) so termd atomically restores `pre_lease_size`, reinstates
    ///   `prior_owner`, AND keeps the inert `last_lease` recall record for
    ///   same-generation reconnects. Rollout-only exception: if this session
    ///   still carries a promised 1.8 `legacy_restore` size from before a
    ///   1.8->1.9 upgrade (followed only by transient takes), `shutdown` sends
    ///   `Op::Release { restore: Some(before) }` before `Op::Unsubscribe` so
    ///   the promised legacy restore size wins over termd's `pre_lease_size`
    ///   (dropping `last_lease` recall for that one-time rollout path).
    /// - 1.8 transient (`Legacy { restore_on_close: true }`): redial once if
    ///   dropped and resize back to `before`, then unsubscribe.
    fn shutdown(&mut self) -> Option<String> {
        let mut note = None;
        if self.legacy_restore.is_some() && self.gone.is_none() {
            let res = self.live().and_then(|()| match self.legacy_restore {
                Some(before) if self.owned.is_some() => {
                    if self.features.release {
                        // Rollout-only exception: send `Op::Release` with the
                        // promised 1.8 `restore` size before `unsubscribe` so
                        // it wins over termd 1.9's `pre_lease_size`.
                        self.release(Some(before)).map(|_| ())
                    } else {
                        self.resize(before.cols, before.rows).map(|_| ())
                    }
                }
                _ => Ok(()),
            });
            if let Err(e) = res {
                note = Some(format!(
                    "the size from before its take wasn't put back: {e:#}"
                ));
            }
        }
        self.disown();
        // Unsubscribed before the connection closes, so the subscription (an
        // owner's role with it, and on 1.9 any transient lease restore +
        // reinstatement) has completed before `close` returns.
        if self.gone.is_none() && self.conn.is_some() {
            let _ = self.request::<g3d_wire::Empty>(Op::Unsubscribe(g3d_wire::HandleOnly {
                handle: self.handle,
            }));
        }
        self.conn = None;
        if self.gone.is_none() {
            self.gone = Some("the input session closed".into());
        }
        note
    }
}

fn take_op_18(handle: u32, cols: Option<u16>, rows: Option<u16>) -> g3d_wire::Take {
    g3d_wire::Take {
        handle,
        cols,
        rows,
        if_vacant: None,
        transient: None,
        lease: None,
        recall: None,
    }
}

fn subscribe_op(id: &str, viewport: Option<Size>) -> Op {
    Op::Subscribe(g3d_wire::Subscribe {
        id: id.to_owned(),
        mode: g3d_wire::Mode::None,
        role: Role::Attach,
        history_rows: None,
        flow: Some(g3d_wire::Flow::Lossy),
        cols: None,
        rows: None,
        if_vacant: None,
        transient: None,
        lease: None,
        state_events: None,
        suspended: None,
        last_created_at: None,
        viewport: viewport.map(|s| g3d_wire::Size {
            cols: s.cols,
            rows: s.rows,
        }),
    })
}

fn fail_err(op: &str, f: Fail) -> anyhow::Error {
    match f {
        Fail::Lost(why) => anyhow!("termd dropped the input connection during {op} ({why})"),
        Fail::Owned { message, .. } => anyhow!("termd refused {op}: {}: {message}", code::OWNED),
        Fail::Refused(c, m) => anyhow!("termd refused {op}: {c}: {m}"),
        Fail::Timeout => anyhow!("termd didn't answer {op} in {}s", REPLY_WAIT.as_secs()),
    }
}

/// Dials `ns` and subscribes to terminal `id` for input only, waiting up to
/// `wait` for termd's reply.
fn attach(
    ns: &str,
    id: &str,
    client: &str,
    viewport: Option<Size>,
    wait: Duration,
) -> Result<(g3d::Client, SubReply)> {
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
    conn.set_read_timeout(Some(wait))
        .and_then(|()| conn.stream().set_write_timeout(Some(wait)))
        .map_err(|e| anyhow!("termd connection: {e}"))?;
    let sub_vp = viewport.filter(|_| conn.welcome.features.iter().any(|f| f == "viewport"));
    let reply: SubReply = match crate::wire::request(&mut conn, subscribe_op(id, sub_vp)) {
        Ok(r) => r,
        Err(e) if is_wire_code(&e, code::NO_TERMINAL) => {
            return Err(e.context(format!("terminal {} not found", quote(id))));
        }
        Err(e) => return Err(e.context(format!("subscribing to terminal {}", quote(id)))),
    };
    Ok((conn, reply))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn dummy_session(owned: Option<Ownership>) -> Session {
        Session {
            ns: "ns".into(),
            id: "t1".into(),
            client: "rmuxai-input/laptop-2".into(),
            sid: "s1".into(),
            owners: Arc::new(Mutex::new(HashMap::new())),
            features: Features {
                take_if_vacant: true,
                release: true,
                transient_take: true,
                lease_recall: true,
                viewport: true,
                sync: true,
            },
            instance: Some("inst-1".into()),
            generation: 1,
            conn_id: 0,
            owner_seq: 0,
            conn: None,
            handle: 7,
            size: Size { cols: 80, rows: 24 },
            viewport: None,
            last_seq: None,
            last_sent: None,
            owned,
            legacy_restore: match owned {
                Some(Ownership::Legacy {
                    before,
                    restore_on_close: true,
                }) => Some(before),
                _ => None,
            },
            may_be_reinstated: false,
            role_reason: None,
            transient_gen: 0,
            lost: None,
            gone: None,
        }
    }

    fn role_frame(handle: u32, payload: &str) -> Frame {
        Frame {
            ty: ty::EVENT,
            flags: 0,
            stream: handle,
            payload: payload.as_bytes().to_vec(),
        }
    }

    #[test]
    fn note_handles_role_upgrade_as_lease_end_without_reinstatement() {
        let mut s = dummy_session(Some(Ownership::Transient));
        s.note(&role_frame(
            7,
            r#"{"ev":"role","role":"attach","reason":"upgrade"}"#,
        ));
        assert!(s.owned.is_none());
        assert!(!s.may_be_reinstated);
        assert_eq!(s.role_reason.as_deref(), Some("upgrade"));

        // Even if durable, an explicit `upgrade` reason clears ownership outright
        // without marking `may_be_reinstated`.
        let mut d = dummy_session(Some(Ownership::Durable));
        d.note(&role_frame(
            7,
            r#"{"ev":"role","role":"attach","reason":"upgrade"}"#,
        ));
        assert!(d.owned.is_none());
        assert!(!d.may_be_reinstated);
        assert_eq!(d.role_reason.as_deref(), Some("upgrade"));
    }

    #[test]
    fn note_preserves_reinstatement_and_sanitizes_role_reason() {
        let mut d = dummy_session(Some(Ownership::Durable));
        d.note(&role_frame(
            7,
            r#"{"ev":"role","role":"attach","reason":"take"}"#,
        ));
        assert!(d.owned.is_none());
        assert!(d.may_be_reinstated);
        assert_eq!(d.role_reason.as_deref(), Some("take"));

        d.note(&role_frame(
            7,
            r#"{"ev":"role","role":"own","reason":"release\u001b\u202e"}"#,
        ));
        assert!(matches!(d.owned, Some(Ownership::Durable)));
        assert!(!d.may_be_reinstated);
        assert_eq!(d.role_reason.as_deref(), Some("release"));
    }
}
