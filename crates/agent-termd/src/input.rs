//! Typing into a terminal for a viewer elsewhere: what the bus's `input` op
//! serves (`agent screen NAME@HOST` with a view that types), and what `agent
//! screen NAME` runs in its own process for an agent on this host.
//!
//! Each session holds a termd connection of its own, subscribed to one
//! terminal as `attach` with `mode: "none"`: termd's input-only subscription,
//! which may send `INPUT`, `key` and `paste` but gets no output. The screen a
//! viewer sees comes from a separate `watch` stream (`crate::screen`), which
//! this never touches.
//!
//! A batch of items is applied in order on that one connection: bytes as
//! `INPUT`, a key event as termd's `key`, a paste as its `paste`. termd answers
//! `key` and `paste`, but not `INPUT`: a refused `INPUT` comes back as an
//! `error` event. So after each `INPUT` the session sends a `repaint` (which an
//! input-only subscription is refused, harmlessly) as a barrier: termd's
//! terminal thread handles a connection's input and that request in order, so
//! an `error` event for the `INPUT` arrives before the barrier's reply. The
//! first item termd refuses ends the batch; the items after it aren't sent.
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
//! A session may take the terminal (become its owner, as termd's `take`) and
//! resize it. The size before the take is kept, and put back when the session
//! releases it, closes, or idles out, if it still owns the terminal then. A
//! forced take that displaces another of the relay's sessions keeps that
//! one's size from before, so a chain of takes still ends at the first size.

use std::collections::HashMap;
use std::io;
use std::sync::{Arc, Condvar, Mutex, Weak};
use std::time::{Duration, Instant, SystemTime};

use agent_base::gostd::strconv::quote;
use anyhow::{Result, anyhow, bail};
use g3d_wire::frame::{Frame, ty};
use g3d_wire::{Event, Op, Role, code};

use crate::screen::{may_pass, random_id};
use crate::wire::{dial_namespace_for, is_not_running, is_wire_code};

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
}

/// What a batch did: the bytes termd wrote for each item applied (an
/// `INPUT`'s own length), and the item termd refused, if one was (the items
/// after it weren't sent). `duplicate`: the batch's `seq` was applied before,
/// so nothing was this time (for the last `seq`, the answer is that batch's).
/// `owner`: whether the session owns the terminal after it (someone else's
/// take ends that; a take whose answer was lost may have begun it).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Sent {
    pub seq: u64,
    pub written: Vec<u64>,
    pub duplicate: bool,
    pub failed: Option<Failed>,
    pub owner: bool,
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

/// What a resize refused because the session doesn't own the terminal says.
pub const NOT_OWNER: &str = "isn't the owner";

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

struct Inner {
    limits: Limits,
    sessions: Mutex<HashMap<String, Arc<Entry>>>,
    owners: Owners,
    on_close: Option<CloseHook>,
    reap_stop: Arc<(Mutex<bool>, Condvar)>,
}

impl Drop for Inner {
    fn drop(&mut self) {
        let (lock, cv) = &*self.reap_stop;
        *lock.lock().unwrap() = true;
        cv.notify_all();
    }
}

/// Which of a relay's sessions owns which terminal (namespace, id), and the
/// size it puts back: a forced take that displaces one of them puts back
/// that one's size, not the size the displaced take set.
type Owners = Arc<Mutex<HashMap<(String, String), (String, Size)>>>;

struct Entry {
    id: String,
    label: Label,
    opened_at: SystemTime,
    opened: Instant,
    /// Whether the 60s idle reaper may close this session (true for legacy
    /// callers without a viewer liveliness token; false for watched sessions).
    idle_reap: bool,
    last_use: Mutex<Instant>,
    sess: Mutex<Session>,
}

impl Entry {
    fn touch(&self) {
        *self.last_use.lock().unwrap() = Instant::now();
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
        let reap_stop = Arc::new((Mutex::new(false), Condvar::new()));
        let inner = Arc::new(Inner {
            limits,
            sessions: Mutex::new(HashMap::new()),
            owners: Arc::default(),
            on_close,
            reap_stop: Arc::clone(&reap_stop),
        });
        let weak = Arc::downgrade(&inner);
        let every = (limits.idle / 4).clamp(Duration::from_millis(10), Duration::from_secs(5));
        let _ = std::thread::Builder::new()
            .name("input-reaper".into())
            .spawn(move || reap(weak, reap_stop, every));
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
        self.open_with_idle(ns, id, label, true)
    }

    /// Starts a session as [`Relay::open`] does, but exempt from the idle
    /// reaper because the caller's liveliness token controls its lifetime.
    pub fn open_watched(&self, ns: &str, id: &str, label: Label) -> Result<Opened> {
        self.open_with_idle(ns, id, label, false)
    }

    fn open_with_idle(&self, ns: &str, id: &str, label: Label, idle_reap: bool) -> Result<Opened> {
        if self.len() >= self.inner.limits.max_sessions {
            return Err(self.full());
        }
        let sid = random_id()?;
        let sess = Session::open(ns, id, &sid, Arc::clone(&self.inner.owners))?;
        let opened = Opened {
            session: sid,
            handle: sess.handle,
            cols: sess.size.cols,
            rows: sess.size.rows,
            instance: sess.instance.clone().unwrap_or_default(),
            generation: sess.generation,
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
                last_use: Mutex::new(Instant::now()),
                sess: Mutex::new(sess),
            }),
        );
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
    /// given. Refused when another subscriber owns it, unless `force`. The
    /// size before is put back when the session lets go.
    pub fn take(
        &self,
        session: &str,
        cols: Option<u16>,
        rows: Option<u16>,
        force: bool,
    ) -> Result<Size> {
        self.with(session, |s| s.take(cols, rows, force))
    }

    /// Resizes the terminal: only for a session that owns it.
    pub fn resize(&self, session: &str, cols: u16, rows: u16) -> Result<Size> {
        self.with(session, |s| s.resize(cols, rows))
    }

    /// Lets go of the terminal: puts its size back and leaves it without an
    /// owner, if the session still owns it. Returns the size after.
    pub fn release(&self, session: &str) -> Result<Size> {
        self.with(session, |s| s.release())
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
        for e in entries {
            self.inner.finish(&e, why);
        }
    }

    /// Runs one idle-reap sweep immediately, returning how many sessions were
    /// closed. Test helper (enabled by feature `testing`).
    #[cfg(feature = "testing")]
    pub fn reap_now(&self) -> usize {
        reap_once(&self.inner)
    }

    /// Moves `session`'s `last_use` back by `age`, so tests can drive the idle
    /// reaper deterministically without waiting on wall-clock timers.
    #[cfg(feature = "testing")]
    pub fn backdate_last_use(&self, session: &str, age: Duration) {
        if let Some(e) = self.inner.sessions.lock().unwrap().get(session).cloned() {
            let mut lu = e.last_use.lock().unwrap();
            *lu = Instant::now().checked_sub(age).unwrap_or(*lu);
        }
    }
}

impl Inner {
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

fn reap_once(inner: &Inner) -> usize {
    let idle = inner.limits.idle;
    let mut stale = Vec::new();
    inner.sessions.lock().unwrap().retain(|_, e| {
        if !e.idle_reap {
            return true;
        }
        let old = e.last_use.lock().unwrap().elapsed() >= idle;
        // One in use holds its lock: it isn't idle.
        if old && e.sess.try_lock().is_ok() {
            stale.push(Arc::clone(e));
            return false;
        }
        true
    });
    let count = stale.len();
    for e in stale {
        inner.finish(&e, "idle");
    }
    count
}

/// Closes the sessions nothing used for the idle time, until the relay goes.
fn reap(weak: Weak<Inner>, stop: Arc<(Mutex<bool>, Condvar)>, every: Duration) {
    let (lock, cv) = &*stop;
    loop {
        let stopped = lock.lock().unwrap();
        if *stopped {
            return;
        }
        let (stopped, _) = cv.wait_timeout(stopped, every).unwrap();
        if *stopped {
            return;
        }
        drop(stopped);
        let Some(inner) = weak.upgrade() else {
            return;
        };
        reap_once(&inner);
    }
}

/// One session's subscription.
struct Session {
    ns: String,
    id: String,
    /// The session's own id, as the relay's owners know it.
    sid: String,
    owners: Owners,
    conn: Option<g3d::Client>,
    /// The namespace's identity when the session opened (PROTOCOL.md
    /// "Restarts": the same instance means the same terminals).
    instance: Option<String>,
    /// The brain generation from termd's `WELCOME` (0 if absent).
    generation: u64,
    handle: u32,
    /// The terminal's size as last heard.
    size: Size,
    last_seq: Option<u64>,
    last_sent: Option<Sent>,
    /// While the session owns the terminal: the size to put back.
    owned: Option<Size>,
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
        g3d::ClientError::Wire(we) => Fail::Refused(we.code, we.message),
        g3d::ClientError::Protocol(m) => Fail::Lost(format!("termd: protocol: {m}")),
    }
}

impl Session {
    fn open(ns: &str, id: &str, sid: &str, owners: Owners) -> Result<Session> {
        let (conn, reply) = attach(ns, id, REPLY_WAIT)?;
        Ok(Session {
            ns: ns.to_owned(),
            id: id.to_owned(),
            sid: sid.to_owned(),
            owners,
            instance: conn.welcome.instance.clone(),
            generation: conn.welcome.generation.unwrap_or(0),
            conn: Some(conn),
            handle: reply.handle,
            size: Size {
                cols: reply.cols,
                rows: reply.rows,
            },
            last_seq: None,
            last_sent: None,
            owned: None,
            lost: None,
            gone: None,
        })
    }

    /// Reads what termd sent meanwhile (events: a role taken away, a size,
    /// the terminal closing), without waiting; a connection found gone is
    /// noted, for [`Session::live`] to subscribe again.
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
    /// terminal, so what it says about owning orders after anything its
    /// caller saw before asking. termd tells a displaced owner with a `role`
    /// event, queued on the owner's connection before termd answers the take
    /// (or own subscribe) on the taker's: the taker can have its answer while
    /// the event isn't in this socket yet, and a drain alone would miss it.
    /// termd writes a connection's frames in the order it queued them, so a
    /// `ping`'s reply comes after the event. A failed ping drops the
    /// connection, as any request's failure does (the next use subscribes
    /// again).
    fn settle(&mut self) {
        self.drain();
        if self.owned.is_some() && self.conn.is_some() {
            let _ = self.request::<g3d_wire::Empty>(Op::Ping);
            self.drain();
        }
    }

    /// Follows an event: a role taken away, a new size, the terminal gone.
    fn note(&mut self, f: &Frame) {
        if f.ty != ty::EVENT || f.stream != self.handle {
            return;
        }
        match serde_json::from_slice::<Event>(&f.payload) {
            Ok(Event::Role { role }) if role != Role::Own => self.disown(),
            Ok(Event::Size { cols, rows, .. }) => self.size = Size { cols, rows },
            Ok(Event::Closed) => {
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
            Fail::Refused(..) => {}
        }
        f
    }

    fn key(&self) -> (String, String) {
        (self.ns.clone(), self.id.clone())
    }

    /// The session owns the terminal now, and puts `before` back when it
    /// lets go.
    fn own(&mut self, before: Size) {
        self.owned = Some(before);
        self.owners
            .lock()
            .unwrap()
            .insert(self.key(), (self.sid.clone(), before));
    }

    /// The session no longer owns the terminal.
    fn disown(&mut self) {
        self.owned = None;
        let mut owners = self.owners.lock().unwrap();
        let key = self.key();
        if owners.get(&key).is_some_and(|(sid, _)| *sid == self.sid) {
            owners.remove(&key);
        }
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
    /// handle. A take in force when it dropped is taken again only if the
    /// terminal is still as the session left it (no owner, its size): else
    /// someone else has it, and the session doesn't own it any more.
    fn resubscribe(&mut self) -> Result<()> {
        let why = self
            .lost
            .take()
            .unwrap_or_else(|| "the connection closed".into());
        let until = Instant::now() + RESUBSCRIBE_WINDOW;
        let mut delay = Duration::from_millis(50);
        loop {
            let err = match attach(&self.ns, &self.id, REPLY_WAIT) {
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
                    self.generation = conn.welcome.generation.unwrap_or(self.generation);
                    self.conn = Some(conn);
                    let was = self.size;
                    self.size = Size {
                        cols: reply.cols,
                        rows: reply.rows,
                    };
                    if self.owned.is_some() {
                        self.retake(was);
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

    /// After a new subscription: takes the terminal back if nobody owns it
    /// and its size is the one the session left (`was`); else lets the take
    /// go, without putting a size back (it isn't the session's any more).
    /// When the take back fails, one take at the size from before the
    /// session's take puts that back, and the terminal is left without an
    /// owner.
    fn retake(&mut self, was: Size) {
        let Some(before) = self.owned else {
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
        let back = Op::Take(take_op(self.handle, None, None));
        if self.request::<serde_json::Value>(back).is_ok() {
            return;
        }
        self.disown();
        if self.conn.is_none() {
            return;
        }
        let restore = Op::Take(take_op(self.handle, Some(before.cols), Some(before.rows)));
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

    /// The terminal as termd's `list` shows it.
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
            if seq == last
                && let Some(s) = &self.last_sent
            {
                return Ok(Sent {
                    duplicate: true,
                    owner,
                    ..s.clone()
                });
            }
            return Ok(Sent {
                seq,
                duplicate: true,
                owner,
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
        // What termd said meanwhile: a take that ended, say.
        self.drain();
        sent.owner = self.owned.is_some();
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

    /// Writes `bytes` as `INPUT`, then waits on a barrier request for what
    /// termd made of them: an `error` event for the handle before the
    /// barrier's reply is the `INPUT`'s refusal.
    fn input(&mut self, bytes: &[u8]) -> Result<u64, Fail> {
        if bytes.is_empty() {
            return Ok(0);
        }
        let handle = self.handle;
        let Some(conn) = self.conn.as_mut() else {
            return Err(Fail::Lost(
                self.lost.clone().unwrap_or_else(|| "no connection".into()),
            ));
        };
        let barrier = conn
            .input(handle, bytes)
            .map_err(g3d::ClientError::Io)
            .and_then(|()| {
                conn.send_request(Op::Repaint(g3d_wire::RepaintOp {
                    handle,
                    history_rows: None,
                }))
            });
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
                    let code = reply["error"]["code"].as_str().unwrap_or_default();
                    // The barrier itself is refused (an input-only
                    // subscription has no screen to repaint); what matters is
                    // that the subscription is still there.
                    if refused.is_none()
                        && [code::NO_TERMINAL, code::NOT_SUBSCRIBED].contains(&code)
                    {
                        let message = reply["error"]["message"].as_str().unwrap_or_default();
                        refused = Some((code.to_string(), message.to_string()));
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

    fn take(&mut self, cols: Option<u16>, rows: Option<u16>, force: bool) -> Result<Size> {
        self.live()?;
        if self.owned.is_some() {
            // Already the owner: a take with a size resizes.
            if cols.is_some() || rows.is_some() {
                let size = Size {
                    cols: cols.unwrap_or(self.size.cols),
                    rows: rows.unwrap_or(self.size.rows),
                };
                return self.resize(size.cols, size.rows);
            }
            return Ok(self.size);
        }
        // termd has no take-if-vacant: an owner that subscribes between this
        // list and the take below is displaced as if forced (a window of one
        // round trip).
        let t = self.info()?;
        if t.subscribers.own > 0 && !force {
            bail!(
                "terminal {} {OWNED}: take it with force to take it from them",
                quote(&self.id)
            );
        }
        // Displacing another of this relay's sessions: the size to put back
        // is the one from before that session's take.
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
        self.request::<serde_json::Value>(Op::Take(take_op(self.handle, cols, rows)))
            .map_err(|f| fail_err("take", f))?;
        self.own(before);
        self.size = Size {
            cols: cols.unwrap_or(t.cols),
            rows: rows.unwrap_or(t.rows),
        };
        Ok(self.size)
    }

    fn resize(&mut self, cols: u16, rows: u16) -> Result<Size> {
        self.live()?;
        if self.owned.is_none() {
            bail!(
                "this session {NOT_OWNER} of terminal {}: take it first",
                quote(&self.id)
            );
        }
        self.request::<serde_json::Value>(Op::Resize(g3d_wire::Resize {
            handle: self.handle,
            cols,
            rows,
        }))
        .map_err(|f| fail_err("resize", f))?;
        self.size = Size { cols, rows };
        Ok(self.size)
    }

    /// Puts the size from before the take back, if the session still owns
    /// the terminal, and leaves it without an owner (unsubscribing, then
    /// subscribing again as `attach`). A resize refused leaves the session
    /// the owner, saying so: closing it (or its idling out) tries again.
    fn release(&mut self) -> Result<Size> {
        self.live()?;
        let Some(before) = self.owned else {
            return Ok(self.size);
        };
        self.resize(before.cols, before.rows).map_err(|e| {
            e.context(
                "putting back the size from before the take: the session still owns the terminal, and tries again when it closes",
            )
        })?;
        self.vacate()?;
        Ok(self.size)
    }

    /// Leaves the terminal without an owner: unsubscribes, then subscribes
    /// again as `attach`. Failing, the session can't go on, and closes.
    fn vacate(&mut self) -> Result<()> {
        self.disown();
        let res = self
            .request::<serde_json::Value>(Op::Unsubscribe(g3d_wire::HandleOnly {
                handle: self.handle,
            }))
            .map_err(|f| fail_err("unsubscribe", f))
            .and_then(|_| {
                self.request::<SubReply>(subscribe_op(&self.id))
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

    /// Ends the session: the take let go of (the size put back: a dropped
    /// connection is dialed again once, for at most RESUBSCRIBE_WINDOW), the
    /// connection closed. Returns why a size it should have put back wasn't.
    fn shutdown(&mut self) -> Option<String> {
        let mut note = None;
        if self.owned.is_some() && self.gone.is_none() {
            let res = self.live().and_then(|()| match self.owned {
                Some(before) => self.resize(before.cols, before.rows).map(|_| ()),
                // Retaking it failed: someone else has it.
                None => Ok(()),
            });
            if let Err(e) = res {
                note = Some(format!(
                    "the size from before its take wasn't put back: {e:#}"
                ));
            }
        }
        self.disown();
        // Unsubscribed before the connection closes, so the subscription (an
        // owner's role with it) is gone from termd when the session is: termd
        // answers an unsubscribe once it has dropped it, but drops the
        // subscriptions of a closed connection only when it gets to them.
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

fn take_op(handle: u32, cols: Option<u16>, rows: Option<u16>) -> g3d_wire::Take {
    g3d_wire::Take {
        handle,
        cols,
        rows,
        if_vacant: None,
        transient: None,
        lease: None,
    }
}

fn subscribe_op(id: &str) -> Op {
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
        viewport: None,
    })
}

fn fail_err(op: &str, f: Fail) -> anyhow::Error {
    match f {
        Fail::Lost(why) => anyhow!("termd dropped the input connection during {op} ({why})"),
        Fail::Refused(c, m) => anyhow!("termd refused {op}: {c}: {m}"),
        Fail::Timeout => anyhow!("termd didn't answer {op} in {}s", REPLY_WAIT.as_secs()),
    }
}

/// Dials `ns` and subscribes to terminal `id` for input only, waiting up to
/// `wait` for termd's reply.
fn attach(ns: &str, id: &str, wait: Duration) -> Result<(g3d::Client, SubReply)> {
    let mut conn = match dial_namespace_for(ns, true) {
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
    let reply: SubReply = match crate::wire::request(&mut conn, subscribe_op(id)) {
        Ok(r) => r,
        Err(e) if is_wire_code(&e, code::NO_TERMINAL) => {
            return Err(e.context(format!("terminal {} not found", quote(id))));
        }
        Err(e) => return Err(e.context(format!("subscribing to terminal {}", quote(id)))),
    };
    Ok((conn, reply))
}
