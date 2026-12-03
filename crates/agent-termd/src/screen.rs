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
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, Weak};
use std::time::{Duration, Instant};

use agent_base::gostd::strconv::quote;
use anyhow::{Result, anyhow, bail};
use g3d_wire::frame::{self, Frame, ty};

use crate::wire::{dial_namespace, is_not_running, is_wire_code, request};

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
            max_streams: 16,
            idle: Duration::from_secs(60),
            poll: Duration::from_secs(20),
            max_bytes: 256 << 10,
        }
    }
}

/// A stream [`Relay::open`] started: its id, and termd's `subscribe` reply.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Opened {
    pub stream: String,
    pub handle: u32,
    pub cols: u16,
    pub rows: u16,
    pub seq: u64,
}

/// What one pull read: termd's frames, whole and in order (empty when none
/// came in time), the output position after them, and whether termd resynced
/// the stream (`lagged`) or the terminal is gone (`closed`, and so is the
/// stream).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Pulled {
    pub frames: Vec<u8>,
    pub seq: u64,
    pub lagged: bool,
    pub closed: bool,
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

/// How often a waiting pull looks up to see whether it should stop.
const PULL_SLICE: Duration = Duration::from_millis(200);

/// Relays terminals' screens, a stream per viewer. Clones share the streams.
#[derive(Clone)]
pub struct Relay {
    inner: Arc<Inner>,
}

struct Inner {
    limits: Limits,
    streams: Mutex<HashMap<String, Arc<Entry>>>,
}

struct Entry {
    last_pull: Mutex<Instant>,
    /// Set by close: a pull waiting on the stream returns.
    closing: AtomicBool,
    sub: Mutex<Sub>,
}

impl Entry {
    fn touch(&self) {
        *self.last_pull.lock().unwrap() = Instant::now();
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
        let inner = Arc::new(Inner {
            limits,
            streams: Mutex::new(HashMap::new()),
        });
        let weak = Arc::downgrade(&inner);
        let every = (limits.idle / 4).clamp(Duration::from_millis(10), Duration::from_secs(5));
        let _ = std::thread::Builder::new()
            .name("screen-reaper".into())
            .spawn(move || reap(weak, every));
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
    /// The frames wait for the first [`Relay::next`].
    pub fn open(&self, ns: &str, id: &str, history_rows: u32) -> Result<Opened> {
        self.check_room()?;
        let sub = Sub::subscribe(ns, id, history_rows.min(MAX_HISTORY_ROWS))?;
        let opened = Opened {
            stream: random_id()?,
            handle: sub.handle,
            cols: sub.cols,
            rows: sub.rows,
            seq: sub.seq,
        };
        let mut streams = self.inner.streams.lock().unwrap();
        if streams.len() >= self.inner.limits.max_streams {
            drop(streams);
            return Err(self.full());
        }
        streams.insert(
            opened.stream.clone(),
            Arc::new(Entry {
                last_pull: Mutex::new(Instant::now()),
                closing: AtomicBool::new(false),
                sub: Mutex::new(sub),
            }),
        );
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
    /// stopping). A stream whose terminal closed, or that failed, is gone
    /// after this pull.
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
        let Ok(mut sub) = entry.sub.try_lock() else {
            bail!("screen stream {} already has a pull waiting", quote(stream));
        };
        let max = match max_bytes {
            0 => limits.max_bytes,
            n => n.min(limits.max_bytes),
        };
        entry.touch();
        let stop_or_closing = || stop() || entry.closing.load(Ordering::SeqCst);
        let res = sub.pull(max, limits.poll, &stop_or_closing);
        entry.touch();
        if res.is_err() || sub.closed {
            drop(sub);
            self.remove(stream, &entry);
        }
        res
    }

    /// Closes `stream`; one already gone is no error. A pull waiting on it
    /// returns.
    pub fn close(&self, stream: &str) {
        let entry = self.inner.streams.lock().unwrap().remove(stream);
        if let Some(e) = entry {
            e.closing.store(true, Ordering::SeqCst);
        }
    }

    fn remove(&self, stream: &str, entry: &Arc<Entry>) {
        let mut streams = self.inner.streams.lock().unwrap();
        if streams.get(stream).is_some_and(|e| Arc::ptr_eq(e, entry)) {
            streams.remove(stream);
        }
    }
}

/// Closes the streams nobody pulled for the idle time, until the relay goes.
fn reap(weak: Weak<Inner>, every: Duration) {
    loop {
        std::thread::sleep(every);
        let Some(inner) = weak.upgrade() else {
            return;
        };
        let idle = inner.limits.idle;
        inner.streams.lock().unwrap().retain(|_, e| {
            let stale = e.last_pull.lock().unwrap().elapsed() >= idle;
            // A pull in progress holds the lock: that stream isn't idle.
            !(stale && e.sub.try_lock().is_ok())
        });
    }
}

/// One stream's subscription.
struct Sub {
    ns: String,
    id: String,
    conn: Option<g3d::Client>,
    /// The namespace's identity when the stream opened (PROTOCOL.md
    /// "Restarts": the same instance means the same terminals).
    instance: Option<String>,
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
    fn subscribe(ns: &str, id: &str, history_rows: u32) -> Result<Sub> {
        let (conn, reply, backlog) = subscribe(ns, id, history_rows, SUBSCRIBE_REPLY_WAIT)?;
        Ok(Sub {
            ns: ns.to_owned(),
            id: id.to_owned(),
            instance: conn.welcome.instance.clone(),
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

    fn pull(&mut self, max: usize, poll: Duration, stop: &dyn Fn() -> bool) -> Result<Pulled> {
        if let Some(e) = self.failed.take() {
            bail!("{e}");
        }
        let deadline = Instant::now() + poll;
        let mut out = Vec::new();
        let mut lagged = false;
        while !self.closed {
            let f = match self.queue.pop_front() {
                Some(f) => f,
                None => {
                    let wait = if out.is_empty() {
                        let left = deadline.saturating_duration_since(Instant::now());
                        if left.is_zero() || stop() {
                            break;
                        }
                        Some(left.min(PULL_SLICE))
                    } else {
                        None
                    };
                    let Some(conn) = self.conn.as_mut() else {
                        if !out.is_empty() {
                            break;
                        }
                        let why = self.lost.take().unwrap_or_default();
                        let until = (Instant::now() + RESUBSCRIBE_WINDOW)
                            .min(deadline + RESUBSCRIBE_PAST_POLL);
                        if !self.resubscribe(&why, stop, until)? {
                            // Stopped first: the next pull tries again.
                            self.lost = Some(why);
                            break;
                        }
                        continue;
                    };
                    match read_one(conn, wait) {
                        Got::Frame(f) => f,
                        Got::Nothing if out.is_empty() => continue,
                        Got::Nothing => break,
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
                Ok(g3d_wire::Event::Closed) => self.closed = true,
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
    fn resubscribe(&mut self, why: &str, stop: &dyn Fn() -> bool, until: Instant) -> Result<bool> {
        let mut delay = Duration::from_millis(50);
        loop {
            let wake = Instant::now() + delay;
            while Instant::now() < wake {
                if stop() {
                    return Ok(false);
                }
                std::thread::sleep(
                    wake.saturating_duration_since(Instant::now())
                        .min(Duration::from_millis(50)),
                );
            }
            let wait = until
                .saturating_duration_since(Instant::now())
                .clamp(Duration::from_millis(100), SUBSCRIBE_REPLY_WAIT);
            let err = match subscribe(&self.ns, &self.id, 0, wait) {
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
) -> Result<(g3d::Client, SubReply, Vec<Frame>)> {
    let mut conn = match dial_namespace(ns) {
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
        }),
    ) {
        Ok(r) => r,
        Err(e) if is_wire_code(&e, g3d_wire::code::NO_TERMINAL) => {
            return Err(e.context(format!("terminal {} not found", quote(id))));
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

/// Reads one frame from `conn`: waiting up to `wait`, or with `None` only
/// what is there already.
fn read_one(conn: &mut g3d::Client, wait: Option<Duration>) -> Got {
    let set = match wait {
        Some(d) => conn.set_read_timeout(Some(d.max(Duration::from_millis(1)))),
        None => conn.stream().set_nonblocking(true),
    };
    if let Err(e) = set {
        return Got::Failed(anyhow!("termd connection: {e}"));
    }
    let res = conn.read_frame();
    if wait.is_none() {
        let _ = conn.stream().set_nonblocking(false);
    }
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
