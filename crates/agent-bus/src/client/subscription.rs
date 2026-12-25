//! Bus messages, synchronous/callback subscriptions, liveliness tokens, and
//! matching watches.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
#[cfg(feature = "test-seams")]
use std::sync::{Condvar, Mutex};
use std::time::Duration;
#[cfg(feature = "test-seams")]
use std::time::Instant;

use zenoh::Wait;
use zenoh::matching::MatchingListener;
use zenoh::pubsub::Subscriber;
use zenoh::query::{Querier, Query, Queryable};
use zenoh::sample::Sample;

use crate::runtime::{Context, block_on};

use super::QUEUE_CAPACITY;

/// How long unsubscribing waits for a callback in progress to return.
const CALLBACK_STOP_TIMEOUT: Duration = Duration::from_secs(2);

/// A message on the bus: an event, a reply, or a query to answer (from
/// [`super::Conn::serve`]).
#[derive(Clone)]
pub struct Msg {
    pub subject: String,
    pub data: Vec<u8>,
    query: Option<Query>,
    /// A delete sample: on a liveliness key, the token went away.
    deleted: bool,
}

impl std::fmt::Debug for Msg {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Msg")
            .field("subject", &self.subject)
            .field("data", &String::from_utf8_lossy(&self.data))
            .field("query", &self.query.is_some())
            .field("deleted", &self.deleted)
            .finish()
    }
}

impl Msg {
    pub fn new(subject: impl Into<String>, data: impl Into<Vec<u8>>) -> Self {
        Self {
            subject: subject.into(),
            data: data.into(),
            query: None,
            deleted: false,
        }
    }

    #[cfg(test)]
    pub(crate) fn new_delete(subject: impl Into<String>) -> Self {
        Self {
            subject: subject.into(),
            data: Vec::new(),
            query: None,
            deleted: true,
        }
    }

    /// A delete sample on `subject` (a liveliness token that went away).
    pub fn delete(subject: impl Into<String>) -> Self {
        let mut m = Self::new(subject, Vec::new());
        m.deleted = true;
        m
    }

    pub(super) fn from_sample(s: &Sample) -> Self {
        let mut m = Self::new(s.key_expr().as_str(), s.payload().to_bytes().into_owned());
        m.deleted = s.kind() == zenoh::sample::SampleKind::Delete;
        m
    }

    /// Reports whether this is a delete: on a liveliness key
    /// ([`super::Conn::follow_alive`]), the token went away; otherwise a put
    /// (a token there, or an event).
    pub fn is_delete(&self) -> bool {
        self.deleted
    }

    pub(super) fn from_query(q: Query) -> Self {
        Self {
            subject: q.key_expr().as_str().to_string(),
            data: q
                .payload()
                .map(|p| p.to_bytes().into_owned())
                .unwrap_or_default(),
            query: Some(q),
            deleted: false,
        }
    }

    /// Reports whether this message is a query, which [`Msg::respond`] answers.
    pub fn wants_reply(&self) -> bool {
        self.query.is_some()
    }

    /// Answers this message's query with `data`; for a message that isn't a
    /// query, does nothing. A query ends, and its caller stops waiting, once
    /// every copy of its message is dropped, answered or not.
    pub fn respond(&self, data: impl Into<Vec<u8>>) -> anyhow::Result<()> {
        let Some(ref q) = self.query else {
            return Ok(());
        };
        q.reply(q.key_expr().clone(), data.into())
            .wait()
            .map_err(|e| anyhow::anyhow!("answering {}: {e}", self.subject))
    }
}

/// A subscription read by blocking calls (`SubscribeSync` in Go): one key's, or
/// several keys' on one queue ([`super::Conn::subscribe_keys`]).
pub struct Subscription {
    subs: Option<Vec<Subscriber<()>>>,
    rx: tokio::sync::mpsc::Receiver<Msg>,
    /// Set when a message was dropped because the queue was full.
    dropped: Arc<AtomicBool>,
    /// Event-driven notification incremented after `dropped` is stored on queue
    /// overflow (`test-seams` only).
    #[cfg(feature = "test-seams")]
    dropped_signal: Arc<(Mutex<usize>, Condvar)>,
}

/// Event-driven observer for [`Subscription`] queue overflows (`test-seams` only).
#[cfg(feature = "test-seams")]
#[doc(hidden)]
#[derive(Clone)]
pub struct DroppedSignal {
    signal: Arc<(Mutex<usize>, Condvar)>,
}

#[cfg(feature = "test-seams")]
impl DroppedSignal {
    /// Total number of messages dropped so far on this subscription.
    pub fn count(&self) -> usize {
        *self.signal.0.lock().unwrap()
    }

    /// Blocks on a condition variable (zero sleeps) until at least `target`
    /// messages have been dropped (and the subscription's `dropped` flag is
    /// latched), or `timeout` elapses.
    pub fn wait_count(&self, target: usize, timeout: Duration) -> bool {
        let deadline = Instant::now() + timeout;
        let (lock, cvar) = &*self.signal;
        let mut count = lock.lock().unwrap();
        while *count < target {
            let Some(rem) = deadline.checked_duration_since(Instant::now()) else {
                return false;
            };
            let (next, res) = cvar.wait_timeout(count, rem).unwrap();
            count = next;
            if res.timed_out() {
                return *count >= target;
            }
        }
        true
    }
}

/// One key of [`super::Conn::subscribe_keys`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SubscribeKey {
    /// Events put on the key.
    Put(String),
    /// Liveliness tokens on the key: a put for each token held when this
    /// subscribes, and each one declared after, a delete for each that goes
    /// ([`super::Conn::follow_alive`]).
    Alive(String),
}

/// A liveliness token this session holds ([`super::Conn::declare_alive`]) until dropped.
pub struct AliveToken {
    token: Option<zenoh::liveliness::LivelinessToken>,
}

impl AliveToken {
    pub(super) fn new(token: zenoh::liveliness::LivelinessToken) -> Self {
        Self { token: Some(token) }
    }

    /// Undeclares the token: followers see it go.
    pub fn undeclare(&mut self) -> anyhow::Result<()> {
        if let Some(t) = self.token.take() {
            t.undeclare().wait().map_err(|e| anyhow::anyhow!("{e}"))?;
        }
        Ok(())
    }
}

impl Drop for AliveToken {
    fn drop(&mut self) {
        let _ = self.undeclare();
    }
}

impl Subscription {
    pub(super) fn from_zenoh(
        subs: Vec<Subscriber<()>>,
        rx: tokio::sync::mpsc::Receiver<Msg>,
        dropped: Arc<AtomicBool>,
        #[cfg(feature = "test-seams")] dropped_signal: Arc<(Mutex<usize>, Condvar)>,
    ) -> Self {
        Self {
            subs: Some(subs),
            rx,
            dropped,
            #[cfg(feature = "test-seams")]
            dropped_signal,
        }
    }

    /// Waits up to `timeout` for the next message.
    pub fn next_msg(&mut self, timeout: Duration) -> anyhow::Result<Msg> {
        if self.subs.is_none() {
            anyhow::bail!("bus: invalid subscription");
        }
        if timeout.is_zero() {
            return self
                .try_next()
                .ok_or_else(|| anyhow::anyhow!("bus: timeout"));
        }
        block_on(async {
            match tokio::time::timeout(timeout, self.rx.recv()).await {
                Ok(Some(m)) => Ok(m),
                Ok(None) => anyhow::bail!("bus: subscription closed"),
                Err(_) => anyhow::bail!("bus: timeout"),
            }
        })
    }

    /// Waits until the next message arrives, `ctx` is canceled/expired, or the
    /// subscription closes. No timer or polling interval is used when `ctx` has
    /// no deadline.
    pub fn next_msg_ctx(&mut self, ctx: &Context) -> anyhow::Result<Msg> {
        if self.subs.is_none() {
            anyhow::bail!("bus: invalid subscription");
        }
        block_on(async {
            tokio::select! {
                biased;
                cerr = ctx.done() => Err(anyhow::Error::new(cerr)),
                maybe_msg = self.rx.recv() => match maybe_msg {
                    Some(m) => Ok(m),
                    None => Err(anyhow::anyhow!("bus: subscription closed")),
                },
            }
        })
    }

    /// Pops an already-received message without waiting, if any.
    pub fn try_next(&mut self) -> Option<Msg> {
        self.subs.as_ref()?;
        self.rx.try_recv().ok()
    }

    /// The next message, or `None` once the subscription has closed (its
    /// session closed, or it was unsubscribed).
    pub(crate) async fn recv(&mut self) -> Option<Msg> {
        self.subs.as_ref()?;
        self.rx.recv().await
    }

    /// Whether a message was dropped (the queue was full) since the last call.
    pub fn take_dropped(&self) -> bool {
        self.dropped.swap(false, Ordering::AcqRel)
    }

    /// Returns a cloneable event-driven observer for queue overflows on this
    /// subscription (`test-seams` only).
    #[cfg(feature = "test-seams")]
    #[doc(hidden)]
    pub fn dropped_signal(&self) -> DroppedSignal {
        DroppedSignal {
            signal: Arc::clone(&self.dropped_signal),
        }
    }

    /// Constructs an in-memory [`Subscription`] backed by a Tokio channel for
    /// deterministic unit tests inside `agent-bus` (zero daemons, zero sleeps).
    #[cfg(test)]
    pub(crate) fn from_test_channel(capacity: usize) -> (tokio::sync::mpsc::Sender<Msg>, Self) {
        let (tx, rx) = tokio::sync::mpsc::channel(capacity.max(1));
        let sub = Self {
            subs: Some(Vec::new()),
            rx,
            dropped: Arc::new(AtomicBool::new(false)),
            #[cfg(feature = "test-seams")]
            dropped_signal: Arc::new((Mutex::new(0), Condvar::new())),
        };
        (tx, sub)
    }

    pub fn unsubscribe(&mut self) -> anyhow::Result<()> {
        let mut res = Ok(());
        for sub in self.subs.take().unwrap_or_default() {
            if let Err(e) = sub.undeclare().wait() {
                res = Err(anyhow::anyhow!("{e}"));
            }
        }
        res
    }
}

impl Drop for Subscription {
    fn drop(&mut self) {
        let _ = self.unsubscribe();
    }
}

pub(super) enum Entity {
    Subscriber(Subscriber<()>),
    Queryable(Queryable<()>),
}

pub(super) enum Delivery {
    Msg(Box<Msg>),
    Stop,
}

/// Holds a Zenoh querier and matching listener returned by
/// [`super::Conn::watch_queryable`]. Dropping it undeclares both cleanly.
pub struct QueryableMatchWatch {
    // Drop the listener before the querier it observes.
    _listener: MatchingListener<()>,
    querier: Querier<'static>,
}

/// Holds a Zenoh liveliness subscriber returned by
/// [`super::Conn::watch_alive_timeout`]. Dropping it undeclares the subscriber cleanly.
pub struct AliveWatch {
    _sub: Subscriber<()>,
}

impl AliveWatch {
    pub(super) fn new(sub: Subscriber<()>) -> Self {
        Self { _sub: sub }
    }
}

impl QueryableMatchWatch {
    pub(super) fn new(listener: MatchingListener<()>, querier: Querier<'static>) -> Self {
        Self {
            _listener: listener,
            querier,
        }
    }

    /// Returns whether at least one matching queryable is currently known to
    /// this querier's Zenoh session (level-triggered status read).
    pub fn is_matching(&self) -> bool {
        self.querier
            .matching_status()
            .wait()
            .is_ok_and(|s| s.matching())
    }
}

/// A subscription or served key whose messages go to a callback, on a thread
/// of its own, one message at a time (`nc.Subscribe(subj, fn)` in Go).
pub struct CallbackSubscription {
    entity: Option<Entity>,
    stop: Arc<AtomicBool>,
    wake: tokio::sync::mpsc::Sender<Delivery>,
    done: Option<std::sync::mpsc::Receiver<()>>,
    worker: std::thread::ThreadId,
}

impl CallbackSubscription {
    /// Starts the thread that runs `cb`; `declare` declares the entity whose
    /// messages it is handed, through the sender it is given.
    pub(super) fn start(
        cb: impl Fn(Msg) + Send + Sync + 'static,
        declare: impl FnOnce(tokio::sync::mpsc::Sender<Delivery>) -> anyhow::Result<Entity>,
    ) -> anyhow::Result<Self> {
        let (tx, mut rx) = tokio::sync::mpsc::channel::<Delivery>(QUEUE_CAPACITY);
        let stop = Arc::new(AtomicBool::new(false));
        let (done_tx, done_rx) = std::sync::mpsc::channel();
        let stopped = Arc::clone(&stop);
        let worker = std::thread::Builder::new()
            .name("agent-bus-callback".to_string())
            .spawn(move || {
                while let Some(d) = rx.blocking_recv() {
                    match d {
                        Delivery::Msg(m) if !stopped.load(Ordering::Acquire) => cb(*m),
                        _ => break,
                    }
                }
                // Queries still queued end here, so their callers hear at once.
                drop(rx);
                let _ = done_tx.send(());
            })
            .map_err(|e| anyhow::anyhow!("starting a callback thread: {e}"))?;
        // On failure, the sender's last copy drops with `declare`'s, and the
        // thread ends.
        let entity = declare(tx.clone())?;
        Ok(Self {
            entity: Some(entity),
            stop,
            wake: tx,
            done: Some(done_rx),
            worker: worker.thread().id(),
        })
    }

    /// Undeclares, then waits (up to 2s) for a callback in progress to return.
    /// Messages not yet handed to the callback are dropped.
    pub fn unsubscribe(&mut self) -> anyhow::Result<()> {
        let res = match self.entity.take() {
            Some(Entity::Subscriber(s)) => s.undeclare().wait(),
            Some(Entity::Queryable(q)) => q.undeclare().wait(),
            None => return Ok(()),
        };
        self.stop.store(true, Ordering::Release);
        // A full queue wakes the thread anyway, and it sees `stop`.
        let _ = self.wake.try_send(Delivery::Stop);
        if let Some(done) = self.done.take()
            && std::thread::current().id() != self.worker
        {
            let _ = done.recv_timeout(CALLBACK_STOP_TIMEOUT);
        }
        res.map_err(|e| anyhow::anyhow!("{e}"))
    }
}

impl Drop for CallbackSubscription {
    fn drop(&mut self) {
        let _ = self.unsubscribe();
    }
}
