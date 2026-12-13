//! The local bus client (`ConnectLocal` in `daemon.go`) and the cross-host RPC
//! client (`internal/natsbus/rpc_client.go`).
//!
//! A [`Conn`] is a Zenoh client session of this host's router (`agent-busd`),
//! over the unix socket in the bus dir ([`zconfig::client_config`]). Outside it
//! is plain blocking functions and types (rule 4): Zenoh's sync API where a call
//! returns at once, this crate's runtime where a wait must also watch a
//! [`Context`]. Callbacks run on threads of our own, never on Zenoh's, which
//! can stall the session if blocked.

use std::os::unix::net::UnixStream;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
#[cfg(feature = "test-seams")]
use std::sync::{Condvar, Mutex};
use std::time::{Duration, Instant};

use agent_base::gostd::strconv::quote;
use agent_base::gostd::time::format_duration;
use agent_wire::text::{
    needs_terminal_sanitize, sanitize_single_line, sanitize_terminal, sanitize_terminal_in_place,
};
use serde::Serialize;
use serde::de::DeserializeOwned;
use zenoh::Wait;
use zenoh::matching::MatchingListener;
use zenoh::pubsub::Subscriber;
use zenoh::query::{ConsolidationMode, Querier, Query, Queryable};
use zenoh::sample::{Sample, SampleKind};

use crate::contract::{
    AgentInfo, AgentRef, CaptureRequest, CaptureResponse, CleanupRequest, CleanupResponse,
    DeliverResponse, ErrNoBus, FleetHost, FleetRequest, FrictionRequest, FrictionResponse,
    KeysRequest, KeysResponse, LOCAL_PROBE, ListRequest, ListResponse, LogsRequest, LogsResponse,
    OP_CAPTURE, OP_CLEANUP, OP_FLEET, OP_FRICTION, OP_INDEX, OP_KEYS, OP_LIST, OP_LOGS, OP_MANAGE,
    OP_RESPOND, OP_RESTART, OP_RESUME, OP_REVIVE, OP_ROSTER, OP_SEND, OP_SPAWN, OP_STAGE, OP_STATE,
    OP_STATUS, OP_STREAM, OP_TEMPLATE, OP_TRANSCRIPT, ProbeRequest, ProbeResponse,
    RESPONSE_DELIVER, RPCResponse, RespondRequest, RestartRequest, RestartResponse, ResumeRequest,
    ResumeResponse, ReviveRequest, ReviveResponse, STAGE_STAGE, SUBJECT_ROOT, SendRequest,
    SendResponse, SpawnRequest, SpawnResponse, StageRequest, StageResponse, StateRequest,
    StateResponse, StatusRequest, StatusResponse, TEMPLATE_RESUME, TEMPLATE_START, TemplateRequest,
    TemplateResponse, TranscriptRequest, TranscriptResponse, TranscriptSession,
    TranscriptStreamFrame, subject_local, subject_rpc_from, validate_host,
};
use crate::daemon::BUS_URL_FILE;
use crate::runtime::{Context, ContextError, block_on};
use crate::zconfig;

/// Bounds each RPC request unless overridden.
pub const DEFAULT_RPC_TIMEOUT: Duration = Duration::from_secs(10);

/// Bounds a `fleet` request across linked hosts (`docs/FLEET.md`).
pub const FLEET_TIMEOUT: Duration = Duration::from_secs(3);

/// Bounds a `deliver` request: typing held messages into Claude waits for each
/// message to be taken in.
pub const DELIVER_TIMEOUT: Duration = Duration::from_secs(30);

/// Bounds `spawn` and `resume` requests: the far side waits out CLI startup.
pub const SPAWN_TIMEOUT: Duration = Duration::from_secs(120);

/// Default failure-bound timeout waiting for a synchronous turn-boundary
/// restart (10 minutes). Detached restarts with `timeout_ms == 0` wait
/// unbounded on bus events instead.
pub const DEFAULT_RESTART_TIMEOUT: Duration = Duration::from_secs(600);

/// Failure-bound timeout waiting for `/exit` to produce `ended` during a
/// turn-boundary restart.
pub const RESTART_EXIT_WAIT_TIMEOUT: Duration = Duration::from_secs(60);

/// Failure-bound timeout waiting for exiting CLI processes to reap via OS
/// `pidfd_open` / `kqueue` events during a turn-boundary restart.
pub const RESTART_PID_REAP_TIMEOUT: Duration = Duration::from_secs(5);

/// Computes the minimum RPC client timeout covering every server-side phase a
/// [`RestartRequest`] can execute synchronously before replying.
pub fn restart_rpc_timeout(req: &RestartRequest) -> Duration {
    if req.cancel || req.detach {
        return DEFAULT_RPC_TIMEOUT;
    }
    let explicit = (req.timeout_ms > 0).then(|| Duration::from_millis(req.timeout_ms));
    let wait_bound = explicit.unwrap_or(DEFAULT_RESTART_TIMEOUT);
    // Turn/job wait can run synchronously whenever `!req.now`, including under
    // `detach_if_busy` if a new turn or job begins right after the controller's
    // initial busy check (so the client never aborts early at ~200s while the
    // server's wait is still bounded by `wait_bound`).
    let turn_wait = if req.now { Duration::ZERO } else { wait_bound };
    let handoff_wait = if req.with_handoff {
        wait_bound
    } else {
        Duration::ZERO
    };
    let exit_wait = explicit.map_or(RESTART_EXIT_WAIT_TIMEOUT, |t| {
        RESTART_EXIT_WAIT_TIMEOUT.min(t.max(Duration::from_secs(1)))
    });
    turn_wait
        .saturating_add(handoff_wait)
        .saturating_add(exit_wait)
        .saturating_add(RESTART_PID_REAP_TIMEOUT)
        .saturating_add(SPAWN_TIMEOUT)
        .saturating_add(Duration::from_secs(15))
}

/// Bounds `stage` requests: covers daemon startup, login-shell prompt settle
/// (up to 3s), and screen capture.
pub const STAGE_TIMEOUT: Duration = Duration::from_secs(15);

/// Local connect timeout: hooks call `connect_local` on every agent event.
pub const LOCAL_CONNECT_TIMEOUT: Duration = Duration::from_millis(500);

/// Bounds [`Conn::flush`].
const FLUSH_TIMEOUT: Duration = Duration::from_secs(10);

/// How long Zenoh keeps a get open past our own deadline, so that ours decides.
const GET_TIMEOUT_MARGIN: Duration = Duration::from_secs(1);

/// Messages a subscription (or a served key) holds for its reader; more are
/// dropped, so a slow reader can't make the bus buffer without bound.
pub(crate) const QUEUE_CAPACITY: usize = 65536;

/// How long unsubscribing waits for a callback in progress to return.
const CALLBACK_STOP_TIMEOUT: Duration = Duration::from_secs(2);

/// How `bus.url` starts when it names this host's bus: the local socket's
/// locator ([`zconfig::local_locator`]). Anything else is no bus.
const LOCAL_LOCATOR_PREFIX: &str = "unixsock-stream/";

/// Opens a client connection to this host's bus.
pub type LocalConnector = Box<dyn Fn() -> anyhow::Result<Conn> + Send + Sync>;

/// An error returned by the remote host's RPC handler. Its display text is the
/// remote message unchanged (sanitized for terminal safety).
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{msg}")]
pub struct RemoteError {
    pub host: String,
    pub op: String,
    pub msg: String,
    /// The op refused the request itself ([`crate::TaskRefused`] on the
    /// serving side), so a retry cannot succeed.
    pub refused: bool,
}

/// Returned when no bus answered a request for `host` and `op`: nothing serves
/// it, or a link's access-control list refused it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NoRespondersError {
    pub host: String,
    pub op: String,
    pub hint: Option<String>,
}

impl std::fmt::Display for NoRespondersError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "no bus answering for host {} (is its bus running and linked, and does it allow {}?)",
            quote(&self.host),
            quote(&self.op),
        )?;
        if let Some(hint) = &self.hint {
            write!(f, "; {hint}")?;
        }
        Ok(())
    }
}

impl std::error::Error for NoRespondersError {}

/// Returned when `host` did not reply to `op` before `timeout` elapsed.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error(
    "host {} did not answer {} within {}",
    quote(.host),
    .op,
    format_duration(*.timeout)
)]
pub struct TimeoutError {
    pub host: String,
    pub op: String,
    pub timeout: Duration,
}

/// Returned by [`Conn::alive_now`] / [`Conn::alive_now_ctx`] when Zenoh's
/// liveliness query timed out before every route finalized. Carries the
/// `partial_keys` already collected before the timeout so best-effort callers
/// do not lose them.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("asking for liveliness on {key}: {detail}")]
pub struct AliveTimeoutError {
    pub key: String,
    pub detail: String,
    pub partial_keys: Vec<String>,
}

/// Reports whether `err` is [`NoRespondersError`] (nothing serves the host's op).
pub fn is_no_responders(err: &anyhow::Error) -> bool {
    err.chain()
        .any(|e| e.downcast_ref::<NoRespondersError>().is_some())
}

/// Reports whether `err` is [`TimeoutError`] (the request timed out waiting for a reply).
pub fn is_timeout(err: &anyhow::Error) -> bool {
    err.chain()
        .any(|e| e.downcast_ref::<TimeoutError>().is_some())
}

/// Reports whether `err` means `host` did not answer the op at all
/// ([`NoRespondersError`] or [`TimeoutError`]), as opposed to a [`RemoteError`]
/// returned by the handler or a local bus failure: the host is down, not linked,
/// or its bus doesn't serve the op.
pub fn is_unanswered(err: &anyhow::Error) -> bool {
    is_no_responders(err) || is_timeout(err)
}

/// Whether `err` is a task store's typed refusal: [`crate::TaskRefused`] in
/// this process, or a remote reply marked `refused`.
pub fn is_refused(err: &anyhow::Error) -> bool {
    err.chain().any(|e| {
        e.downcast_ref::<crate::TaskRefused>().is_some()
            || e.downcast_ref::<RemoteError>().is_some_and(|r| r.refused)
    })
}

/// A message on the bus: an event, a reply, or a query to answer (from
/// [`Conn::serve`]).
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

    fn from_sample(s: &Sample) -> Self {
        let mut m = Self::new(s.key_expr().as_str(), s.payload().to_bytes().into_owned());
        m.deleted = s.kind() == zenoh::sample::SampleKind::Delete;
        m
    }

    /// Reports whether this is a delete: on a liveliness key ([`Conn::follow_alive`]), the
    /// token went away; otherwise a put (a token there, or an event).
    pub fn is_delete(&self) -> bool {
        self.deleted
    }

    fn from_query(q: Query) -> Self {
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

/// A subscription read by blocking calls (`SubscribeSync` in Go): one key's, or several
/// keys' on one queue ([`Conn::subscribe_keys`]).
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

/// One key of [`Conn::subscribe_keys`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SubscribeKey {
    /// Events put on the key.
    Put(String),
    /// Liveliness tokens on the key: a put for each token held when this subscribes, and
    /// each one declared after, a delete for each that goes ([`Conn::follow_alive`]).
    Alive(String),
}

/// A liveliness token this session holds ([`Conn::declare_alive`]) until dropped.
pub struct AliveToken {
    token: Option<zenoh::liveliness::LivelinessToken>,
}

impl AliveToken {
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

enum Entity {
    Subscriber(Subscriber<()>),
    Queryable(Queryable<()>),
}

enum Delivery {
    Msg(Box<Msg>),
    Stop,
}

/// Holds a Zenoh querier and matching listener returned by
/// [`Conn::watch_queryable`]. Dropping it undeclares both cleanly.
pub struct QueryableMatchWatch {
    // Drop the listener before the querier it observes.
    _listener: MatchingListener<()>,
    querier: Querier<'static>,
}

/// Holds a Zenoh liveliness subscriber returned by [`Conn::watch_alive_timeout`].
/// Dropping it undeclares the subscriber cleanly.
pub struct AliveWatch {
    _sub: Subscriber<()>,
}

impl QueryableMatchWatch {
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
    fn start(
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

/// Why a get ended without an answer.
enum GetError {
    /// Every route finished with no answer: nothing serves the key, or an
    /// access-control list refused the query.
    Unanswered,
    /// The deadline passed first.
    Timeout,
    Context(ContextError),
    /// Only error replies came back.
    ErrorReply(String),
    Bus(anyhow::Error),
}

impl GetError {
    fn into_error(
        self,
        host: &str,
        op: &str,
        timeout: Duration,
        own_host: &str,
        own_caller: &str,
    ) -> anyhow::Error {
        match self {
            Self::Unanswered => {
                let target_is_own = !host.is_empty()
                    && (host.eq_ignore_ascii_case(own_host)
                        || host.eq_ignore_ascii_case(own_caller));
                let identity = if !own_caller.is_empty() {
                    own_caller
                } else {
                    own_host
                };
                let hint = target_is_own.then(|| {
                    format!(
                        "run `agent bus status` to check this host's bus and identity name (calling as {})",
                        quote(identity)
                    )
                });
                NoRespondersError {
                    host: host.to_string(),
                    op: op.to_string(),
                    hint,
                }
                .into()
            }
            Self::Timeout | Self::Context(ContextError::DeadlineExceeded) => TimeoutError {
                host: host.to_string(),
                op: op.to_string(),
                timeout,
            }
            .into(),
            Self::Context(cerr) => anyhow::anyhow!("{op} request to host {}: {cerr}", quote(host)),
            Self::ErrorReply(msg) => {
                anyhow::anyhow!("{op} request to host {}: {}", quote(host), clean(&msg))
            }
            Self::Bus(e) => anyhow::anyhow!("{op} request to host {}: {e:#}", quote(host)),
        }
    }
}

/// The host and op (or local name) a key names, `rmux/<host>/<kind>/<op>`
/// (and a caller after it, `.../<op>/<caller>`); any other key is all op.
fn host_op(subject: &str) -> (&str, &str) {
    let mut parts = subject.splitn(4, '/');
    match (parts.next(), parts.next(), parts.next(), parts.next()) {
        (Some(SUBJECT_ROOT), Some(host), Some(_), Some(op)) => {
            (host, op.split('/').next().unwrap_or(op))
        }
        _ => ("", subject),
    }
}

/// A blocking client session of this host's bus. Clones share the session.
#[derive(Clone)]
pub struct Conn {
    session: zenoh::Session,
    url: Arc<str>,
    host: Arc<str>,
    /// The name this host's calls give as their caller: its bus identity's
    /// (the bus dir's `host` file), which the access lists know it by, so a
    /// config spelling it otherwise isn't refused by the local access list.
    caller: Arc<str>,
}

impl std::fmt::Debug for Conn {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Conn")
            .field("url", &self.url)
            .field("host", &self.host)
            .finish()
    }
}

impl Conn {
    /// The locator the session connected to (what `bus.url` holds).
    pub fn connected_url(&self) -> &str {
        &self.url
    }

    /// The host whose bus this is.
    pub fn host(&self) -> &str {
        &self.host
    }

    /// The verified caller name this session uses on RPC keys and viewer
    /// liveliness tokens (the bus identity's host name, else [`Conn::host`]).
    pub fn caller(&self) -> &str {
        &self.caller
    }

    /// The Zenoh session identifier of this connection (distinct per
    /// [`connect_local`] session).
    pub fn zid(&self) -> String {
        self.session.zid().to_string()
    }

    /// The underlying Zenoh session, for crate-internal transport modules (`stream`).
    pub(crate) fn session(&self) -> &zenoh::Session {
        &self.session
    }

    /// Puts `payload` on `subject`. It returns once the session has queued it;
    /// [`Conn::flush`] waits until the bus has it.
    pub fn publish(&self, subject: &str, payload: impl Into<Vec<u8>>) -> anyhow::Result<()> {
        self.session
            .put(subject, payload.into())
            .wait()
            .map_err(|e| anyhow::anyhow!("publishing on {subject}: {e}"))
    }

    /// Waits up to `timeout` until at least one subscriber matching `subject` is visible to
    /// this session, using Zenoh's publisher matching status (no retries or sleeps).
    pub fn wait_matching(&self, subject: &str, timeout: Duration) -> anyhow::Result<()> {
        let publisher = self
            .session
            .declare_publisher(subject)
            .wait()
            .map_err(|e| anyhow::anyhow!("declaring publisher on {subject}: {e}"))?;
        let listener = publisher
            .matching_listener()
            .wait()
            .map_err(|e| anyhow::anyhow!("listening for matching subscribers on {subject}: {e}"))?;
        if publisher
            .matching_status()
            .wait()
            .map_err(|e| anyhow::anyhow!("checking matching status on {subject}: {e}"))?
            .matching()
        {
            return Ok(());
        }
        let deadline = Instant::now() + timeout;
        block_on(async {
            let expired = tokio::time::sleep_until(tokio::time::Instant::from_std(deadline));
            tokio::pin!(expired);
            loop {
                tokio::select! {
                    biased;
                    status = listener.recv_async() => match status {
                        Ok(st) if st.matching() => return Ok(()),
                        Ok(_) => {}
                        Err(_) => anyhow::bail!("matching listener closed for {subject}"),
                    },
                    () = &mut expired => {
                        anyhow::bail!(
                            "no matching subscriber for {subject} within {}",
                            format_duration(timeout)
                        );
                    }
                }
            }
        })
    }

    /// Waits up to `timeout` until at least one queryable matching `subject` is visible to
    /// this session, using Zenoh's querier matching status (no retries or sleeps).
    pub fn wait_queryable(&self, subject: &str, timeout: Duration) -> anyhow::Result<()> {
        let querier = self
            .session
            .declare_querier(subject)
            .wait()
            .map_err(|e| anyhow::anyhow!("declaring querier on {subject}: {e}"))?;
        let listener = querier
            .matching_listener()
            .wait()
            .map_err(|e| anyhow::anyhow!("listening for matching queryables on {subject}: {e}"))?;
        if querier
            .matching_status()
            .wait()
            .map_err(|e| anyhow::anyhow!("checking queryable matching status on {subject}: {e}"))?
            .matching()
        {
            return Ok(());
        }
        let deadline = Instant::now() + timeout;
        block_on(async {
            let expired = tokio::time::sleep_until(tokio::time::Instant::from_std(deadline));
            tokio::pin!(expired);
            loop {
                tokio::select! {
                    biased;
                    status = listener.recv_async() => match status {
                        Ok(st) if st.matching() => return Ok(()),
                        Ok(_) => {}
                        Err(_) => anyhow::bail!("queryable matching listener closed for {subject}"),
                    },
                    () = &mut expired => {
                        anyhow::bail!(
                            "no matching queryable for {subject} within {}",
                            format_duration(timeout)
                        );
                    }
                }
            }
        })
    }

    /// Asks whatever serves `subject`, and returns the first answer. Nothing
    /// serving it fails at once with [`NoRespondersError`]; no answer within
    /// `timeout` fails with [`TimeoutError`].
    pub fn request(
        &self,
        subject: &str,
        payload: impl Into<Vec<u8>>,
        timeout: Duration,
    ) -> anyhow::Result<Msg> {
        self.get(&Context::background(), subject, payload.into(), timeout)
            .map_err(|e| {
                let (host, op) = host_op(subject);
                e.into_error(host, op, timeout, &self.host, &self.caller)
            })
    }

    /// One get: the first answer, before `timeout` and `ctx`'s end. Replies
    /// aren't consolidated, so the first comes as soon as it arrives.
    fn get(
        &self,
        ctx: &Context,
        key: &str,
        payload: Vec<u8>,
        timeout: Duration,
    ) -> Result<Msg, GetError> {
        let deadline = Instant::now().checked_add(timeout);
        let replies = self
            .session
            .get(key)
            .payload(payload)
            .consolidation(ConsolidationMode::None)
            .timeout(timeout.saturating_add(GET_TIMEOUT_MARGIN))
            .wait()
            .map_err(|e| GetError::Bus(anyhow::anyhow!("{e}")))?;
        block_on(async {
            let expired = async {
                match deadline {
                    Some(at) => tokio::time::sleep_until(tokio::time::Instant::from_std(at)).await,
                    None => std::future::pending().await,
                }
            };
            tokio::pin!(expired);
            let mut error_reply = None;
            loop {
                tokio::select! {
                    biased;
                    cerr = ctx.done() => return Err(GetError::Context(cerr)),
                    r = replies.recv_async() => match r {
                        Ok(reply) => match reply.result() {
                            Ok(sample) => return Ok(Msg::from_sample(sample)),
                            Err(e) => {
                                error_reply =
                                    Some(String::from_utf8_lossy(&e.payload().to_bytes()).into_owned());
                            }
                        },
                        // The get finished: every route answered or dropped it.
                        Err(_) => {
                            return Err(error_reply.map_or(GetError::Unanswered, GetError::ErrorReply));
                        }
                    },
                    () = &mut expired => return Err(GetError::Timeout),
                }
            }
        })
    }

    /// One call of `op` on `host`: on the key that names this host as the
    /// caller ([`subject_rpc_from`]), which the serving host takes as its
    /// verified caller.
    fn call_op(
        &self,
        ctx: &Context,
        host: &str,
        op: &str,
        payload: Vec<u8>,
        timeout: Duration,
    ) -> Result<Msg, GetError> {
        let key = subject_rpc_from(host, op, &self.caller);
        self.get(ctx, &key, payload, timeout)
    }

    /// Subscribes to `subject`, for reading with [`Subscription::next_msg`].
    pub fn subscribe(&self, subject: &str) -> anyhow::Result<Subscription> {
        self.subscribe_keys(&[SubscribeKey::Put(subject.to_string())])
    }

    /// Follows the liveliness tokens on `key` (a [`Msg::is_delete`] when one goes), for
    /// reading with [`Subscription::next_msg`]. The tokens held when it subscribes come
    /// first, as puts.
    pub fn follow_alive(&self, key: &str) -> anyhow::Result<Subscription> {
        self.subscribe_keys(&[SubscribeKey::Alive(key.to_string())])
    }

    /// Subscribes to every key in `keys`, their messages on one queue in the order they
    /// arrive.
    pub fn subscribe_keys(&self, keys: &[SubscribeKey]) -> anyhow::Result<Subscription> {
        self.subscribe_keys_with(keys, QUEUE_CAPACITY)
    }

    /// [`Conn::subscribe_keys`] with a queue of `capacity` messages (tests).
    pub fn subscribe_keys_with(
        &self,
        keys: &[SubscribeKey],
        capacity: usize,
    ) -> anyhow::Result<Subscription> {
        let (tx, rx) = tokio::sync::mpsc::channel(capacity.max(1));
        let dropped = Arc::new(AtomicBool::new(false));
        #[cfg(feature = "test-seams")]
        let dropped_signal = Arc::new((Mutex::new(0usize), Condvar::new()));
        let mut subs = Vec::with_capacity(keys.len());
        for k in keys {
            let tx = tx.clone();
            let dropped = Arc::clone(&dropped);
            #[cfg(feature = "test-seams")]
            let dropped_signal = Arc::clone(&dropped_signal);
            let cb = move |s: Sample| {
                if let Err(tokio::sync::mpsc::error::TrySendError::Full(_)) =
                    tx.try_send(Msg::from_sample(&s))
                {
                    dropped.store(true, Ordering::Release);
                    #[cfg(feature = "test-seams")]
                    {
                        let (lock, cvar) = &*dropped_signal;
                        *lock.lock().unwrap() += 1;
                        cvar.notify_all();
                    }
                }
            };
            let sub = match k {
                SubscribeKey::Put(key) => self
                    .session
                    .declare_subscriber(key.as_str())
                    .callback(cb)
                    .wait()
                    .map_err(|e| anyhow::anyhow!("subscribing to {key}: {e}"))?,
                SubscribeKey::Alive(key) => self
                    .session
                    .liveliness()
                    .declare_subscriber(key.as_str())
                    .history(true)
                    .callback(cb)
                    .wait()
                    .map_err(|e| anyhow::anyhow!("following liveliness on {key}: {e}"))?,
            };
            subs.push(sub);
        }
        Ok(Subscription {
            subs: Some(subs),
            rx,
            dropped,
            #[cfg(feature = "test-seams")]
            dropped_signal,
        })
    }

    /// The liveliness tokens held on `key` now (`"*"` keys allowed), by their keys: a
    /// liveliness get, which ends when every route has answered (none held: empty). `bound`
    /// only caps a bus that never answers; it is no interval. If `bound` elapses before
    /// every route finalizes, returns [`AliveTimeoutError`] carrying any partial keys
    /// already collected before the timeout.
    pub fn alive_now(&self, key: &str, bound: Duration) -> anyhow::Result<Vec<String>> {
        self.alive_now_ctx(&Context::background(), key, bound)
    }

    /// [`Conn::alive_now`] cancellable through `ctx` (e.g. bridge shutdown). Returns
    /// [`AliveTimeoutError`] with any partial keys already collected if `bound` elapses
    /// before all routes finalize.
    pub fn alive_now_ctx(
        &self,
        ctx: &Context,
        key: &str,
        bound: Duration,
    ) -> anyhow::Result<Vec<String>> {
        if let Some(cerr) = ctx.err() {
            return Err(cerr.into());
        }
        let replies = self
            .session
            .liveliness()
            .get(key)
            .timeout(bound)
            .wait()
            .map_err(|e| anyhow::anyhow!("asking for liveliness on {key}: {e}"))?;
        block_on(async {
            let mut keys = Vec::new();
            loop {
                tokio::select! {
                    biased;
                    cerr = ctx.done() => return Err(cerr.into()),
                    r = replies.recv_async() => match r {
                        Ok(reply) => match reply.result() {
                            Ok(sample) => keys.push(sample.key_expr().as_str().to_string()),
                            Err(e) => {
                                let msg =
                                    String::from_utf8_lossy(&e.payload().to_bytes()).into_owned();
                                return Err(liveliness_reply_error(key, &msg, keys));
                            }
                        },
                        Err(_) => return Ok(keys),
                    },
                }
            }
        })
    }

    /// Holds a liveliness token on `key` until the returned token is dropped (or this
    /// session closes, or its link to the bus goes).
    pub fn declare_alive(&self, key: &str) -> anyhow::Result<AliveToken> {
        let token = self
            .session
            .liveliness()
            .declare_token(key)
            .wait()
            .map_err(|e| anyhow::anyhow!("declaring liveliness on {key}: {e}"))?;
        Ok(AliveToken { token: Some(token) })
    }

    /// Subscribes to `subject`, handing each message to `cb` on a thread of
    /// its own.
    pub fn subscribe_callback(
        &self,
        subject: &str,
        cb: impl Fn(Msg) + Send + Sync + 'static,
    ) -> anyhow::Result<CallbackSubscription> {
        CallbackSubscription::start(cb, |tx| {
            self.session
                .declare_subscriber(subject)
                .callback(move |s| {
                    let _ = tx.try_send(Delivery::Msg(Box::new(Msg::from_sample(&s))));
                })
                .wait()
                .map(Entity::Subscriber)
                .map_err(|e| anyhow::anyhow!("subscribing to {subject}: {e}"))
        })
    }

    /// Declares a Zenoh querier and matching listener on `subject`, invoking
    /// `on_match` when a matching queryable appears (or immediately if one is
    /// already matched). Keep the returned [`QueryableMatchWatch`] alive for
    /// the duration of the wait.
    pub fn watch_queryable(
        &self,
        subject: &str,
        on_match: impl Fn() + Send + Sync + 'static,
    ) -> anyhow::Result<QueryableMatchWatch> {
        self.watch_queryable_timeout(subject, FLUSH_TIMEOUT, on_match)
    }

    /// Like [`Conn::watch_queryable`], bounding setup (`declare_querier`,
    /// `matching_listener`, and initial `matching_status`) by `timeout`.
    pub fn watch_queryable_timeout(
        &self,
        subject: &str,
        timeout: Duration,
        on_match: impl Fn() + Send + Sync + 'static,
    ) -> anyhow::Result<QueryableMatchWatch> {
        let subject_owned = subject.to_string();
        let on_match = Arc::new(on_match);
        let cb_match = Arc::clone(&on_match);
        let session = self.session.clone();
        block_on(async move {
            let setup = async {
                let querier = session
                    .declare_querier(subject_owned.clone())
                    .await
                    .map_err(|e| anyhow::anyhow!("declaring querier on {subject_owned}: {e}"))?;
                let listener = querier
                    .matching_listener()
                    .callback(move |status| {
                        if status.matching() {
                            cb_match();
                        }
                    })
                    .await
                    .map_err(|e| {
                        anyhow::anyhow!("declaring matching listener on {subject_owned}: {e}")
                    })?;
                if querier.matching_status().await.is_ok_and(|s| s.matching()) {
                    on_match();
                }
                Ok::<_, anyhow::Error>(QueryableMatchWatch {
                    _listener: listener,
                    querier,
                })
            };
            match tokio::time::timeout(timeout, setup).await {
                Ok(res) => res,
                Err(_) => anyhow::bail!(
                    "watching queryable on {subject} timed out after {}",
                    format_duration(timeout)
                ),
            }
        })
    }

    /// Declares a Zenoh liveliness subscriber on `key` (with `history(true)`),
    /// invoking `on_put` whenever a liveliness token is present or declared on
    /// `key`, bounded by `timeout`.
    pub fn watch_alive_timeout(
        &self,
        key: &str,
        timeout: Duration,
        on_put: impl Fn() + Send + Sync + 'static,
    ) -> anyhow::Result<AliveWatch> {
        let key_owned = key.to_string();
        let session = self.session.clone();
        block_on(async move {
            let setup = async {
                let sub = session
                    .liveliness()
                    .declare_subscriber(key_owned.clone())
                    .history(true)
                    .callback(move |s: Sample| {
                        if s.kind() == SampleKind::Put {
                            on_put();
                        }
                    })
                    .await
                    .map_err(|e| anyhow::anyhow!("watching liveliness on {key_owned}: {e}"))?;
                Ok::<_, anyhow::Error>(AliveWatch { _sub: sub })
            };
            match tokio::time::timeout(timeout, setup).await {
                Ok(res) => res,
                Err(_) => anyhow::bail!(
                    "watching liveliness on {key} timed out after {}",
                    format_duration(timeout)
                ),
            }
        })
    }

    /// Serves `subject` (a queryable), handing each query to `cb` on a thread
    /// of its own; [`Msg::respond`] answers it. A query `cb` drops unanswered
    /// ends at once for its caller, with no answer.
    pub fn serve(
        &self,
        subject: &str,
        cb: impl Fn(Msg) + Send + Sync + 'static,
    ) -> anyhow::Result<CallbackSubscription> {
        CallbackSubscription::start(cb, |tx| {
            self.session
                .declare_queryable(subject)
                .callback(move |q| {
                    let _ = tx.try_send(Delivery::Msg(Box::new(Msg::from_query(q))));
                })
                .wait()
                .map(Entity::Queryable)
                .map_err(|e| anyhow::anyhow!("serving {subject}: {e}"))
        })
    }

    /// [`Conn::flush_timeout`] with 10s.
    pub fn flush(&self) -> anyhow::Result<()> {
        self.flush_timeout(FLUSH_TIMEOUT)
    }

    /// Waits up to `timeout` until the bus has everything this session sent
    /// before: a round trip to `subject_local(host, "flush")`, which
    /// agent-busd answers. Declarations travel ahead of queries, and puts in
    /// order with them, so the answer means the router has every earlier
    /// subscription, queryable and put.
    pub fn flush_timeout(&self, timeout: Duration) -> anyhow::Result<()> {
        let key = subject_local(&self.host, "flush");
        match self.get(&Context::background(), &key, Vec::new(), timeout) {
            Ok(_) => Ok(()),
            Err(GetError::Unanswered) => anyhow::bail!(
                "bus: this host's agent-busd doesn't answer flushes on {key} (it is older than this agent: restart the bus with a current agent-busd)"
            ),
            Err(GetError::Timeout) => anyhow::bail!("bus: timeout"),
            Err(GetError::Context(cerr)) => Err(cerr.into()),
            Err(GetError::ErrorReply(msg)) => anyhow::bail!("bus: flush: {}", clean(&msg)),
            Err(GetError::Bus(e)) => Err(e.context("bus: flush")),
        }
    }

    /// Asks this host's `agent-busd` (`subject_local(host, "probe")`) to probe
    /// peer TLS links and wake connect-retry backoff immediately.
    pub fn probe(&self, req: &ProbeRequest, timeout: Duration) -> anyhow::Result<ProbeResponse> {
        self.probe_ctx(&Context::background(), req, timeout)
    }

    /// [`Conn::probe`] cancellable through `ctx` (e.g. bridge shutdown).
    pub fn probe_ctx(
        &self,
        ctx: &Context,
        req: &ProbeRequest,
        timeout: Duration,
    ) -> anyhow::Result<ProbeResponse> {
        let key = subject_local(&self.host, LOCAL_PROBE);
        let payload =
            serde_json::to_vec(req).map_err(|e| anyhow::anyhow!("encoding probe request: {e}"))?;
        match self.get(ctx, &key, payload, timeout) {
            Ok(msg) => serde_json::from_slice(&msg.data)
                .map_err(|e| anyhow::anyhow!("decoding probe reply: {}", clean(&e.to_string()))),
            Err(GetError::Unanswered) => anyhow::bail!(
                "bus: this host's agent-busd doesn't answer probes on {key} (it is older than this agent: restart the bus with a current agent-busd)"
            ),
            Err(GetError::Timeout) => anyhow::bail!("bus: timeout"),
            Err(GetError::Context(cerr)) => Err(cerr.into()),
            Err(GetError::ErrorReply(msg)) => anyhow::bail!("bus: probe: {}", clean(&msg)),
            Err(GetError::Bus(e)) => Err(e.context("bus: probe")),
        }
    }

    /// Reports whether the underlying Zenoh session has closed.
    pub fn is_closed(&self) -> bool {
        self.session.is_closed()
    }

    /// Closes the session, for every clone.
    pub fn close(&self) {
        let _ = self.session.close().wait();
    }
}

/// Opens a client session of the bus running on this host (`ConnectLocal` in
/// Go). Returns [`ErrNoBus`] at once when `bus.url` does not exist or its
/// socket is missing or refuses connections (a stale `bus.url`): hooks call
/// this on every agent event. The bus dir (0700) is what keeps other users
/// out; the host's identity authenticates only links between hosts.
pub fn connect_local(dir: impl AsRef<Path>, host: &str) -> anyhow::Result<Conn> {
    connect_local_timeout(dir, host, LOCAL_CONNECT_TIMEOUT)
}

/// Like [`connect_local`], bounding the Zenoh session open by `timeout`.
pub fn connect_local_timeout(
    dir: impl AsRef<Path>,
    host: &str,
    timeout: Duration,
) -> anyhow::Result<Conn> {
    let dir = dir.as_ref();
    let url_path = dir.join(BUS_URL_FILE);
    let url = match std::fs::read_to_string(&url_path) {
        Ok(s) => s.trim().to_string(),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Err(ErrNoBus.into()),
        Err(e) => {
            return Err(agent_base::gostd::os::PathError::new(
                "open",
                &url_path.to_string_lossy(),
                e,
            )
            .into());
        }
    };
    validate_host(host)?;
    if !url.starts_with(LOCAL_LOCATOR_PREFIX) {
        return Err(ErrNoBus.into());
    }
    let sock = zconfig::local_socket(dir);
    if let Err(e) = UnixStream::connect(&sock) {
        if no_listener(&e) {
            return Err(ErrNoBus.into());
        }
        return Err(
            agent_base::gostd::os::PathError::new("dial", &sock.to_string_lossy(), e).into(),
        );
    }

    let cfg = zconfig::client_config(dir)?;
    let (tx, rx) = std::sync::mpsc::sync_channel(1);
    std::thread::Builder::new()
        .name("agent-bus-connect".to_string())
        .spawn(move || {
            // Opened too late, the session drops (and closes) here.
            let _ = tx.send(zenoh::open(cfg).wait());
        })
        .map_err(|e| anyhow::anyhow!("connecting to the bus: {e}"))?;
    let caller = caller_name(dir, host);
    match rx.recv_timeout(timeout) {
        Ok(Ok(session)) => Ok(Conn {
            session,
            url: Arc::from(url),
            host: Arc::from(host),
            caller: Arc::from(caller),
        }),
        Ok(Err(e)) => {
            // The bus may have stopped since the probe.
            if UnixStream::connect(&sock).is_err_and(|e| no_listener(&e)) {
                return Err(ErrNoBus.into());
            }
            Err(anyhow::anyhow!("connecting to the bus at {url}: {e}"))
        }
        Err(_) => Err(anyhow::anyhow!(
            "the bus at {url} didn't open a session within {}",
            format_duration(timeout)
        )),
    }
}

/// Set once a process has said its bus identity's name isn't the one it
/// calls by.
static NAME_WARNED: AtomicBool = AtomicBool::new(false);

/// The name this host's calls give as their caller: its bus identity's (the
/// bus dir's `host` file), which the access lists know it by; `host` (the
/// config's) when there is none, or it isn't a host name. Either surprise is
/// said once on stderr.
fn caller_name(dir: &Path, host: &str) -> String {
    let Some(name) = crate::identity::identity_host(dir) else {
        return host.to_string();
    };
    if let Err(e) = validate_host(&name) {
        if !NAME_WARNED.swap(true, Ordering::Relaxed) {
            eprintln!(
                "bus: the bus identity's host file in {} holds {}, which isn't a host name ({e:#}): calling as {host}",
                dir.display(),
                quote(&name)
            );
        }
        return host.to_string();
    }
    if !name.eq_ignore_ascii_case(host) && !NAME_WARNED.swap(true, Ordering::Relaxed) {
        eprintln!(
            "bus: this host is {name} on its bus but {host} in its config: calling as {name}, the name its bus's lists know"
        );
    }
    name
}

/// Reports whether a socket connect failed because nothing listens there.
fn no_listener(e: &std::io::Error) -> bool {
    matches!(
        e.kind(),
        std::io::ErrorKind::NotFound
            | std::io::ErrorKind::ConnectionRefused
            | std::io::ErrorKind::AddrNotAvailable
    )
}

/// Calls the RPC ops of other hosts' buses (`RPCClient` in Go).
#[derive(Clone, Debug)]
pub struct RpcClient {
    pub(crate) nc: Conn,
    timeout: Duration,
    custom_timeout: bool,
}

pub type RPCClient = RpcClient;

impl RpcClient {
    /// Returns an RPC client over `nc`. Zero `timeout` uses [`DEFAULT_RPC_TIMEOUT`].
    pub fn new(nc: Conn, timeout: Duration) -> Self {
        let custom_timeout = !timeout.is_zero();
        let timeout = if custom_timeout {
            timeout
        } else {
            DEFAULT_RPC_TIMEOUT
        };
        Self {
            nc,
            timeout,
            custom_timeout,
        }
    }

    fn with_min_timeout(&self, min: Duration) -> Self {
        Self {
            nc: self.nc.clone(),
            timeout: self.timeout.max(min),
            custom_timeout: self.custom_timeout,
        }
    }

    pub(crate) fn with_fleet_timeout(&self) -> Self {
        let timeout = if self.custom_timeout {
            self.timeout.min(FLEET_TIMEOUT)
        } else {
            FLEET_TIMEOUT
        };
        Self {
            nc: self.nc.clone(),
            timeout,
            custom_timeout: self.custom_timeout,
        }
    }

    /// Returns the agents on `host`.
    pub fn list(&self, ctx: &Context, host: &str) -> anyhow::Result<Vec<AgentInfo>> {
        Ok(self.list_host(ctx, host)?.agents)
    }

    /// Returns `host`'s `list` reply: its agents and `agent_binary`.
    pub fn list_host(&self, ctx: &Context, host: &str) -> anyhow::Result<ListResponse> {
        self.list_request(ctx, host, ListRequest::default())
    }

    /// Returns `host`'s `list` reply with its newest message lines too
    /// (`messages`, absent from a host that predates them).
    pub fn list_with_messages(&self, ctx: &Context, host: &str) -> anyhow::Result<ListResponse> {
        self.list_request(ctx, host, ListRequest { messages: true })
    }

    fn list_request(
        &self,
        ctx: &Context,
        host: &str,
        req: ListRequest,
    ) -> anyhow::Result<ListResponse> {
        let mut resp: ListResponse = self.call(ctx, host, OP_LIST, &req)?;
        resp.agent_binary = clean(&resp.agent_binary);
        resp.attach_flags.truncate(32);
        for f in &mut resp.attach_flags {
            *f = clean_single_line(f);
        }
        for a in &mut resp.agents {
            clean_agent_info(a);
        }
        Ok(resp)
    }

    /// Returns the status of a remote agent.
    pub fn status(&self, ctx: &Context, ref_: &AgentRef) -> anyhow::Result<StatusResponse> {
        let req = StatusRequest {
            agent: ref_.name.clone(),
        };
        let mut resp: StatusResponse = self.call_agent(ctx, ref_, OP_STATUS, &req)?;
        resp.status = clean(&resp.status);
        resp.end_reason = clean(&resp.end_reason);
        resp.source = clean(&resp.source);
        resp.event = clean(&resp.event);
        resp.detail = clean(&resp.detail);
        resp.tool = clean(&resp.tool);
        clean_tool_input_in_place(&mut resp.tool_input);
        resp.reported_status = clean(&resp.reported_status);
        resp.model = clean(&resp.model);
        resp.effort = clean(&resp.effort);
        Ok(resp)
    }

    /// Returns a remote agent's screen as plain text, with every control character stripped.
    pub fn capture(&self, ctx: &Context, ref_: &AgentRef, lines: i64) -> anyhow::Result<String> {
        let req = CaptureRequest {
            agent: ref_.name.clone(),
            lines,
            raw: false,
            grid: false,
        };
        let resp: CaptureResponse = self.call_agent(ctx, ref_, OP_CAPTURE, &req)?;
        Ok(clean(&resp.output))
    }

    /// Asks a remote host for cells (`grid: true`, never `raw: true`) so the caller can render
    /// SGR locally from `resp.grid` without ever printing escape sequences from the remote host.
    /// `resp.output` is always sanitized of control characters (used as the plain-text fallback
    /// when the remote host predates grid capture and omits `resp.grid`).
    pub fn capture_cells(
        &self,
        ctx: &Context,
        ref_: &AgentRef,
        lines: i64,
    ) -> anyhow::Result<CaptureResponse> {
        let req = CaptureRequest {
            agent: ref_.name.clone(),
            lines,
            raw: false,
            grid: true,
        };
        let mut resp: CaptureResponse = self.call_agent(ctx, ref_, OP_CAPTURE, &req)?;
        resp.output = clean(&resp.output);
        Ok(resp)
    }

    /// Returns a remote agent's screen as raw grid-capture JSON (`CaptureGridReply`), leaving
    /// parsing and control-character cleaning (`agent_termd::clean_grid`) to the caller. An error
    /// names the host when it can't send cells: its `agent` or its g3d-termd predates grid
    /// capture.
    pub fn capture_grid(
        &self,
        ctx: &Context,
        ref_: &AgentRef,
        lines: i64,
    ) -> anyhow::Result<Box<serde_json::value::RawValue>> {
        let resp = self.capture_cells(ctx, ref_, lines)?;
        let Some(g) = resp.grid else {
            anyhow::bail!(
                "{} sent text, not cells: its agent or g3d-termd predates grid capture (termd protocol 1.7); plain capture still works",
                clean(&ref_.host)
            );
        };
        Ok(g)
    }

    /// Sends `message` to a remote agent.
    pub fn send(&self, ctx: &Context, ref_: &AgentRef, message: &str) -> anyhow::Result<()> {
        let _ = self.send_message(
            ctx,
            ref_,
            SendRequest {
                agent: String::new(),
                message: message.to_string(),
                now: false,
                ..Default::default()
            },
        )?;
        Ok(())
    }

    /// Sends a message to a remote agent, returning `None` if the serving host
    /// predates `SendResponse`.
    pub fn send_message(
        &self,
        ctx: &Context,
        ref_: &AgentRef,
        mut req: SendRequest,
    ) -> anyhow::Result<Option<SendResponse>> {
        req.agent = ref_.name.clone();
        if ref_.host.is_empty() {
            anyhow::bail!("{OP_SEND}: no host given for agent {}", quote(&ref_.name));
        }
        let Some(mut resp): Option<SendResponse> =
            self.call_optional(ctx, &ref_.host, OP_SEND, &req)?
        else {
            return Ok(None);
        };
        resp.status = clean(&resp.status);
        resp.detail = clean(&resp.detail);
        resp.held_until = clean(&resp.held_until);
        resp.input_blocked = clean(&resp.input_blocked);
        resp.unchecked = clean(&resp.unchecked);
        resp.already_delivered_via = clean(&resp.already_delivered_via);
        Ok(Some(resp))
    }

    /// Answers a remote agent's permission prompt.
    pub fn respond(
        &self,
        ctx: &Context,
        ref_: &AgentRef,
        mut req: RespondRequest,
    ) -> anyhow::Result<()> {
        req.agent = ref_.name.clone();
        self.call_agent_unit(ctx, ref_, OP_RESPOND, &req)
    }

    /// Types the messages held for a remote agent if it is at its prompt.
    pub fn deliver(&self, ctx: &Context, ref_: &AgentRef) -> anyhow::Result<DeliverResponse> {
        let long = self.with_min_timeout(DELIVER_TIMEOUT);
        let req = RespondRequest {
            agent: ref_.name.clone(),
            response: RESPONSE_DELIVER.to_string(),
            force: false,
            expect_tool: String::new(),
        };
        let mut resp: DeliverResponse = long.call_agent(ctx, ref_, OP_RESPOND, &req)?;
        resp.status = clean(&resp.status);
        Ok(resp)
    }

    /// Sends raw `text` and/or `key` to a remote agent's terminal.
    pub fn keys(
        &self,
        ctx: &Context,
        ref_: &AgentRef,
        text: &str,
        key: &str,
    ) -> anyhow::Result<()> {
        let req = KeysRequest {
            agent: ref_.name.clone(),
            text: text.to_string(),
            key: key.to_string(),
            ..Default::default()
        };
        self.call_agent_unit(ctx, ref_, OP_KEYS, &req)
    }

    /// Types `text` (then Enter, if `enter`) into g3d-termd terminal
    /// `terminal` on `host`, in namespace `ns` (empty: the one that host runs
    /// its agents in).
    pub fn keys_terminal(
        &self,
        ctx: &Context,
        host: &str,
        ns: &str,
        terminal: &str,
        text: &str,
        enter: bool,
    ) -> anyhow::Result<KeysResponse> {
        let req = KeysRequest {
            terminal: terminal.to_string(),
            ns: ns.to_string(),
            text: text.to_string(),
            enter,
            ..Default::default()
        };
        let mut resp: KeysResponse = self.call(ctx, host, OP_KEYS, &req)?;
        resp.reason = clean(&resp.reason);
        resp.error = clean(&resp.error);
        Ok(resp)
    }

    /// Starts an agent on `ref_.host`.
    pub fn spawn(
        &self,
        ctx: &Context,
        ref_: &AgentRef,
        mut req: SpawnRequest,
    ) -> anyhow::Result<SpawnResponse> {
        req.agent = ref_.name.clone();
        let long = self.with_min_timeout(SPAWN_TIMEOUT);
        let mut resp: SpawnResponse = long.call_agent(ctx, ref_, OP_SPAWN, &req)?;
        resp.name = clean(&resp.name);
        resp.session = clean(&resp.session);
        resp.backend = clean(&resp.backend);
        resp.spawned_by = clean(&resp.spawned_by);
        resp.cwd = clean(&resp.cwd);
        resp.task_file = clean(&resp.task_file);
        resp.model = clean(&resp.model);
        resp.effort = clean(&resp.effort);
        resp.task_item = clean(&resp.task_item);
        resp.task_error = clean(&resp.task_error);
        resp.task_warning = clean(&resp.task_warning);
        resp.status = clean(&resp.status);
        resp.detail = clean(&resp.detail);
        resp.end_reason = clean(&resp.end_reason);
        Ok(resp)
    }

    /// Returns what `agent logs` prints for a remote agent, sanitized.
    pub fn logs(
        &self,
        ctx: &Context,
        ref_: &AgentRef,
        mut req: LogsRequest,
    ) -> anyhow::Result<LogsResponse> {
        req.agent = ref_.name.clone();
        let mut resp: LogsResponse = self.call_agent(ctx, ref_, OP_LOGS, &req)?;
        resp.output = clean(&resp.output);
        resp.hint = clean(&resp.hint);
        Ok(resp)
    }

    /// Reads one bounded, serving-host-scrubbed page of a remote agent's
    /// transcript (`OP_TRANSCRIPT`), sanitizing every string in the reply.
    pub fn transcript(
        &self,
        ctx: &Context,
        ref_: &AgentRef,
        mut req: TranscriptRequest,
    ) -> anyhow::Result<TranscriptResponse> {
        if !ref_.name.is_empty() {
            req.agent = ref_.name.clone();
        }
        let mut resp: TranscriptResponse = self.call_agent(ctx, ref_, OP_TRANSCRIPT, &req)?;
        clean_transcript_response(&mut resp);
        Ok(resp)
    }

    /// Reads one bounded, serving-host-scrubbed transcript page from `host`
    /// (`OP_TRANSCRIPT`, addressed by `req.agent` and/or `req.session_id`),
    /// sanitizing every string in the reply.
    pub fn transcript_on_host(
        &self,
        ctx: &Context,
        host: &str,
        req: TranscriptRequest,
    ) -> anyhow::Result<TranscriptResponse> {
        if host.is_empty() {
            anyhow::bail!("{OP_TRANSCRIPT}: no host given");
        }
        let mut resp: TranscriptResponse = self.call(ctx, host, OP_TRANSCRIPT, &req)?;
        clean_transcript_response(&mut resp);
        Ok(resp)
    }

    /// Reads a remote agent's state, one key or (`req.key` empty) every key,
    /// with every string sanitized. Values come redacted by the host.
    pub fn state(
        &self,
        ctx: &Context,
        ref_: &AgentRef,
        mut req: StateRequest,
    ) -> anyhow::Result<StateResponse> {
        req.agent = ref_.name.clone();
        let mut resp: StateResponse = self.call_agent(ctx, ref_, OP_STATE, &req)?;
        for e in &mut resp.entries {
            e.key = clean(&e.key);
            e.value = clean(&e.value);
        }
        for k in resp
            .keys
            .iter_mut()
            .chain(&mut resp.redacted)
            .chain(&mut resp.cut)
        {
            *k = clean(k);
        }
        Ok(resp)
    }

    /// The underlying bus connection (for following `Alive` tokens or sharing
    /// one session across streams).
    pub fn conn(&self) -> &Conn {
        &self.nc
    }

    /// Resumes an ended agent on `ref_.host`.
    pub fn resume(
        &self,
        ctx: &Context,
        ref_: &AgentRef,
        mut req: ResumeRequest,
    ) -> anyhow::Result<ResumeResponse> {
        req.agent = ref_.name.clone();
        let long = self.with_min_timeout(SPAWN_TIMEOUT);
        let mut resp: ResumeResponse = long.call_agent(ctx, ref_, OP_RESUME, &req)?;
        resp.name = clean(&resp.name);
        resp.namespace = clean(&resp.namespace);
        resp.session = clean(&resp.session);
        resp.backend = clean(&resp.backend);
        resp.session_id = clean(&resp.session_id);
        resp.cwd = clean(&resp.cwd);
        resp.status = clean(&resp.status);
        resp.end_reason = clean(&resp.end_reason);
        resp.detail = clean(&resp.detail);
        Ok(resp)
    }

    /// Cleans up an agent on `ref_.host`: that host's own cleanup, whose
    /// printed lines come back sanitized. It waits as long as a spawn may
    /// (cleanup asks the CLI to exit first).
    pub fn cleanup(
        &self,
        ctx: &Context,
        ref_: &AgentRef,
        mut req: CleanupRequest,
    ) -> anyhow::Result<CleanupResponse> {
        req.agent = ref_.name.clone();
        let long = self.with_min_timeout(SPAWN_TIMEOUT);
        let mut resp: CleanupResponse = long.call_agent(ctx, ref_, OP_CLEANUP, &req)?;
        resp.output = clean(&resp.output);
        Ok(resp)
    }

    /// Revives an ended agent on `ref_.host` and re-briefs it from its handoff doc.
    pub fn revive(
        &self,
        ctx: &Context,
        ref_: &AgentRef,
        mut req: ReviveRequest,
    ) -> anyhow::Result<ReviveResponse> {
        req.agent = ref_.name.clone();
        let long = self.with_min_timeout(SPAWN_TIMEOUT);
        let mut resp: ReviveResponse = long.call_agent(ctx, ref_, OP_REVIVE, &req)?;
        resp.name = clean(&resp.name);
        resp.action = clean(&resp.action);
        resp.session = clean(&resp.session);
        resp.backend = clean(&resp.backend);
        resp.session_id = clean(&resp.session_id);
        resp.cwd = clean(&resp.cwd);
        resp.status = clean(&resp.status);
        resp.detail = clean(&resp.detail);
        resp.handoff_path = clean(&resp.handoff_path);
        Ok(resp)
    }

    /// Requests an event-driven turn-boundary restart of `ref_` on `ref_.host`.
    pub fn restart(
        &self,
        ctx: &Context,
        ref_: &AgentRef,
        mut req: RestartRequest,
    ) -> anyhow::Result<RestartResponse> {
        req.agent = ref_.name.clone();
        let min_timeout = restart_rpc_timeout(&req);
        let long = self.with_min_timeout(min_timeout);
        let mut resp: RestartResponse = long.call_agent(ctx, ref_, OP_RESTART, &req)?;
        resp.name = clean(&resp.name);
        resp.phase = clean(&resp.phase);
        resp.skip_reason = clean(&resp.skip_reason);
        resp.handoff_path = clean(&resp.handoff_path);
        resp.old_cli_version = clean(&resp.old_cli_version);
        resp.new_cli_version = clean(&resp.new_cli_version);
        resp.error = clean(&resp.error);
        Ok(resp)
    }

    /// Sends a friction request to `host` and returns its answer, sanitized.
    pub fn friction(
        &self,
        ctx: &Context,
        host: &str,
        req: FrictionRequest,
    ) -> anyhow::Result<FrictionResponse> {
        let mut resp: FrictionResponse = self.call(ctx, host, OP_FRICTION, &req)?;
        for e in &mut resp.entries {
            e.host = clean(&e.host);
            e.uid = clean(&e.uid);
            e.status = clean(&e.status);
            e.kind = clean(&e.kind);
            e.summary = clean(&e.summary);
            e.resolved_by = clean(&e.resolved_by);
            e.resolution = clean(&e.resolution);
            e.filed_by = clean(&e.filed_by);
            if let Some(ref mut req_ref) = e.requested {
                req_ref.host = clean(&req_ref.host);
                req_ref.uid = clean(&req_ref.uid);
            }
            for link in &mut e.links {
                link.host = clean(&link.host);
                link.uid = clean(&link.uid);
            }
        }
        Ok(resp)
    }

    /// Asks `host` for the manager's view of it (`agent manage view`), with
    /// every string in the answer sanitized. When `host` doesn't allow
    /// `manage` (an older `agent`, or its `--remote-ops`), the error says so.
    pub fn manage(
        &self,
        ctx: &Context,
        host: &str,
        req: &agent_wire::ManageRequest,
    ) -> anyhow::Result<agent_wire::HostView> {
        let mut view: agent_wire::HostView = self.call_strict(ctx, host, OP_MANAGE, req)?;
        clean_host_view(&mut view);
        // The host is the one asked, whatever it calls itself.
        view.host = host.to_string();
        view.reachable = true;
        // A peer can only speak for its own recorded messages: drop any whose
        // msg/to names another host, and keep at most MESSAGE_LINES_KEPT newest.
        view.messages.retain(|m| {
            let rec = m.host();
            let to_ok =
                m.to.rsplit_once('@')
                    .is_some_and(|(n, h)| h == host && crate::contract::is_valid_name(n));
            rec == host && crate::contract::is_valid_name(rec) && to_ok
        });
        if view.messages.len() > agent_wire::MESSAGE_LINES_KEPT {
            let start = view.messages.len() - agent_wire::MESSAGE_LINES_KEPT;
            view.messages = view.messages.split_off(start);
        }
        Ok(view)
    }

    /// Asks `host` for its roster (`agent roster`; the fleet timeout, 3s),
    /// with every string in the answer sanitized. When `host` doesn't allow
    /// `roster` (an older `agent`, or its `--remote-ops`), fails with
    /// [`NoRespondersError`] or [`TimeoutError`] (see [`is_unanswered`]).
    pub fn roster(&self, ctx: &Context, host: &str) -> anyhow::Result<agent_roster::HostRoster> {
        let client = self.with_fleet_timeout();
        let mut raw: serde_json::Value = client.call(
            ctx,
            host,
            OP_ROSTER,
            &agent_roster::RosterRequest::default(),
        )?;
        clean_json(&mut raw);
        let mut view: agent_roster::HostRoster = serde_json::from_value(raw)?;
        // The host is the one asked, whatever it calls itself, and its
        // answer is read.
        view.host = host.to_string();
        view.error.clear();
        view.fix.clear();
        Ok(view)
    }

    /// Asks `host`'s index (the `index` op, the client's timeout: 10s by
    /// default) with `req` (`agent_index::remote::Ask` or `ViewAsk`), every
    /// string in the answer sanitized; the caller reads it as
    /// `agent_index::remote::Answer` or `ViewAnswer`.
    /// When `host` doesn't serve `index` (an older `agent`, or its
    /// `--remote-ops`), fails with [`NoRespondersError`] or [`TimeoutError`]
    /// (see [`is_unanswered`]).
    pub fn index<Req: Serialize>(
        &self,
        ctx: &Context,
        host: &str,
        req: &Req,
    ) -> anyhow::Result<serde_json::Value> {
        let mut raw: serde_json::Value = self.call(ctx, host, OP_INDEX, req)?;
        clean_json(&mut raw);
        Ok(raw)
    }

    /// Queries `host`'s `fleet` view (3s default timeout), sanitizing remote text.
    /// When `host` doesn't allow `fleet`, fails with
    /// [`NoRespondersError`] or [`TimeoutError`] (see [`is_unanswered`]).
    pub fn fleet(&self, ctx: &Context, host: &str, req: FleetRequest) -> anyhow::Result<FleetHost> {
        let client = self.with_fleet_timeout();
        let mut resp: FleetHost = client.call(ctx, host, OP_FLEET, &req)?;
        clean_fleet_host(&mut resp);
        Ok(resp)
    }

    /// Sends a `template` request (`list`, `start`, or `resume`) to `host` and
    /// returns its sanitized response.
    pub fn template(
        &self,
        ctx: &Context,
        host: &str,
        req: TemplateRequest,
    ) -> anyhow::Result<TemplateResponse> {
        let client = if req.action == TEMPLATE_START || req.action == TEMPLATE_RESUME {
            self.with_min_timeout(SPAWN_TIMEOUT)
        } else {
            self.clone()
        };
        let mut resp: TemplateResponse = client.call(ctx, host, OP_TEMPLATE, &req)?;
        for t in &mut resp.templates {
            t.name = clean(&t.name);
            t.backend = clean(&t.backend);
            t.model = clean(&t.model);
            t.effort = clean(&t.effort);
            t.cwd = clean(&t.cwd);
            t.brief = clean(&t.brief);
            t.problem = clean(&t.problem);
        }
        if let Some(ref mut a) = resp.agent {
            clean_agent_info(a);
        }
        Ok(resp)
    }

    /// Sends a `stage` request (`stage`, `list`, or `close`) to `host`,
    /// sanitizing every string in the reply.
    pub fn stage(
        &self,
        ctx: &Context,
        host: &str,
        req: &StageRequest,
    ) -> anyhow::Result<StageResponse> {
        let client = if req.action == STAGE_STAGE {
            self.with_min_timeout(STAGE_TIMEOUT)
        } else {
            self.clone()
        };
        let mut raw: serde_json::Value = client.call(ctx, host, OP_STAGE, req)?;
        clean_json(&mut raw);
        let mut resp: StageResponse = serde_json::from_value(raw)?;
        resp.host = host.to_string();
        Ok(resp)
    }

    fn call_agent<Req: Serialize, Out: Default + DeserializeOwned>(
        &self,
        ctx: &Context,
        ref_: &AgentRef,
        op: &str,
        req: &Req,
    ) -> anyhow::Result<Out> {
        if ref_.host.is_empty() {
            anyhow::bail!("{op}: no host given for agent {}", quote(&ref_.name));
        }
        self.call(ctx, &ref_.host, op, req)
    }

    fn call_agent_unit<Req: Serialize>(
        &self,
        ctx: &Context,
        ref_: &AgentRef,
        op: &str,
        req: &Req,
    ) -> anyhow::Result<()> {
        if ref_.host.is_empty() {
            anyhow::bail!("{op}: no host given for agent {}", quote(&ref_.name));
        }
        self.call_unit(ctx, &ref_.host, op, req)
    }

    pub(crate) fn call<Req: Serialize, Out: Default + DeserializeOwned>(
        &self,
        ctx: &Context,
        host: &str,
        op: &str,
        req: &Req,
    ) -> anyhow::Result<Out> {
        let resp = self.send_rpc(ctx, host, op, req)?;
        decode_rpc_data_allow_null(host, op, resp.data.as_deref())
    }

    fn call_strict<Req: Serialize, Out: DeserializeOwned>(
        &self,
        ctx: &Context,
        host: &str,
        op: &str,
        req: &Req,
    ) -> anyhow::Result<Out> {
        let resp = self.send_rpc(ctx, host, op, req)?;
        decode_rpc_data_strict(host, op, resp.data.as_deref())
    }

    fn call_optional<Req: Serialize, Out: DeserializeOwned>(
        &self,
        ctx: &Context,
        host: &str,
        op: &str,
        req: &Req,
    ) -> anyhow::Result<Option<Out>> {
        let resp = self.send_rpc(ctx, host, op, req)?;
        let Some(raw) = resp.data else {
            return Ok(None);
        };
        let s = raw.get();
        if s.is_empty() || s == "null" {
            return Ok(None);
        }
        let out = decode_json_reply(host, op, s)?;
        Ok(Some(out))
    }

    fn call_unit<Req: Serialize>(
        &self,
        ctx: &Context,
        host: &str,
        op: &str,
        req: &Req,
    ) -> anyhow::Result<()> {
        let _ = self.send_rpc(ctx, host, op, req)?;
        Ok(())
    }

    /// Sends a raw JSON payload for `op` to `host` over this client's live bus
    /// connection, honoring `op`'s timeout, rejecting `OP_STREAM`, and
    /// sanitizing every string and key in the reply payload via [`clean_json`]
    /// (plus nested JSON-encoded `tool_input` strings).
    pub fn call_raw(
        &self,
        ctx: &Context,
        host: &str,
        op: &str,
        data: &[u8],
    ) -> anyhow::Result<Option<Box<serde_json::value::RawValue>>> {
        if op == OP_STREAM {
            anyhow::bail!("op \"stream\" uses stream.sock, not control.sock RPC");
        }
        if !crate::contract::is_valid_name(op) {
            anyhow::bail!("invalid RPC op {}", quote(op));
        }
        let client = self.client_for_raw_op(op, data);
        let resp = client.send_rpc_bytes(ctx, host, op, data.to_vec())?;
        let Some(raw) = resp.data else {
            return Ok(None);
        };
        let s = raw.get().trim();
        if s.is_empty() || s == "null" {
            return Ok(None);
        }
        let mut val: serde_json::Value = decode_json_reply(host, op, s)?;
        clean_json_with_tool_inputs(&mut val);
        let cleaned = serde_json::value::to_raw_value(&val).map_err(|e| {
            anyhow::anyhow!(
                "re-encoding {op} reply from host {}: {}",
                quote(host),
                clean(&e.to_string())
            )
        })?;
        Ok(Some(cleaned))
    }

    fn client_for_raw_op(&self, op: &str, data: &[u8]) -> Self {
        match op {
            OP_FLEET | OP_ROSTER => self.with_fleet_timeout(),
            OP_RESPOND => {
                if serde_json::from_slice::<RespondRequest>(data)
                    .is_ok_and(|r| r.response == RESPONSE_DELIVER)
                {
                    self.with_min_timeout(DELIVER_TIMEOUT)
                } else {
                    self.clone()
                }
            }
            OP_SPAWN | OP_RESUME | OP_CLEANUP | OP_REVIVE => self.with_min_timeout(SPAWN_TIMEOUT),
            OP_TEMPLATE => {
                if serde_json::from_slice::<TemplateRequest>(data)
                    .is_ok_and(|r| r.action == TEMPLATE_START || r.action == TEMPLATE_RESUME)
                {
                    self.with_min_timeout(SPAWN_TIMEOUT)
                } else {
                    self.clone()
                }
            }
            OP_RESTART => {
                let min_timeout = serde_json::from_slice::<RestartRequest>(data)
                    .map(|r| restart_rpc_timeout(&r))
                    .unwrap_or(SPAWN_TIMEOUT);
                self.with_min_timeout(min_timeout)
            }
            OP_STAGE => {
                if serde_json::from_slice::<StageRequest>(data)
                    .is_ok_and(|r| r.action == STAGE_STAGE)
                {
                    self.with_min_timeout(STAGE_TIMEOUT)
                } else {
                    self.clone()
                }
            }
            _ => self.clone(),
        }
    }

    fn send_rpc<Req: Serialize>(
        &self,
        ctx: &Context,
        host: &str,
        op: &str,
        req: &Req,
    ) -> anyhow::Result<RPCResponse> {
        let data =
            serde_json::to_vec(req).map_err(|e| anyhow::anyhow!("encoding {op} request: {e}"))?;
        self.send_rpc_bytes(ctx, host, op, data)
    }

    fn send_rpc_bytes(
        &self,
        ctx: &Context,
        host: &str,
        op: &str,
        data: Vec<u8>,
    ) -> anyhow::Result<RPCResponse> {
        validate_host(host)?;

        let (call_ctx, cancel) = Context::with_timeout(ctx, self.timeout);
        let res = self.nc.call_op(&call_ctx, host, op, data, self.timeout);
        cancel.cancel();
        let msg =
            res.map_err(|e| e.into_error(host, op, self.timeout, &self.nc.host, &self.nc.caller))?;

        let resp = decode_rpc_envelope(host, op, &msg.data)?;
        if !resp.error.is_empty() {
            return Err(RemoteError {
                host: host.to_string(),
                op: op.to_string(),
                msg: clean(&resp.error),
                refused: resp.refused,
            }
            .into());
        }
        Ok(resp)
    }
}

fn decode_json_reply<Out: DeserializeOwned>(host: &str, op: &str, s: &str) -> anyhow::Result<Out> {
    serde_json::from_str(s).map_err(|e| {
        anyhow::anyhow!(
            "malformed {op} reply from host {}: {}",
            quote(host),
            clean(&e.to_string())
        )
    })
}

fn decode_rpc_data_allow_null<Out: Default + DeserializeOwned>(
    host: &str,
    op: &str,
    raw: Option<&serde_json::value::RawValue>,
) -> anyhow::Result<Out> {
    let Some(raw) = raw else {
        anyhow::bail!("empty {op} reply from host {}", quote(host));
    };
    let s = raw.get().trim();
    if s.is_empty() {
        anyhow::bail!("empty {op} reply from host {}", quote(host));
    }
    if s == "null" {
        return Ok(Out::default());
    }
    decode_json_reply(host, op, s)
}

fn decode_rpc_data_strict<Out: DeserializeOwned>(
    host: &str,
    op: &str,
    raw: Option<&serde_json::value::RawValue>,
) -> anyhow::Result<Out> {
    let Some(raw) = raw else {
        anyhow::bail!("empty {op} reply from host {}", quote(host));
    };
    let s = raw.get().trim();
    if s.is_empty() {
        anyhow::bail!("empty {op} reply from host {}", quote(host));
    }
    decode_json_reply(host, op, s)
}

fn decode_rpc_envelope(host: &str, op: &str, data: &[u8]) -> anyhow::Result<RPCResponse> {
    serde_json::from_slice(data).map_err(|e| {
        anyhow::anyhow!(
            "malformed {op} reply from host {}: {}",
            quote(host),
            clean(&e.to_string())
        )
    })
}

fn clean(s: &str) -> String {
    sanitize_terminal(s)
}

const MAX_SINGLE_LINE_BYTES: usize = 128;

fn clean_single_line(s: &str) -> String {
    sanitize_single_line(s, MAX_SINGLE_LINE_BYTES)
}

/// Sanitizes every string in a JSON document in place, keys included. Clean
/// strings and objects whose keys are all clean incur zero allocations.
pub(crate) fn clean_json(v: &mut serde_json::Value) {
    clean_json_inner(v, false);
}

/// Single-pass variant of [`clean_json`] that also sanitizes nested
/// JSON-encoded `"tool_input"` string fields in place (for `fleet`, `manage`,
/// and `call_raw` replies).
pub(crate) fn clean_json_with_tool_inputs(v: &mut serde_json::Value) {
    clean_json_inner(v, true);
}

fn clean_json_inner(v: &mut serde_json::Value, clean_tool_inputs: bool) {
    match v {
        serde_json::Value::String(s) => sanitize_terminal_in_place(s),
        serde_json::Value::Array(a) => {
            for item in a {
                clean_json_inner(item, clean_tool_inputs);
            }
        }
        serde_json::Value::Object(o) => clean_json_map(o, clean_tool_inputs),
        _ => {}
    }
}

fn clean_json_map(o: &mut serde_json::Map<String, serde_json::Value>, clean_tool_inputs: bool) {
    if o.keys().any(|k| needs_terminal_sanitize(k)) {
        let old = std::mem::take(o);
        for (mut k, mut val) in old {
            sanitize_terminal_in_place(&mut k);
            if clean_tool_inputs && k == "tool_input" {
                if let serde_json::Value::String(s) = &mut val {
                    clean_tool_input_in_place(s);
                } else {
                    clean_json_inner(&mut val, clean_tool_inputs);
                }
            } else {
                clean_json_inner(&mut val, clean_tool_inputs);
            }
            o.insert(k, val);
        }
    } else {
        for (k, val) in o.iter_mut() {
            if clean_tool_inputs
                && k == "tool_input"
                && let serde_json::Value::String(s) = val
            {
                clean_tool_input_in_place(s);
                continue;
            }
            clean_json_inner(val, clean_tool_inputs);
        }
    }
}

/// Sanitizes `tool_input` in place as raw text and — when it is JSON — inside
/// every decoded string value/key, so JSON-escaped control sequences
/// (`\u001b]52;...`) cannot survive into `format_tool_input` when the CLI
/// decodes `tool_input`. Fails closed (clears `s`) whenever strict `serde_json`
/// parsing fails on input that the more permissive `gojson` parser accepts (e.g.
/// lone surrogates, out-of-range numbers, or >128 nesting depth), while keeping
/// non-JSON / `… [truncated]` previews intact after raw control stripping.
fn clean_tool_input_in_place(s: &mut String) {
    sanitize_terminal_in_place(s);
    if s.is_empty() {
        return;
    }
    match serde_json::from_str::<serde_json::Value>(s) {
        Ok(mut val) => {
            clean_json(&mut val);
            match serde_json::to_string(&val) {
                Ok(reencoded) => *s = reencoded,
                Err(_) => s.clear(),
            }
        }
        Err(_) if agent_base::gostd::json::valid(s.as_bytes()) => s.clear(),
        Err(_) => {}
    }
}

/// Compile-time witness that a wire field type cannot carry unsanitized strings.
///
/// Exhaustive struct destructuring in [`clean_host_view`] and [`clean_fleet_host`]
/// (zero `..` wildcards) paired with [`assert_clean_scalar`] ensures adding a
/// new field or changing a scalar field's type to `String`/map fails to compile
/// until explicitly sanitized.
trait CleanScalar {}

impl CleanScalar for bool {}
impl CleanScalar for i32 {}
impl CleanScalar for i64 {}
impl CleanScalar for u32 {}
impl CleanScalar for u64 {}
impl CleanScalar for usize {}
impl CleanScalar for f64 {}
impl CleanScalar for agent_wire::Time {}
impl CleanScalar for agent_wire::Slice {}
impl CleanScalar for agent_wire::SessionState {}
impl<T: CleanScalar> CleanScalar for Option<T> {}
impl<T: CleanScalar> CleanScalar for Vec<T> {}

const _: fn() = || {
    fn assert_copy<T: Copy>() {}
    assert_copy::<agent_wire::Time>();
    assert_copy::<agent_wire::Slice>();
    assert_copy::<agent_wire::SessionState>();
};

#[inline]
fn assert_clean_scalar<T: CleanScalar>(_: &T) {}

#[inline]
fn clean_opt_string(s: &mut Option<String>) {
    if let Some(inner) = s {
        sanitize_terminal_in_place(inner);
    }
}

#[inline]
fn clean_vec_string(v: &mut [String]) {
    for s in v {
        sanitize_terminal_in_place(s);
    }
}

/// Sanitizes every key and value in a `BTreeMap<String, V>` in place.
/// Rebuilds the map only when at least one key needs sanitization (zero map
/// allocations on the clean fast path).
fn clean_btree_keys<V>(
    map: &mut std::collections::BTreeMap<String, V>,
    mut clean_val: impl FnMut(&mut V),
) {
    if map.keys().any(|k| needs_terminal_sanitize(k)) {
        let old = std::mem::take(map);
        for (mut k, mut v) in old {
            sanitize_terminal_in_place(&mut k);
            clean_val(&mut v);
            map.insert(k, v);
        }
    } else {
        for v in map.values_mut() {
            clean_val(v);
        }
    }
}

fn clean_tokens(t: &mut agent_wire::Tokens) {
    let agent_wire::Tokens {
        input,
        output,
        cache_read,
        cache_creation,
        calls,
    } = t;
    assert_clean_scalar(input);
    assert_clean_scalar(output);
    assert_clean_scalar(cache_read);
    assert_clean_scalar(cache_creation);
    assert_clean_scalar(calls);
}

fn clean_footprint(f: &mut agent_wire::Footprint) {
    let agent_wire::Footprint { count, bytes } = f;
    assert_clean_scalar(count);
    assert_clean_scalar(bytes);
}

fn clean_usage(u: &mut agent_wire::Usage) {
    let agent_wire::Usage {
        tokens,
        context_tokens,
        compactions,
        by_model,
    } = u;
    clean_tokens(tokens);
    assert_clean_scalar(context_tokens);
    assert_clean_scalar(compactions);
    clean_btree_keys(by_model, clean_tokens);
}

fn clean_limit(l: &mut agent_wire::Limit) {
    let agent_wire::Limit { pct, reset_at } = l;
    assert_clean_scalar(pct);
    sanitize_terminal_in_place(reset_at);
}

fn clean_extra_usage(e: &mut agent_wire::ExtraUsage) {
    let agent_wire::ExtraUsage {
        enabled,
        disabled_reason,
        used_dollars,
        limit_dollars,
        pct,
    } = e;
    assert_clean_scalar(enabled);
    sanitize_terminal_in_place(disabled_reason);
    assert_clean_scalar(used_dollars);
    assert_clean_scalar(limit_dollars);
    assert_clean_scalar(pct);
}

fn clean_claude_limits(c: &mut agent_wire::ClaudeLimits) {
    let agent_wire::ClaudeLimits {
        plan,
        session,
        week_all,
        week_model,
        model_name,
        extra_usage,
    } = c;
    sanitize_terminal_in_place(plan);
    clean_limit(session);
    clean_limit(week_all);
    clean_limit(week_model);
    sanitize_terminal_in_place(model_name);
    if let Some(ex) = extra_usage {
        clean_extra_usage(ex);
    }
}

fn clean_quota_bar(b: &mut agent_wire::QuotaBar) {
    let agent_wire::QuotaBar {
        label,
        pct,
        reset_at,
        used,
        limit,
    } = b;
    sanitize_terminal_in_place(label);
    assert_clean_scalar(pct);
    sanitize_terminal_in_place(reset_at);
    assert_clean_scalar(used);
    assert_clean_scalar(limit);
}

fn clean_quota_bars(q: &mut agent_wire::QuotaBars) {
    let agent_wire::QuotaBars { plan, bars } = q;
    sanitize_terminal_in_place(plan);
    for b in bars {
        clean_quota_bar(b);
    }
}

fn clean_money_usage(m: &mut agent_wire::MoneyUsage) {
    let agent_wire::MoneyUsage {
        label,
        used,
        limit,
        remaining,
        currency,
    } = m;
    sanitize_terminal_in_place(label);
    assert_clean_scalar(used);
    assert_clean_scalar(limit);
    assert_clean_scalar(remaining);
    sanitize_terminal_in_place(currency);
}

fn clean_llm_usage(u: &mut agent_wire::LlmUsage) {
    let agent_wire::LlmUsage {
        path,
        error,
        captured_at,
        claude,
        glm,
        kimi,
        agy,
        openrouter,
        errors,
    } = u;
    sanitize_terminal_in_place(path);
    sanitize_terminal_in_place(error);
    sanitize_terminal_in_place(captured_at);
    if let Some(c) = claude {
        clean_claude_limits(c);
    }
    if let Some(q) = glm {
        clean_quota_bars(q);
    }
    if let Some(q) = kimi {
        clean_quota_bars(q);
    }
    if let Some(q) = agy {
        clean_quota_bars(q);
    }
    if let Some(o) = openrouter {
        clean_money_usage(o);
    }
    clean_btree_keys(errors, sanitize_terminal_in_place);
}

fn clean_message_line(m: &mut agent_wire::MessageLine) {
    let agent_wire::MessageLine {
        r#type,
        id,
        msg,
        origin,
        from,
        to,
        at,
        state,
        via,
        preview,
    } = m;
    sanitize_terminal_in_place(r#type);
    assert_clean_scalar(id);
    sanitize_terminal_in_place(msg);
    sanitize_terminal_in_place(origin);
    sanitize_terminal_in_place(from);
    sanitize_terminal_in_place(to);
    assert_clean_scalar(at);
    sanitize_terminal_in_place(state);
    sanitize_terminal_in_place(via);
    sanitize_terminal_in_place(preview);
}

fn clean_session_row(s: &mut agent_wire::SessionRow) {
    let agent_wire::SessionRow {
        session_id,
        harness,
        path,
        size,
        mtime,
        cwd,
        project,
        title,
        model,
        git_branch,
        agent,
        parent_session,
        status,
        end_reason,
        state,
        stale,
        untracked,
        usage,
        usage_with_subagents,
    } = s;
    sanitize_terminal_in_place(session_id);
    sanitize_terminal_in_place(harness);
    sanitize_terminal_in_place(path);
    assert_clean_scalar(size);
    sanitize_terminal_in_place(mtime);
    sanitize_terminal_in_place(cwd);
    sanitize_terminal_in_place(project);
    sanitize_terminal_in_place(title);
    sanitize_terminal_in_place(model);
    sanitize_terminal_in_place(git_branch);
    sanitize_terminal_in_place(agent);
    sanitize_terminal_in_place(parent_session);
    sanitize_terminal_in_place(status);
    sanitize_terminal_in_place(end_reason);
    assert_clean_scalar(state);
    assert_clean_scalar(stale);
    assert_clean_scalar(untracked);
    if let Some(u) = usage {
        clean_usage(u);
    }
    if let Some(t) = usage_with_subagents {
        clean_tokens(t);
    }
}

fn clean_friction_row(f: &mut agent_wire::FrictionRow) {
    let agent_wire::FrictionRow {
        id,
        item_id,
        kind,
        status,
        summary,
        detail,
        filed_by,
        created_at,
        votes,
        links,
        resolution,
        practice_path,
    } = f;
    assert_clean_scalar(id);
    sanitize_terminal_in_place(item_id);
    sanitize_terminal_in_place(kind);
    sanitize_terminal_in_place(status);
    sanitize_terminal_in_place(summary);
    sanitize_terminal_in_place(detail);
    sanitize_terminal_in_place(filed_by);
    sanitize_terminal_in_place(created_at);
    assert_clean_scalar(votes);
    clean_vec_string(links);
    sanitize_terminal_in_place(resolution);
    sanitize_terminal_in_place(practice_path);
}

fn clean_history_row(h: &mut agent_wire::HistoryRow) {
    let agent_wire::HistoryRow {
        at,
        agent,
        args,
        exit_code,
        duration_ms,
        error,
    } = h;
    sanitize_terminal_in_place(at);
    sanitize_terminal_in_place(agent);
    clean_vec_string(args);
    assert_clean_scalar(exit_code);
    assert_clean_scalar(duration_ms);
    sanitize_terminal_in_place(error);
}

fn clean_backup(b: &mut agent_wire::Backup) {
    let agent_wire::Backup { path, bytes, at } = b;
    sanitize_terminal_in_place(path);
    assert_clean_scalar(bytes);
    sanitize_terminal_in_place(at);
}

fn clean_data_report(d: &mut agent_wire::DataReport) {
    let agent_wire::DataReport {
        dir,
        db_bytes,
        logs_bytes,
        departed_logs_bytes,
        departed_logs,
        tables,
        transcripts,
        backups,
        untracked,
    } = d;
    sanitize_terminal_in_place(dir);
    assert_clean_scalar(db_bytes);
    assert_clean_scalar(logs_bytes);
    assert_clean_scalar(departed_logs_bytes);
    assert_clean_scalar(departed_logs);
    clean_btree_keys(tables, |v| assert_clean_scalar(v));
    clean_btree_keys(transcripts, clean_footprint);
    for b in backups {
        clean_backup(b);
    }
    assert_clean_scalar(untracked);
}

fn clean_store_commit(c: &mut agent_wire::StoreCommit) {
    let agent_wire::StoreCommit {
        sha,
        by,
        at,
        subject,
    } = c;
    sanitize_terminal_in_place(sha);
    sanitize_terminal_in_place(by);
    sanitize_terminal_in_place(at);
    sanitize_terminal_in_place(subject);
}

fn clean_rendered_set(r: &mut agent_wire::RenderedSet) {
    let agent_wire::RenderedSet {
        set,
        harness,
        bytes,
    } = r;
    sanitize_terminal_in_place(set);
    sanitize_terminal_in_place(harness);
    assert_clean_scalar(bytes);
}

fn clean_practice_item(item: &mut agent_wire::PracticeItem) {
    let agent_wire::PracticeItem {
        path,
        kind,
        title,
        scopes,
        harnesses,
        priority,
        summary,
        bytes,
        rendered_bytes,
        content,
        blob,
        boundary,
        changed_since_baseline,
        editable,
    } = item;
    sanitize_terminal_in_place(path);
    sanitize_terminal_in_place(kind);
    sanitize_terminal_in_place(title);
    clean_vec_string(scopes);
    clean_vec_string(harnesses);
    assert_clean_scalar(priority);
    sanitize_terminal_in_place(summary);
    assert_clean_scalar(bytes);
    assert_clean_scalar(rendered_bytes);
    sanitize_terminal_in_place(content);
    sanitize_terminal_in_place(blob);
    assert_clean_scalar(boundary);
    assert_clean_scalar(changed_since_baseline);
    assert_clean_scalar(editable);
}

fn clean_changelog_entry(e: &mut agent_wire::ChangelogEntry) {
    let agent_wire::ChangelogEntry {
        heading,
        version,
        date,
        what,
        why,
        hypothesis,
        measure,
        result,
        measure_open,
        body,
    } = e;
    sanitize_terminal_in_place(heading);
    sanitize_terminal_in_place(version);
    sanitize_terminal_in_place(date);
    sanitize_terminal_in_place(what);
    sanitize_terminal_in_place(why);
    sanitize_terminal_in_place(hypothesis);
    sanitize_terminal_in_place(measure);
    sanitize_terminal_in_place(result);
    assert_clean_scalar(measure_open);
    sanitize_terminal_in_place(body);
}

fn clean_practice_baseline(b: &mut agent_wire::PracticeBaseline) {
    let agent_wire::PracticeBaseline {
        tag,
        rev,
        changed_boundary_paths,
    } = b;
    sanitize_terminal_in_place(tag);
    sanitize_terminal_in_place(rev);
    clean_vec_string(changed_boundary_paths);
}

fn clean_proposal_note(n: &mut agent_wire::ProposalNote) {
    let agent_wire::ProposalNote { by, at, kind, text } = n;
    sanitize_terminal_in_place(by);
    sanitize_terminal_in_place(at);
    sanitize_terminal_in_place(kind);
    sanitize_terminal_in_place(text);
}

fn clean_practice_proposal(p: &mut agent_wire::PracticeProposal) {
    let agent_wire::PracticeProposal {
        id,
        status,
        path,
        what,
        why,
        patch,
        base_blob,
        proposed_by,
        created_at,
        loosens_boundary_candidate,
        notes,
        commit,
    } = p;
    assert_clean_scalar(id);
    sanitize_terminal_in_place(status);
    sanitize_terminal_in_place(path);
    sanitize_terminal_in_place(what);
    sanitize_terminal_in_place(why);
    sanitize_terminal_in_place(patch);
    sanitize_terminal_in_place(base_blob);
    sanitize_terminal_in_place(proposed_by);
    sanitize_terminal_in_place(created_at);
    assert_clean_scalar(loosens_boundary_candidate);
    for n in notes {
        clean_proposal_note(n);
    }
    sanitize_terminal_in_place(commit);
}

fn clean_friction_cite(c: &mut agent_wire::FrictionCite) {
    let agent_wire::FrictionCite {
        id,
        item_id,
        host,
        summary,
        status,
        votes,
    } = c;
    assert_clean_scalar(id);
    sanitize_terminal_in_place(item_id);
    sanitize_terminal_in_place(host);
    sanitize_terminal_in_place(summary);
    sanitize_terminal_in_place(status);
    assert_clean_scalar(votes);
}

fn clean_practice_rubbing(r: &mut agent_wire::PracticeRubbing) {
    let agent_wire::PracticeRubbing { path, open, items } = r;
    sanitize_terminal_in_place(path);
    assert_clean_scalar(open);
    for item in items {
        clean_friction_cite(item);
    }
}

fn clean_practice_view(p: &mut agent_wire::PracticeView) {
    let agent_wire::PracticeView {
        store_id,
        head,
        proposals_seq,
        published_ver,
        published_rev,
        unpublished,
        editable,
        budget_bytes,
        rendered,
        items,
        changelog,
        baseline,
        proposals,
        rubbing,
    } = p;
    sanitize_terminal_in_place(store_id);
    sanitize_terminal_in_place(head);
    assert_clean_scalar(proposals_seq);
    assert_clean_scalar(published_ver);
    sanitize_terminal_in_place(published_rev);
    for c in unpublished {
        clean_store_commit(c);
    }
    assert_clean_scalar(editable);
    assert_clean_scalar(budget_bytes);
    for r in rendered {
        clean_rendered_set(r);
    }
    for item in items {
        clean_practice_item(item);
    }
    for e in changelog {
        clean_changelog_entry(e);
    }
    clean_practice_baseline(baseline);
    for prop in proposals {
        clean_practice_proposal(prop);
    }
    for rub in rubbing {
        clean_practice_rubbing(rub);
    }
}

fn clean_agent_row(a: &mut agent_wire::AgentRow) {
    let agent_wire::AgentRow {
        name,
        parent,
        backend,
        model,
        session,
        namespace,
        status,
        end_reason,
        detail,
        event,
        tool,
        tool_input,
        since,
        status_at,
        created_at,
        ended_at,
        held,
        session_id,
        transcript,
        harness,
        transcript_size,
        transcript_mtime,
        cwd,
        flags,
        live,
        attached,
        resumable,
        adopted,
        restart_state,
        restart_gen,
        restart_error,
        practice_ver,
        practice_stale,
    } = a;
    sanitize_terminal_in_place(name);
    sanitize_terminal_in_place(parent);
    sanitize_terminal_in_place(backend);
    sanitize_terminal_in_place(model);
    sanitize_terminal_in_place(session);
    sanitize_terminal_in_place(namespace);
    sanitize_terminal_in_place(status);
    sanitize_terminal_in_place(end_reason);
    sanitize_terminal_in_place(detail);
    sanitize_terminal_in_place(event);
    sanitize_terminal_in_place(tool);
    clean_tool_input_in_place(tool_input);
    sanitize_terminal_in_place(since);
    sanitize_terminal_in_place(status_at);
    sanitize_terminal_in_place(created_at);
    sanitize_terminal_in_place(ended_at);
    assert_clean_scalar(held);
    sanitize_terminal_in_place(session_id);
    sanitize_terminal_in_place(transcript);
    sanitize_terminal_in_place(harness);
    assert_clean_scalar(transcript_size);
    sanitize_terminal_in_place(transcript_mtime);
    sanitize_terminal_in_place(cwd);
    clean_vec_string(flags);
    assert_clean_scalar(live);
    assert_clean_scalar(attached);
    assert_clean_scalar(resumable);
    assert_clean_scalar(adopted);
    sanitize_terminal_in_place(restart_state);
    assert_clean_scalar(restart_gen);
    sanitize_terminal_in_place(restart_error);
    assert_clean_scalar(practice_ver);
    assert_clean_scalar(practice_stale);
}

fn clean_spawn_default(d: &mut agent_wire::SpawnDefault) {
    let agent_wire::SpawnDefault { model, effort } = d;
    clean_opt_string(model);
    clean_opt_string(effort);
}

fn clean_roster_pick_default(p: &mut agent_wire::RosterPickDefault) {
    let agent_wire::RosterPickDefault {
        key,
        harness,
        model,
        effort,
        why,
    } = p;
    sanitize_terminal_in_place(key);
    sanitize_terminal_in_place(harness);
    clean_opt_string(model);
    clean_opt_string(effort);
    clean_opt_string(why);
}

fn clean_roster_view_entry(e: &mut agent_wire::RosterViewEntry) {
    let agent_wire::RosterViewEntry {
        key,
        harness,
        model,
        effort,
        available,
        unavailable,
        speed,
        cost,
        tasks,
    } = e;
    sanitize_terminal_in_place(key);
    sanitize_terminal_in_place(harness);
    sanitize_terminal_in_place(model);
    clean_opt_string(effort);
    assert_clean_scalar(available);
    clean_opt_string(unavailable);
    clean_opt_string(speed);
    clean_opt_string(cost);
    clean_vec_string(tasks);
}

fn clean_roster_view(r: &mut agent_wire::RosterView) {
    let agent_wire::RosterView {
        harnesses,
        entries,
        defaults,
        recommended,
    } = r;
    clean_vec_string(harnesses);
    for e in entries {
        clean_roster_view_entry(e);
    }
    clean_btree_keys(defaults, clean_spawn_default);
    if let Some(rec) = recommended {
        clean_roster_pick_default(rec);
    }
}

/// Sanitizes every string, map key, and nested JSON `tool_input` field of a
/// typed [`agent_wire::HostView`] in place without a `serde_json::Value` DOM
/// round-trip. Uses compile-time-exhaustive destructuring (zero `..` wildcards).
pub(crate) fn clean_host_view(v: &mut agent_wire::HostView) {
    let agent_wire::HostView {
        host,
        bus_instance,
        host_ver,
        build,
        build_revision,
        local_changes,
        reachable,
        error,
        slices,
        agents,
        departed_omitted,
        messages,
        sessions,
        sessions_omitted,
        usage_pending,
        friction,
        history,
        data,
        llm_usage,
        practice_ver,
        practice_applied_ver,
        practice_drift,
        practice,
        roster,
    } = v;
    sanitize_terminal_in_place(host);
    sanitize_terminal_in_place(bus_instance);
    assert_clean_scalar(host_ver);
    sanitize_terminal_in_place(build);
    sanitize_terminal_in_place(build_revision);
    assert_clean_scalar(local_changes);
    assert_clean_scalar(reachable);
    sanitize_terminal_in_place(error);
    assert_clean_scalar(slices);
    for a in agents {
        clean_agent_row(a);
    }
    assert_clean_scalar(departed_omitted);
    for m in messages {
        clean_message_line(m);
    }
    for s in sessions {
        clean_session_row(s);
    }
    assert_clean_scalar(sessions_omitted);
    assert_clean_scalar(usage_pending);
    for f in friction {
        clean_friction_row(f);
    }
    for h in history {
        clean_history_row(h);
    }
    clean_data_report(data);
    if let Some(u) = llm_usage {
        clean_llm_usage(u);
    }
    assert_clean_scalar(practice_ver);
    assert_clean_scalar(practice_applied_ver);
    assert_clean_scalar(practice_drift);
    if let Some(p) = practice {
        clean_practice_view(p);
    }
    if let Some(r) = roster {
        clean_roster_view(r);
    }
}

fn clean_fleet_agent(a: &mut agent_wire::FleetAgent) {
    let agent_wire::FleetAgent {
        name,
        session,
        namespace,
        spawned_by,
        backend,
        model,
        effort,
        status,
        end_reason,
        detail,
        event,
        tool,
        tool_input,
        since,
        status_at,
        created_at,
        ended_at,
        held,
        oldest_held,
        session_id,
        session_name,
        transcript,
        harness,
        transcript_size,
        transcript_mtime,
        cwd,
        flags,
        children,
        live,
        attached,
        resumable,
        practice_ver,
        practice_stale,
        cli_version,
        cli_stale,
        adopted,
        restart_state,
        restart_gen,
        restart_error,
    } = a;
    sanitize_terminal_in_place(name);
    sanitize_terminal_in_place(session);
    sanitize_terminal_in_place(namespace);
    sanitize_terminal_in_place(spawned_by);
    sanitize_terminal_in_place(backend);
    sanitize_terminal_in_place(model);
    sanitize_terminal_in_place(effort);
    sanitize_terminal_in_place(status);
    sanitize_terminal_in_place(end_reason);
    sanitize_terminal_in_place(detail);
    sanitize_terminal_in_place(event);
    sanitize_terminal_in_place(tool);
    clean_tool_input_in_place(tool_input);
    assert_clean_scalar(since);
    assert_clean_scalar(status_at);
    assert_clean_scalar(created_at);
    assert_clean_scalar(ended_at);
    assert_clean_scalar(held);
    assert_clean_scalar(oldest_held);
    sanitize_terminal_in_place(session_id);
    sanitize_terminal_in_place(session_name);
    sanitize_terminal_in_place(transcript);
    sanitize_terminal_in_place(harness);
    assert_clean_scalar(transcript_size);
    assert_clean_scalar(transcript_mtime);
    sanitize_terminal_in_place(cwd);
    clean_vec_string(flags);
    for c in children {
        clean_fleet_agent(c);
    }
    assert_clean_scalar(live);
    assert_clean_scalar(attached);
    assert_clean_scalar(resumable);
    assert_clean_scalar(practice_ver);
    assert_clean_scalar(practice_stale);
    sanitize_terminal_in_place(cli_version);
    assert_clean_scalar(cli_stale);
    assert_clean_scalar(adopted);
    sanitize_terminal_in_place(restart_state);
    assert_clean_scalar(restart_gen);
    sanitize_terminal_in_place(restart_error);
}

fn clean_focus_event(f: &mut agent_wire::FocusEvent) {
    let agent_wire::FocusEvent {
        host,
        agent,
        session,
        at,
        by,
    } = f;
    sanitize_terminal_in_place(host);
    sanitize_terminal_in_place(agent);
    sanitize_terminal_in_place(session);
    assert_clean_scalar(at);
    sanitize_terminal_in_place(by);
}

fn clean_client_focus(cf: &mut agent_wire::ClientFocus) {
    let agent_wire::ClientFocus {
        host,
        target_host,
        client,
        ns,
        terminal,
        session,
        agent,
        for_bot,
        at,
        cleared,
    } = cf;
    sanitize_terminal_in_place(host);
    sanitize_terminal_in_place(target_host);
    sanitize_terminal_in_place(client);
    sanitize_terminal_in_place(ns);
    sanitize_terminal_in_place(terminal);
    sanitize_terminal_in_place(session);
    clean_opt_string(agent);
    clean_opt_string(for_bot);
    assert_clean_scalar(at);
    assert_clean_scalar(cleared);
}

fn clean_fleet_job(j: &mut agent_wire::FleetJob) {
    let agent_wire::FleetJob {
        id,
        script,
        by,
        started_at,
        unit,
        memory_max,
    } = j;
    assert_clean_scalar(id);
    sanitize_terminal_in_place(script);
    sanitize_terminal_in_place(by);
    assert_clean_scalar(started_at);
    sanitize_terminal_in_place(unit);
    sanitize_terminal_in_place(memory_max);
}

fn clean_fleet_handoff(h: &mut agent_wire::FleetHandoff) {
    let agent_wire::FleetHandoff {
        agent,
        path,
        doc_at,
        commit_at,
        error,
    } = h;
    sanitize_terminal_in_place(agent);
    sanitize_terminal_in_place(path);
    assert_clean_scalar(doc_at);
    assert_clean_scalar(commit_at);
    sanitize_terminal_in_place(error);
}

fn clean_fleet_friction(f: &mut agent_wire::FleetFriction) {
    let agent_wire::FleetFriction { open, by_kind } = f;
    assert_clean_scalar(open);
    clean_btree_keys(by_kind, |v| assert_clean_scalar(v));
}

fn clean_fleet_finding(f: &mut agent_wire::FleetFinding) {
    let agent_wire::FleetFinding {
        id,
        project,
        kind,
        summary,
        owner,
    } = f;
    assert_clean_scalar(id);
    sanitize_terminal_in_place(project);
    sanitize_terminal_in_place(kind);
    sanitize_terminal_in_place(summary);
    sanitize_terminal_in_place(owner);
}

fn clean_fleet_long_session(ls: &mut agent_wire::FleetLongSession) {
    let agent_wire::FleetLongSession {
        agent,
        session_id,
        backend,
        started_at,
        compactions,
    } = ls;
    sanitize_terminal_in_place(agent);
    sanitize_terminal_in_place(session_id);
    sanitize_terminal_in_place(backend);
    assert_clean_scalar(started_at);
    assert_clean_scalar(compactions);
}

fn clean_fleet_report(r: &mut agent_wire::FleetReport) {
    let agent_wire::FleetReport {
        agents_by_status,
        agents_by_backend,
        sessions_7d_by_harness,
        messages_per_day_7d,
        friction_open_by_kind,
        friction_resolved_by_kind,
        long_sessions,
    } = r;
    clean_btree_keys(agents_by_status, |v| assert_clean_scalar(v));
    clean_btree_keys(agents_by_backend, |v| assert_clean_scalar(v));
    clean_btree_keys(sessions_7d_by_harness, |v| assert_clean_scalar(v));
    clean_btree_keys(messages_per_day_7d, |v| assert_clean_scalar(v));
    clean_btree_keys(friction_open_by_kind, |v| assert_clean_scalar(v));
    clean_btree_keys(friction_resolved_by_kind, |v| assert_clean_scalar(v));
    for ls in long_sessions {
        clean_fleet_long_session(ls);
    }
}

/// Sanitizes every string, map key, nested child agent, and JSON `tool_input`
/// field of a typed [`FleetHost`] in place without a `serde_json::Value` DOM
/// round-trip. Uses compile-time-exhaustive destructuring (zero `..` wildcards).
pub(crate) fn clean_fleet_host(h: &mut FleetHost) {
    let FleetHost {
        host,
        bus_instance,
        host_ver,
        build,
        build_revision,
        local_changes,
        reachable,
        error,
        slices,
        agents,
        departed_omitted,
        focus,
        client_focus,
        jobs,
        handoffs,
        friction,
        friction_rows,
        report,
        findings,
        practice_ver,
        practice_applied_ver,
        practice_drift,
        messages,
        sessions,
        sessions_omitted,
        usage_pending,
        history,
        data,
        llm_usage,
        outbox,
    } = h;
    sanitize_terminal_in_place(host);
    sanitize_terminal_in_place(bus_instance);
    assert_clean_scalar(host_ver);
    sanitize_terminal_in_place(build);
    sanitize_terminal_in_place(build_revision);
    assert_clean_scalar(local_changes);
    assert_clean_scalar(reachable);
    sanitize_terminal_in_place(error);
    assert_clean_scalar(slices);
    for a in agents {
        clean_fleet_agent(a);
    }
    assert_clean_scalar(departed_omitted);
    if let Some(f) = focus {
        clean_focus_event(f);
    }
    for cf in client_focus {
        clean_client_focus(cf);
    }
    for j in jobs {
        clean_fleet_job(j);
    }
    for ho in handoffs {
        clean_fleet_handoff(ho);
    }
    if let Some(fr) = friction {
        clean_fleet_friction(fr);
    }
    for fr in friction_rows {
        clean_friction_row(fr);
    }
    if let Some(r) = report {
        clean_fleet_report(r);
    }
    for fi in findings {
        clean_fleet_finding(fi);
    }
    assert_clean_scalar(practice_ver);
    assert_clean_scalar(practice_applied_ver);
    assert_clean_scalar(practice_drift);
    for m in messages {
        clean_message_line(m);
    }
    for s in sessions {
        clean_session_row(s);
    }
    assert_clean_scalar(sessions_omitted);
    assert_clean_scalar(usage_pending);
    for row in history {
        clean_history_row(row);
    }
    if let Some(d) = data {
        clean_data_report(d);
    }
    if let Some(u) = llm_usage {
        clean_llm_usage(u);
    }
    if let Some(agent_wire::FleetOutbox { waiting, refused }) = outbox {
        assert_clean_scalar(waiting);
        assert_clean_scalar(refused);
    }
}

fn clean_agent_info(a: &mut AgentInfo) {
    a.name = clean(&a.name);
    a.namespace = clean(&a.namespace);
    a.session = clean(&a.session);
    a.backend = clean(&a.backend);
    a.model = clean(&a.model);
    a.spawned_by = clean(&a.spawned_by);
    a.status = clean(&a.status);
    a.end_reason = clean(&a.end_reason);
    a.detail = clean(&a.detail);
    a.session_id = clean(&a.session_id);
    a.cwd = clean(&a.cwd);
    a.cli_version = clean(&a.cli_version);
}

fn clean_transcript_session(s: &mut TranscriptSession) {
    s.session_id = clean(&s.session_id);
    s.harness = clean(&s.harness);
    s.project = clean(&s.project);
    s.title = clean(&s.title);
    s.agent_name = clean(&s.agent_name);
    s.model = clean(&s.model);
    s.version = clean(&s.version);
    s.git_branch = clean(&s.git_branch);
    s.status = clean(&s.status);
    s.end_reason = clean(&s.end_reason);
    s.continued_in = clean(&s.continued_in);
    if let Some(p) = &mut s.parent_session {
        p.session_id = clean(&p.session_id);
        p.tool_id = clean(&p.tool_id);
    }
}

fn clean_transcript_response(resp: &mut TranscriptResponse) {
    resp.agent = clean(&resp.agent);
    resp.session_token = clean(&resp.session_token);
    clean_transcript_session(&mut resp.session);
    for ev in &mut resp.events {
        clean_json(ev);
    }
}

/// Sanitizes every string field in a [`TranscriptStreamFrame`] received from
/// `stream.sock` `transcript/<agent>` (stripping terminal escapes and control
/// characters, matching [`RpcClient::transcript`]).
pub fn clean_transcript_stream_frame(frame: &mut TranscriptStreamFrame) {
    match frame {
        TranscriptStreamFrame::Session(s) => {
            clean_transcript_session(&mut s.session);
            s.session_token = clean(&s.session_token);
        }
        TranscriptStreamFrame::Event(map) => clean_json_map(map, false),
        TranscriptStreamFrame::SessionChanged(sc) => {
            clean_transcript_session(&mut sc.session);
            sc.session_token = clean(&sc.session_token);
        }
        TranscriptStreamFrame::End(end) => {
            end.reason = clean(&end.reason);
        }
        TranscriptStreamFrame::Error(err) => {
            err.code = clean(&err.code);
            err.message = clean(&err.message);
        }
    }
}

fn liveliness_reply_error(key: &str, raw_msg: &str, partial_keys: Vec<String>) -> anyhow::Error {
    let detail = clean(raw_msg);
    if detail.eq_ignore_ascii_case("timeout") {
        return AliveTimeoutError {
            key: key.to_string(),
            detail,
            partial_keys,
        }
        .into();
    }
    let detail = if detail.is_empty() {
        "error".to_string()
    } else {
        detail
    };
    anyhow::anyhow!("asking for liveliness on {key}: {detail}")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn agent_info_namespace_serde_and_sanitization() {
        let empty = AgentInfo {
            name: "w".into(),
            ..Default::default()
        };
        let j: serde_json::Value = serde_json::to_value(&empty).unwrap();
        assert!(
            j.get("namespace").is_none(),
            "empty namespace must be omitted: {j}"
        );

        let from_old: AgentInfo =
            serde_json::from_str(r#"{"name":"w","namespace":null,"session":"s"}"#).unwrap();
        assert_eq!(from_old.namespace, "");

        let mut dirty = AgentInfo {
            name: "w".into(),
            namespace: "agents\x1b[31m\x07".into(),
            session: "agent-w\r\x07".into(),
            ..Default::default()
        };
        clean_agent_info(&mut dirty);
        assert_eq!(dirty.namespace, "agents[31m");
        assert_eq!(dirty.session, "agent-w");
    }

    #[test]
    fn unanswered_for_own_host_adds_bus_status_and_identity_hint() {
        // Exact match, case mismatch, and config-vs-identity mismatch all hint.
        for (target, own_host, own_caller) in [
            ("laptop", "laptop", "laptop"),
            ("Laptop", "laptop", "laptop"),
            ("cfg-name", "cfg-name", "id-name"),
            ("id-name", "cfg-name", "id-name"),
        ] {
            let err = GetError::Unanswered.into_error(
                target,
                "status",
                Duration::from_secs(1),
                own_host,
                own_caller,
            );
            assert!(
                is_no_responders(&err),
                "must remain NoRespondersError: {err}"
            );
            let msg = err.to_string();
            assert!(
                msg.contains("agent bus status") && msg.contains(&quote(own_caller)),
                "expected bus status + identity hint for target={target:?}: {msg}"
            );
            assert_eq!(format!("{err:#}"), msg);
        }

        // Remote host gets no own-host hint.
        let remote = GetError::Unanswered.into_error(
            "phone",
            "status",
            Duration::from_secs(1),
            "laptop",
            "laptop",
        );
        assert!(is_no_responders(&remote));
        assert!(
            !remote.to_string().contains("agent bus status"),
            "remote host should not get own-host hint: {remote}"
        );
    }

    #[test]
    fn liveliness_reply_error_preserves_partial_keys_on_timeout() {
        let partial = vec!["rmux/hub/alive".to_string(), "rmux/leaf/alive".to_string()];
        let err = liveliness_reply_error("rmux/*/alive", "Timeout", partial.clone());
        let timeout = err
            .downcast_ref::<AliveTimeoutError>()
            .expect("timeout reply must produce AliveTimeoutError");
        assert_eq!(timeout.key, "rmux/*/alive");
        assert_eq!(timeout.detail, "Timeout");
        assert_eq!(timeout.partial_keys, partial);
        assert_eq!(
            format!("{err:#}"),
            "asking for liveliness on rmux/*/alive: Timeout"
        );

        let non_timeout = liveliness_reply_error("rmux/*/alive", "router closed", vec![]);
        assert!(non_timeout.downcast_ref::<AliveTimeoutError>().is_none());
        assert_eq!(
            format!("{non_timeout:#}"),
            "asking for liveliness on rmux/*/alive: router closed"
        );

        let empty = liveliness_reply_error("rmux/*/alive", "", vec![]);
        assert!(empty.downcast_ref::<AliveTimeoutError>().is_none());
        assert_eq!(
            format!("{empty:#}"),
            "asking for liveliness on rmux/*/alive: error"
        );
    }

    #[test]
    fn restart_rpc_timeout_aligns_with_server_bounds() {
        let detach = RestartRequest {
            detach: true,
            ..Default::default()
        };
        assert_eq!(restart_rpc_timeout(&detach), DEFAULT_RPC_TIMEOUT);

        let cancel = RestartRequest {
            cancel: true,
            ..Default::default()
        };
        assert_eq!(restart_rpc_timeout(&cancel), DEFAULT_RPC_TIMEOUT);

        // Synchronous default covers turn wait + /exit + PID reap + spawn + margin.
        let sync_default = RestartRequest::default();
        assert_eq!(
            restart_rpc_timeout(&sync_default),
            DEFAULT_RESTART_TIMEOUT
                + RESTART_EXIT_WAIT_TIMEOUT
                + RESTART_PID_REAP_TIMEOUT
                + SPAWN_TIMEOUT
                + Duration::from_secs(15)
        );

        // Synchronous --with-handoff covers both turn wait and handoff wait.
        let sync_handoff = RestartRequest {
            with_handoff: true,
            ..Default::default()
        };
        assert_eq!(
            restart_rpc_timeout(&sync_handoff),
            DEFAULT_RESTART_TIMEOUT * 2
                + RESTART_EXIT_WAIT_TIMEOUT
                + RESTART_PID_REAP_TIMEOUT
                + SPAWN_TIMEOUT
                + Duration::from_secs(15)
        );

        // Bulk detach_if_busy still budgets turn wait in case a turn starts
        // right after the controller's initial busy check, while `--now` skips
        // turn wait.
        let bulk = RestartRequest {
            detach_if_busy: true,
            ..Default::default()
        };
        assert_eq!(
            restart_rpc_timeout(&bulk),
            DEFAULT_RESTART_TIMEOUT
                + RESTART_EXIT_WAIT_TIMEOUT
                + RESTART_PID_REAP_TIMEOUT
                + SPAWN_TIMEOUT
                + Duration::from_secs(15)
        );

        let now_req = RestartRequest {
            now: true,
            ..Default::default()
        };
        assert_eq!(
            restart_rpc_timeout(&now_req),
            RESTART_EXIT_WAIT_TIMEOUT
                + RESTART_PID_REAP_TIMEOUT
                + SPAWN_TIMEOUT
                + Duration::from_secs(15)
        );

        // Short explicit --timeout still includes exit + reap + spawn.
        let short = RestartRequest {
            timeout_ms: 5_000,
            ..Default::default()
        };
        assert_eq!(
            restart_rpc_timeout(&short),
            Duration::from_secs(5)
                + Duration::from_secs(5)
                + RESTART_PID_REAP_TIMEOUT
                + SPAWN_TIMEOUT
                + Duration::from_secs(15)
        );
    }

    #[test]
    fn clean_json_mutates_in_place_and_preserves_clean_allocations() {
        let mut clean_doc = serde_json::json!({
            "host": "workstation",
            "lines": ["hello\n\tworld", "unicode • → …"],
            "nested": {"ok": "plain"}
        });
        let host_ptr = clean_doc["host"].as_str().unwrap().as_ptr();
        let line0_ptr = clean_doc["lines"][0].as_str().unwrap().as_ptr();
        let nested_ptr = clean_doc["nested"]["ok"].as_str().unwrap().as_ptr();

        clean_json(&mut clean_doc);

        assert_eq!(clean_doc["host"].as_str().unwrap().as_ptr(), host_ptr);
        assert_eq!(clean_doc["lines"][0].as_str().unwrap().as_ptr(), line0_ptr);
        assert_eq!(
            clean_doc["nested"]["ok"].as_str().unwrap().as_ptr(),
            nested_ptr
        );
        assert_eq!(clean_doc["lines"][0], "hello\n\tworld");

        // Dirty keys and values (C0 except \n/\t, DEL, C1) are stripped cleanly.
        let mut dirty_doc = serde_json::json!({
            "k\x1b[31m": "v\x07\r\x7f\u{0085}\n\tok",
            "arr": [{"sub\u{009b}key": "a\x00b"}]
        });
        clean_json(&mut dirty_doc);
        assert_eq!(dirty_doc["k[31m"], "v\n\tok");
        assert!(dirty_doc.get("k\x1b[31m").is_none());
        assert_eq!(dirty_doc["arr"][0]["subkey"], "ab");
    }

    #[test]
    fn clean_json_with_tool_inputs_single_pass_handles_adversarial_inputs() {
        let mut doc = serde_json::json!({
            "agents": [{
                "name": "worker\x07",
                "tool_input": r#"{"command":"echo \u001b]52;c;pwn\u0007ok","k\u001b":"v\u009b"}"#,
                "children": [{
                    "name": "child",
                    "tool_input": r#"{"path":"/tmp/\u001b[31mfile"}"#
                }]
            }],
            // Dirty key that normalizes to "tool_input" must still run JSON tool_input cleaning.
            "smuggled": {
                "tool_input\x1b": r#"{"command":"run \u001b]52;c;evil\u0007"}"#
            },
            // Non-string tool_input (object/null) and non-JSON string tool_input.
            "structured": {
                "tool_input": {"cmd": "ls\x1b[2J"}
            },
            "plain": {
                "tool_input": "raw\x07text\n\tok"
            },
            "truncated": {
                "tool_input": "{\"command\":\"echo hi\x1b[31m… [truncated]"
            },
            "empty": {
                "tool_input": ""
            },
            "null_case": {
                "tool_input": null
            }
        });

        clean_json_with_tool_inputs(&mut doc);

        assert_eq!(doc["agents"][0]["name"], "worker");
        let ti: serde_json::Value =
            serde_json::from_str(doc["agents"][0]["tool_input"].as_str().unwrap()).unwrap();
        assert_eq!(ti["command"], "echo ]52;c;pwnok");
        assert_eq!(ti["k"], "v");

        let child_ti: serde_json::Value = serde_json::from_str(
            doc["agents"][0]["children"][0]["tool_input"]
                .as_str()
                .unwrap(),
        )
        .unwrap();
        assert_eq!(child_ti["path"], "/tmp/[31mfile");

        let smuggled_ti: serde_json::Value =
            serde_json::from_str(doc["smuggled"]["tool_input"].as_str().unwrap()).unwrap();
        assert_eq!(smuggled_ti["command"], "run ]52;c;evil");

        assert_eq!(doc["structured"]["tool_input"]["cmd"], "ls[2J");
        // Non-JSON plain text and `… [truncated]` >4 KiB previews stay intact after control stripping.
        assert_eq!(doc["plain"]["tool_input"], "rawtext\n\tok");
        assert_eq!(
            doc["truncated"]["tool_input"],
            "{\"command\":\"echo hi[31m… [truncated]"
        );
        assert_eq!(doc["empty"]["tool_input"], "");
        assert!(doc["null_case"]["tool_input"].is_null());

        // Single-line sanitization delegates to agent-wire::text.
        assert_eq!(
            clean_single_line("flag\n\t\x1b\u{034F}\u{202E}ok"),
            "flagok"
        );
    }

    #[test]
    fn clean_tool_input_fails_closed_on_serde_vs_gojson_differentials() {
        let deep_150 = format!(
            r#"{{"command":"\u001b]52;c;cHdu\u0007","z":{}{}}}"#,
            "[".repeat(150),
            "]".repeat(150),
        );
        let deep_505 = format!(
            r#"{{"command":"\u001b]52;c;cHdu\u0007","z":{}{}}}"#,
            "[".repeat(505),
            "]".repeat(505),
        );
        let attacks = [
            // 1. Lone surrogate paired with OSC 52 escape
            r#"{"command":"\u001b]52;c;cHdu\u0007 \ud800"}"#.to_string(),
            // 2. Out-of-range float literal rejected by serde_json, accepted by gojson
            r#"{"command":"\u001b[2J","n":1e999}"#.to_string(),
            // 3. Nesting > serde_json recursion limit (128) and > gojson decode limit (500)
            deep_150,
            deep_505,
            // 4. C1 CSI in key + value paired with lone low surrogate
            r#"{"k\u009b":"\u009b31m\udfff"}"#.to_string(),
        ];
        for raw in attacks {
            let mut direct = raw.clone();
            clean_tool_input_in_place(&mut direct);
            assert_eq!(direct, "", "expected fail-closed clear for {raw:?}");

            let mut doc = serde_json::json!({ "tool_input": raw });
            clean_json_with_tool_inputs(&mut doc);
            assert_eq!(
                doc["tool_input"], "",
                "clean_json_with_tool_inputs must fail closed"
            );
        }
    }

    #[test]
    fn clean_host_view_and_fleet_host_match_dom_on_hostile_payloads() {
        let dirty = |label: &str| format!("{label}\x00\x07\x1b[31m\r\x7f\u{0085}\u{009b}\n\tok");
        let osc52_tool =
            r#"{"command":"echo \u001b]52;c;cHdu\u0007ok","k\u001b":"v\u009b"}"#.to_string();
        let truncated_tool = "{\"command\":\"echo hi\x1b[31m… [truncated]".to_string();
        let h1_attacks = [
            // 1. Lone surrogate paired with OSC 52 escape
            r#"{"command":"\u001b]52;c;cHdu\u0007 \ud800"}"#.to_string(),
            // 2. Out-of-range float literal rejected by serde_json, accepted by gojson
            r#"{"command":"\u001b[2J","n":1e999}"#.to_string(),
            // 3. Nesting > serde_json recursion limit (128)
            format!(
                r#"{{"command":"\u001b]52;c;cHdu\u0007","z":{}{}}}"#,
                "[".repeat(150),
                "]".repeat(150),
            ),
            // 4. C1 CSI in key + value paired with lone low surrogate
            r#"{"k\u009b":"\u009b31m\udfff"}"#.to_string(),
        ];

        let mut by_model = std::collections::BTreeMap::new();
        by_model.insert(
            dirty("claude-opus"),
            agent_wire::Tokens {
                input: 100,
                output: 50,
                cache_read: 200,
                cache_creation: 10,
                calls: 3,
            },
        );
        let mut tables = std::collections::BTreeMap::new();
        tables.insert(dirty("agents_tbl"), 42);
        let mut transcripts = std::collections::BTreeMap::new();
        transcripts.insert(
            dirty("claude_tx"),
            agent_wire::Footprint {
                count: 5,
                bytes: 9999,
            },
        );
        let mut llm_errors = std::collections::BTreeMap::new();
        llm_errors.insert(dirty("provider_k"), dirty("err_val"));

        let dirty_data = agent_wire::DataReport {
            dir: dirty("/dir"),
            db_bytes: 1024,
            logs_bytes: 2048,
            departed_logs_bytes: 512,
            departed_logs: 2,
            tables,
            transcripts,
            backups: vec![agent_wire::Backup {
                path: dirty("/bak.db"),
                bytes: 512,
                at: dirty("2026-12-01T00:00:00Z"),
            }],
            untracked: 1,
        };
        let dirty_llm = agent_wire::LlmUsage {
            path: dirty("/snap.json"),
            error: dirty("partial"),
            captured_at: dirty("2026-12-01T12:00:00Z"),
            claude: Some(agent_wire::ClaudeLimits {
                plan: dirty("max"),
                session: agent_wire::Limit {
                    pct: 40,
                    reset_at: dirty("2026-12-01T15:00:00Z"),
                },
                week_all: agent_wire::Limit {
                    pct: 50,
                    reset_at: dirty("2026-12-07T00:00:00Z"),
                },
                week_model: agent_wire::Limit {
                    pct: 30,
                    reset_at: dirty("2026-12-07T00:00:00Z"),
                },
                model_name: dirty("opus"),
                extra_usage: Some(agent_wire::ExtraUsage {
                    enabled: true,
                    disabled_reason: dirty("none"),
                    used_dollars: 1.5,
                    limit_dollars: 50.0,
                    pct: 3,
                }),
            }),
            glm: Some(agent_wire::QuotaBars {
                plan: dirty("glm-pro"),
                bars: vec![agent_wire::QuotaBar {
                    label: dirty("5h"),
                    pct: 10,
                    reset_at: dirty("2026-12-01T16:00:00Z"),
                    used: 10,
                    limit: 100,
                }],
            }),
            kimi: Some(agent_wire::QuotaBars {
                plan: dirty("kimi-plan"),
                bars: vec![agent_wire::QuotaBar {
                    label: dirty("day"),
                    pct: 20,
                    reset_at: dirty("2026-12-02T00:00:00Z"),
                    used: 20,
                    limit: 100,
                }],
            }),
            agy: Some(agent_wire::QuotaBars {
                plan: dirty("agy-pro"),
                bars: vec![agent_wire::QuotaBar {
                    label: dirty("quota"),
                    pct: 30,
                    reset_at: dirty("2026-12-02T00:00:00Z"),
                    used: 30,
                    limit: 100,
                }],
            }),
            openrouter: Some(agent_wire::MoneyUsage {
                label: dirty("or-key"),
                used: 2.25,
                limit: 25.0,
                remaining: 22.75,
                currency: dirty("USD"),
            }),
            errors: llm_errors,
        };
        let dirty_messages = vec![agent_wire::MessageLine {
            r#type: dirty("message"),
            id: 7,
            msg: dirty("host:1"),
            origin: dirty("host"),
            from: dirty("lead@host"),
            to: dirty("worker@host"),
            at: agent_wire::Time::date_utc(2026, 12, 1, 12, 0, 0, 0),
            state: dirty("delivered"),
            via: dirty("local"),
            preview: dirty("hello preview"),
        }];
        let dirty_sessions = vec![agent_wire::SessionRow {
            session_id: dirty("sess-1"),
            harness: dirty("claude"),
            path: dirty("/tx.jsonl"),
            size: 1234,
            mtime: dirty("2026-12-01T12:00:00Z"),
            cwd: dirty("/proj"),
            project: dirty("proj"),
            title: dirty("title"),
            model: dirty("opus"),
            git_branch: dirty("main"),
            agent: dirty("worker"),
            parent_session: dirty("parent-sess"),
            status: dirty("idle"),
            end_reason: dirty("done"),
            state: agent_wire::SessionState::Running,
            stale: false,
            untracked: false,
            usage: Some(agent_wire::Usage {
                tokens: agent_wire::Tokens {
                    input: 10,
                    output: 20,
                    cache_read: 30,
                    cache_creation: 40,
                    calls: 2,
                },
                context_tokens: 500,
                compactions: 1,
                by_model,
            }),
            usage_with_subagents: Some(agent_wire::Tokens {
                input: 15,
                output: 25,
                cache_read: 35,
                cache_creation: 45,
                calls: 3,
            }),
        }];
        let dirty_friction = vec![agent_wire::FrictionRow {
            id: 9,
            item_id: dirty("hub-t9"),
            kind: dirty("bug"),
            status: dirty("open"),
            summary: dirty("sum"),
            detail: dirty("det"),
            filed_by: dirty("worker@host"),
            created_at: dirty("2026-12-01T12:00:00Z"),
            votes: 2,
            links: vec![dirty("1@peer")],
            resolution: dirty("fixed"),
            practice_path: dirty("rules/AGENTS.md"),
        }];
        let dirty_history = vec![agent_wire::HistoryRow {
            at: dirty("2026-12-01T12:00:00Z"),
            agent: dirty("worker"),
            args: vec![dirty("agent"), dirty("status")],
            exit_code: 0,
            duration_ms: 15,
            error: dirty("warn"),
        }];

        // 1. Hostile HostView covering every field including PracticeView + all tool_input cases.
        let mut hv_agents = Vec::new();
        for (idx, ti) in [
            osc52_tool.clone(),
            truncated_tool.clone(),
            h1_attacks[0].clone(),
            h1_attacks[1].clone(),
            h1_attacks[2].clone(),
            h1_attacks[3].clone(),
        ]
        .into_iter()
        .enumerate()
        {
            hv_agents.push(agent_wire::AgentRow {
                name: dirty(&format!("w{idx}")),
                parent: dirty("lead"),
                backend: dirty("claude"),
                model: dirty("opus"),
                session: dirty("agent-w"),
                namespace: dirty("agents"),
                status: dirty("waiting"),
                end_reason: dirty("none"),
                detail: dirty("prompt"),
                event: dirty("PermissionRequest"),
                tool: dirty("Bash"),
                tool_input: ti,
                since: dirty("2026-12-01T12:00:00Z"),
                status_at: dirty("2026-12-01T12:00:01Z"),
                created_at: dirty("2026-12-01T11:00:00Z"),
                ended_at: dirty("2026-12-01T13:00:00Z"),
                held: 1,
                session_id: dirty("sid"),
                transcript: dirty("/t.jsonl"),
                harness: dirty("claude"),
                transcript_size: 4096,
                transcript_mtime: dirty("2026-12-01T12:00:02Z"),
                cwd: dirty("/cwd"),
                flags: vec![dirty("flag-a"), dirty("flag-b")],
                live: true,
                attached: Some(true),
                resumable: true,
                adopted: false,
                restart_state: dirty("restarted"),
                restart_gen: 1,
                restart_error: dirty("err"),
                practice_ver: 8,
                practice_stale: false,
            });
        }
        let hostile_hv = agent_wire::HostView {
            host: dirty("peer"),
            bus_instance: dirty("inst-1"),
            host_ver: 99,
            build: dirty("v0.2"),
            build_revision: dirty("deadbeef"),
            local_changes: false,
            reachable: true,
            error: dirty("none"),
            slices: agent_wire::Slice::HOST_ALL.to_vec(),
            agents: hv_agents,
            departed_omitted: 0,
            messages: dirty_messages.clone(),
            sessions: dirty_sessions.clone(),
            sessions_omitted: 0,
            usage_pending: 0,
            friction: dirty_friction.clone(),
            history: dirty_history.clone(),
            data: dirty_data.clone(),
            llm_usage: Some(dirty_llm.clone()),
            practice_ver: 8,
            practice_applied_ver: 8,
            practice_drift: false,
            practice: Some(agent_wire::PracticeView {
                store_id: dirty("store"),
                head: dirty("abc123"),
                proposals_seq: 3,
                published_ver: 8,
                published_rev: dirty("def456"),
                unpublished: vec![agent_wire::StoreCommit {
                    sha: dirty("sha1"),
                    by: dirty("dev"),
                    at: dirty("2026-12-01T00:00:00Z"),
                    subject: dirty("subj"),
                }],
                editable: true,
                budget_bytes: 16384,
                rendered: vec![agent_wire::RenderedSet {
                    set: dirty("global"),
                    harness: dirty("claude"),
                    bytes: 4096,
                }],
                items: vec![agent_wire::PracticeItem {
                    path: dirty("rules/a.md"),
                    kind: dirty("rule"),
                    title: dirty("Rule A"),
                    scopes: vec![dirty("global")],
                    harnesses: vec![dirty("claude")],
                    priority: 10,
                    summary: dirty("sum"),
                    bytes: 100,
                    rendered_bytes: 100,
                    content: dirty("# body"),
                    blob: dirty("blob1"),
                    boundary: false,
                    changed_since_baseline: false,
                    editable: true,
                }],
                changelog: vec![agent_wire::ChangelogEntry {
                    heading: dirty("v8"),
                    version: dirty("v8"),
                    date: dirty("2026-12-09"),
                    what: dirty("what"),
                    why: dirty("why"),
                    hypothesis: dirty("hyp"),
                    measure: dirty("meas"),
                    result: dirty("res"),
                    measure_open: false,
                    body: dirty("body"),
                }],
                baseline: agent_wire::PracticeBaseline {
                    tag: dirty("baseline"),
                    rev: dirty("rev0"),
                    changed_boundary_paths: vec![dirty("rules/30.md")],
                },
                proposals: vec![agent_wire::PracticeProposal {
                    id: 1,
                    status: dirty("open"),
                    path: dirty("rules/a.md"),
                    what: dirty("what"),
                    why: dirty("why"),
                    patch: dirty("+line"),
                    base_blob: dirty("b0"),
                    proposed_by: dirty("agent@host"),
                    created_at: dirty("2026-12-01T00:00:00Z"),
                    loosens_boundary_candidate: false,
                    notes: vec![agent_wire::ProposalNote {
                        by: dirty("lead"),
                        at: dirty("2026-12-01T01:00:00Z"),
                        kind: dirty("comment"),
                        text: dirty("looks good"),
                    }],
                    commit: dirty("c1"),
                }],
                rubbing: vec![agent_wire::PracticeRubbing {
                    path: dirty("rules/a.md"),
                    open: 1,
                    items: vec![agent_wire::FrictionCite {
                        id: 4,
                        item_id: dirty("hub-t4"),
                        host: dirty("peer"),
                        summary: dirty("cite"),
                        status: dirty("open"),
                        votes: 2,
                    }],
                }],
            }),
            roster: Some(agent_wire::RosterView {
                harnesses: vec![dirty("claude"), dirty("agy")],
                entries: vec![agent_wire::RosterViewEntry {
                    key: dirty("claude/opus@high"),
                    harness: dirty("claude"),
                    model: dirty("opus"),
                    effort: Some(dirty("high")),
                    available: false,
                    unavailable: Some(dirty("quota exhausted")),
                    speed: Some(dirty("medium")),
                    cost: Some(dirty("high")),
                    tasks: vec![dirty("edit"), dirty("review")],
                }],
                defaults: std::collections::BTreeMap::from([(
                    dirty("claude"),
                    agent_wire::SpawnDefault {
                        model: Some(dirty("opus")),
                        effort: Some(dirty("high")),
                    },
                )]),
                recommended: Some(agent_wire::RosterPickDefault {
                    key: dirty("claude/opus@high"),
                    harness: dirty("claude"),
                    model: Some(dirty("opus")),
                    effort: Some(dirty("high")),
                    why: Some(dirty("tasks include edit")),
                }),
            }),
        };

        let hv_json = serde_json::to_string(&hostile_hv).unwrap();
        let dom_hv: agent_wire::HostView = {
            let mut raw: serde_json::Value = serde_json::from_str(&hv_json).unwrap();
            clean_json_with_tool_inputs(&mut raw);
            serde_json::from_value(raw).unwrap()
        };
        let mut typed_hv: agent_wire::HostView = serde_json::from_str(&hv_json).unwrap();
        clean_host_view(&mut typed_hv);

        assert_eq!(
            typed_hv, dom_hv,
            "clean_host_view must match DOM clean_json_with_tool_inputs byte-for-byte"
        );
        // Spot-check OSC 52 stripping, truncated preview retention, H1 fail-closed, and dirty map keys.
        let ti0: serde_json::Value = serde_json::from_str(&typed_hv.agents[0].tool_input).unwrap();
        assert_eq!(ti0["command"], "echo ]52;c;cHduok");
        assert_eq!(ti0["k"], "v");
        assert_eq!(
            typed_hv.agents[1].tool_input,
            "{\"command\":\"echo hi[31m… [truncated]"
        );
        for idx in 2..6 {
            assert_eq!(
                typed_hv.agents[idx].tool_input, "",
                "H1 attack #{idx} must fail closed in HostView"
            );
        }
        assert!(typed_hv.data.tables.contains_key("agents_tbl[31m\n\tok"));
        assert!(
            typed_hv
                .roster
                .as_ref()
                .unwrap()
                .defaults
                .contains_key("claude[31m\n\tok")
        );
        assert!(!serde_json::to_string(&typed_hv).unwrap().contains('\x1b'));

        // 2. Hostile FleetHost with 3-level nested children, FleetReport maps, jobs, handoffs, findings.
        let now = agent_wire::Time::date_utc(2026, 12, 1, 12, 0, 0, 0);
        let mk_fa = |label: &str, ti: String, children: Vec<agent_wire::FleetAgent>| {
            agent_wire::FleetAgent {
                name: dirty(label),
                session: dirty("s"),
                namespace: dirty("ns"),
                spawned_by: dirty("parent"),
                backend: dirty("claude"),
                model: dirty("opus"),
                effort: dirty("high"),
                status: dirty("waiting"),
                end_reason: dirty("none"),
                detail: dirty("det"),
                event: dirty("PermissionRequest"),
                tool: dirty("Bash"),
                tool_input: ti,
                since: now,
                status_at: now,
                created_at: now,
                ended_at: now,
                held: 1,
                oldest_held: now,
                session_id: dirty("sid"),
                session_name: dirty("sname"),
                transcript: dirty("/t.jsonl"),
                harness: dirty("claude"),
                transcript_size: 100,
                transcript_mtime: now,
                cwd: dirty("/cwd"),
                flags: vec![dirty("f1")],
                children,
                live: true,
                attached: Some(true),
                resumable: Some(true),
                practice_ver: 8,
                practice_stale: false,
                cli_version: dirty("2.0"),
                cli_stale: false,
                adopted: false,
                restart_state: dirty("ok"),
                restart_gen: 1,
                restart_error: dirty("err"),
            }
        };
        let leaf_children: Vec<agent_wire::FleetAgent> = h1_attacks
            .iter()
            .enumerate()
            .map(|(i, atk)| mk_fa(&format!("leaf-{i}"), atk.clone(), Vec::new()))
            .collect();
        let mid_child = mk_fa("mid", truncated_tool, leaf_children);
        let root_agent = mk_fa("root", osc52_tool, vec![mid_child]);

        let dirty_map = |k: &str| {
            let mut m = std::collections::BTreeMap::new();
            m.insert(dirty(k), 3i64);
            m
        };
        let hostile_fh = FleetHost {
            host: dirty("peer"),
            bus_instance: dirty("inst-2"),
            host_ver: 101,
            build: dirty("v0.2"),
            build_revision: dirty("cafebabe"),
            local_changes: true,
            reachable: true,
            error: dirty("err"),
            slices: agent_wire::Slice::HOST_ALL.to_vec(),
            agents: vec![root_agent],
            departed_omitted: 1,
            focus: Some(agent_wire::FocusEvent {
                host: dirty("peer"),
                agent: dirty("root"),
                session: dirty("s"),
                at: now,
                by: dirty("op"),
            }),
            client_focus: vec![agent_wire::ClientFocus {
                host: dirty("peer"),
                target_host: dirty("peer"),
                client: dirty("wall"),
                ns: dirty("agents"),
                terminal: dirty("t1"),
                session: dirty("s1"),
                agent: Some(dirty("root")),
                for_bot: Some(dirty("bot")),
                at: now,
                cleared: false,
            }],
            jobs: vec![agent_wire::FleetJob {
                id: 11,
                script: dirty("/run.sh"),
                by: dirty("root"),
                started_at: now,
                unit: dirty("scope"),
                memory_max: dirty("32G"),
            }],
            handoffs: vec![agent_wire::FleetHandoff {
                agent: dirty("root"),
                path: dirty("/handoff.md"),
                doc_at: now,
                commit_at: now,
                error: dirty("git err"),
            }],
            friction: Some(agent_wire::FleetFriction {
                open: 3,
                by_kind: dirty_map("bug"),
            }),
            friction_rows: dirty_friction,
            report: Some(agent_wire::FleetReport {
                agents_by_status: dirty_map("idle"),
                agents_by_backend: dirty_map("claude"),
                sessions_7d_by_harness: dirty_map("claude"),
                messages_per_day_7d: dirty_map("2026-12-01"),
                friction_open_by_kind: dirty_map("bug"),
                friction_resolved_by_kind: dirty_map("docs"),
                long_sessions: vec![agent_wire::FleetLongSession {
                    agent: dirty("root"),
                    session_id: dirty("sid"),
                    backend: dirty("claude"),
                    started_at: now,
                    compactions: 4,
                }],
            }),
            findings: vec![agent_wire::FleetFinding {
                id: 5,
                project: dirty("proj"),
                kind: dirty("warn"),
                summary: dirty("sum"),
                owner: dirty("root"),
            }],
            practice_ver: 8,
            practice_applied_ver: 8,
            practice_drift: false,
            messages: dirty_messages,
            sessions: dirty_sessions,
            sessions_omitted: 0,
            usage_pending: 0,
            history: dirty_history,
            data: Some(dirty_data),
            llm_usage: Some(dirty_llm),
            outbox: Some(agent_wire::FleetOutbox {
                waiting: 2,
                refused: 1,
            }),
        };

        let fh_json = serde_json::to_string(&hostile_fh).unwrap();
        let dom_fh: FleetHost = {
            let mut raw: serde_json::Value = serde_json::from_str(&fh_json).unwrap();
            clean_json_with_tool_inputs(&mut raw);
            serde_json::from_value(raw).unwrap()
        };
        let mut typed_fh: FleetHost = serde_json::from_str(&fh_json).unwrap();
        clean_fleet_host(&mut typed_fh);

        assert_eq!(
            typed_fh, dom_fh,
            "clean_fleet_host must match DOM clean_json_with_tool_inputs byte-for-byte"
        );
        for (i, leaf) in typed_fh.agents[0].children[0].children.iter().enumerate() {
            assert_eq!(
                leaf.tool_input, "",
                "nested H1 attack #{i} must fail closed in FleetHost"
            );
        }
        assert!(
            typed_fh
                .report
                .as_ref()
                .unwrap()
                .agents_by_status
                .contains_key("idle[31m\n\tok")
        );
        assert!(!serde_json::to_string(&typed_fh).unwrap().contains('\x1b'));

        // 3. Clean HostView strings preserve allocations (zero-copy fast path).
        let mut clean_hv = bench_build_host_view(4);
        let host_ptr = clean_hv.host.as_ptr();
        let agent_ptr = clean_hv.agents[1].detail.as_ptr();
        clean_host_view(&mut clean_hv);
        assert_eq!(clean_hv.host.as_ptr(), host_ptr);
        assert_eq!(clean_hv.agents[1].detail.as_ptr(), agent_ptr);
    }

    #[test]
    fn rpc_decode_errors_sanitize_terminal_escapes_and_manage_rejects_null() {
        let hostile_slices = r#"{"slices":["\u001b]52;c;cHdu\u0007"]}"#;
        let hostile_state = r#"{"sessions":[{"state":"\u001b[2J\u009b31m"}]}"#;

        for (label, payload) in [
            ("HostView slices OSC 52", hostile_slices),
            ("HostView session state CSI/C1", hostile_state),
        ] {
            let err_hv =
                decode_json_reply::<agent_wire::HostView>("peer", OP_MANAGE, payload).unwrap_err();
            let msg_hv = format!("{err_hv:#}");
            assert!(
                !msg_hv.contains('\x1b')
                    && !msg_hv.contains('\x07')
                    && !msg_hv.contains('\u{009b}')
                    && !needs_terminal_sanitize(&msg_hv),
                "{label}: HostView decode error leaked terminal control bytes: {msg_hv:?}"
            );

            let err_fh = decode_json_reply::<FleetHost>("peer", OP_FLEET, payload).unwrap_err();
            let msg_fh = format!("{err_fh:#}");
            assert!(
                !msg_fh.contains('\x1b')
                    && !msg_fh.contains('\x07')
                    && !msg_fh.contains('\u{009b}')
                    && !needs_terminal_sanitize(&msg_fh),
                "{label}: FleetHost decode error leaked terminal control bytes: {msg_fh:?}"
            );
        }

        // Malformed outer envelope carrying raw control bytes must also sanitize.
        let err_env = decode_rpc_envelope("peer", OP_MANAGE, b"{\"ok\":\x1b]52;c;pwn\x07\xc2\x9b}")
            .unwrap_err();
        let msg_env = format!("{err_env:#}");
        assert!(
            !msg_env.contains('\x1b')
                && !msg_env.contains('\x07')
                && !msg_env.contains('\u{009b}')
                && !needs_terminal_sanitize(&msg_env),
            "envelope decode error leaked terminal control bytes: {msg_env:?}"
        );

        // L3: `manage()` (`decode_rpc_data_strict`) rejects literal JSON `null`,
        // matching pre-Batch-B `from_value::<HostView>(Value::Null)` semantics,
        // while `fleet()` (`decode_rpc_data_allow_null`) returns `FleetHost::default()`.
        let null_raw = serde_json::value::RawValue::from_string("null".to_string()).unwrap();
        let manage_err =
            decode_rpc_data_strict::<agent_wire::HostView>("peer", OP_MANAGE, Some(&null_raw))
                .unwrap_err();
        assert!(
            manage_err.to_string().contains("malformed manage reply"),
            "unexpected manage null error: {manage_err:#}"
        );

        let fleet_default =
            decode_rpc_data_allow_null::<FleetHost>("peer", OP_FLEET, Some(&null_raw)).unwrap();
        assert_eq!(fleet_default, FleetHost::default());
    }

    fn bench_sample_tool_input(i: usize) -> String {
        match i % 3 {
            0 => format!(
                r#"{{"command":"cargo test --workspace --lib -p agent-bus -- test_case_{i}","description":"Run unit tests for worker {i}","timeout":120000}}"#
            ),
            1 => format!(
                r#"{{"file_path":"/workspace/project/crates/agent-bus/src/client_{i}.rs","old_string":"let mut raw = parse_payload(buf);","new_string":"let mut view = decode_typed_payload(buf);"}}"#
            ),
            _ => format!(
                r#"{{"pattern":"clean_json_with_tool_inputs","path":"/workspace/project/crates","glob":"*.rs","head_limit":{}}}"#,
                50 + (i % 50)
            ),
        }
    }

    fn bench_build_shared_slices(
        num_agents: usize,
    ) -> (
        Vec<agent_wire::MessageLine>,
        Vec<agent_wire::SessionRow>,
        Vec<agent_wire::FrictionRow>,
        Vec<agent_wire::HistoryRow>,
        agent_wire::DataReport,
        agent_wire::LlmUsage,
    ) {
        let messages: Vec<agent_wire::MessageLine> = (0..agent_wire::MESSAGE_LINES_KEPT)
            .map(|i| agent_wire::MessageLine {
                r#type: agent_wire::LINE_MESSAGE.to_string(),
                id: 1000 + i as i64,
                msg: format!("bench-host:{}", 500 + i),
                origin: "bench-host".to_string(),
                from: format!("lead-{}@bench-host", i % 4),
                to: format!("worker-{}@bench-host", i % num_agents.max(1)),
                at: agent_wire::Time::date_utc(2026, 12, 1, 12, (i % 60) as u32, 15, 0),
                state: agent_wire::MESSAGE_DELIVERED.to_string(),
                via: agent_wire::VIA_LOCAL.to_string(),
                preview: format!(
                    "Task batch update #{i}: benchmark harness ready, verify release build and report timings."
                ),
            })
            .collect();

        let sessions: Vec<agent_wire::SessionRow> = (0..num_agents)
            .map(|i| {
                let mut by_model = std::collections::BTreeMap::new();
                by_model.insert(
                    "claude-opus-4-6".to_string(),
                    agent_wire::Tokens {
                        input: 12_000 + (i as i64 * 100),
                        output: 4_500 + (i as i64 * 40),
                        cache_read: 420_000 + (i as i64 * 1000),
                        cache_creation: 35_000,
                        calls: 28,
                    },
                );
                by_model.insert(
                    "claude-haiku-4-5".to_string(),
                    agent_wire::Tokens {
                        input: 2_100,
                        output: 640,
                        cache_read: 18_000,
                        cache_creation: 1_200,
                        calls: 6,
                    },
                );
                agent_wire::SessionRow {
                    session_id: format!("01950000-0000-7000-8000-{i:012}"),
                    harness: if i.is_multiple_of(4) { "agy" } else { "claude" }.to_string(),
                    path: format!("/workspace/sessions/proj/sess-{i:04}.jsonl"),
                    size: 1_250_000 + (i as i64 * 65_536),
                    mtime: "2026-12-01T12:34:56Z".to_string(),
                    cwd: "/workspace/project".to_string(),
                    project: "project".to_string(),
                    title: format!("Implement batch slice #{i} and verify performance metrics"),
                    model: if i.is_multiple_of(4) {
                        "gemini-2.5-pro"
                    } else {
                        "claude-opus-4-6"
                    }
                    .to_string(),
                    git_branch: "dedup-perf".to_string(),
                    agent: format!("worker-{i}"),
                    parent_session: if i % 5 == 4 {
                        format!("01950000-0000-7000-8000-{:012}", i - 1)
                    } else {
                        String::new()
                    },
                    status: if i.is_multiple_of(4) {
                        "waiting"
                    } else {
                        "processing"
                    }
                    .to_string(),
                    end_reason: String::new(),
                    state: agent_wire::SessionState::Running,
                    stale: false,
                    untracked: false,
                    usage: Some(agent_wire::Usage {
                        tokens: agent_wire::Tokens {
                            input: 14_100 + (i as i64 * 100),
                            output: 5_140 + (i as i64 * 40),
                            cache_read: 438_000 + (i as i64 * 1000),
                            cache_creation: 36_200,
                            calls: 34,
                        },
                        context_tokens: 96_000 + (i as i64 * 512),
                        compactions: (i % 3) as i64,
                        by_model,
                    }),
                    usage_with_subagents: None,
                }
            })
            .collect();

        let friction_count: usize = if num_agents <= 20 { 15 } else { 40 };
        let friction: Vec<agent_wire::FrictionRow> = (0..friction_count)
            .map(|i| agent_wire::FrictionRow {
                id: 100 + i as i64,
                item_id: format!("bench-host-t{}", 100 + i),
                kind: if i.is_multiple_of(3) { "bug" } else { "docs" }.to_string(),
                status: "open".to_string(),
                summary: format!("Friction item #{i}: stream cursor edge case on reconnect"),
                detail: format!(
                    "Observed during stress run #{i} when paging backward across multi-event lines."
                ),
                filed_by: format!("worker-{}@bench-host", i % num_agents.max(1)),
                created_at: "2026-12-01T10:00:00Z".to_string(),
                votes: 1 + (i % 4) as i64,
                links: if i.is_multiple_of(4) {
                    vec![format!("{}@peer-host", 200 + i)]
                } else {
                    Vec::new()
                },
                resolution: String::new(),
                practice_path: if i.is_multiple_of(5) {
                    "rules/AGENTS.md".to_string()
                } else {
                    String::new()
                },
            })
            .collect();

        let history_count: usize = if num_agents <= 20 { 50 } else { 150 };
        let history: Vec<agent_wire::HistoryRow> = (0..history_count)
            .map(|i| agent_wire::HistoryRow {
                at: "2026-12-01T12:30:00Z".to_string(),
                agent: format!("worker-{}", i % num_agents.max(1)),
                args: vec![
                    "agent".to_string(),
                    if i.is_multiple_of(2) {
                        "send"
                    } else {
                        "status"
                    }
                    .to_string(),
                    format!("worker-{}", (i + 1) % num_agents.max(1)),
                    "check progress".to_string(),
                ],
                exit_code: 0,
                duration_ms: 18 + (i % 75) as i64,
                error: String::new(),
            })
            .collect();

        let mut tables = std::collections::BTreeMap::new();
        tables.insert("agents".to_string(), num_agents as i64);
        tables.insert("agent_events".to_string(), 14_200);
        tables.insert("messages".to_string(), 820);
        tables.insert("friction".to_string(), friction_count as i64);
        tables.insert("history".to_string(), history_count as i64);

        let mut transcripts = std::collections::BTreeMap::new();
        transcripts.insert(
            "claude".to_string(),
            agent_wire::Footprint {
                count: num_agents as i64,
                bytes: 256_000_000,
            },
        );
        transcripts.insert(
            "agy".to_string(),
            agent_wire::Footprint {
                count: 12,
                bytes: 48_000_000,
            },
        );

        let data = agent_wire::DataReport {
            dir: "/workspace/state/.rmuxai".to_string(),
            db_bytes: 18_432_000,
            logs_bytes: 64_120_000,
            departed_logs_bytes: 4_200_000,
            departed_logs: 14,
            tables,
            transcripts,
            backups: vec![agent_wire::Backup {
                path: "/workspace/state/.rmuxai/backups/store-2026-12-01.db".to_string(),
                bytes: 16_000_000,
                at: "2026-12-01T00:00:00Z".to_string(),
            }],
            untracked: 3,
        };

        let llm_usage = agent_wire::LlmUsage {
            path: "/workspace/state/.cache/llm-exp/usage-snapshot.json".to_string(),
            error: String::new(),
            captured_at: "2026-12-01T12:30:00Z".to_string(),
            claude: Some(agent_wire::ClaudeLimits {
                plan: "max".to_string(),
                session: agent_wire::Limit {
                    pct: 38,
                    reset_at: "2026-12-01T15:00:00Z".to_string(),
                },
                week_all: agent_wire::Limit {
                    pct: 42,
                    reset_at: "2026-12-07T00:00:00Z".to_string(),
                },
                week_model: agent_wire::Limit {
                    pct: 29,
                    reset_at: "2026-12-07T00:00:00Z".to_string(),
                },
                model_name: "opus".to_string(),
                extra_usage: Some(agent_wire::ExtraUsage {
                    enabled: true,
                    disabled_reason: String::new(),
                    used_dollars: 12.5,
                    limit_dollars: 100.0,
                    pct: 12,
                }),
            }),
            glm: None,
            kimi: None,
            agy: Some(agent_wire::QuotaBars {
                plan: "pro".to_string(),
                bars: vec![agent_wire::QuotaBar {
                    label: "daily".to_string(),
                    pct: 22,
                    reset_at: "2026-12-02T00:00:00Z".to_string(),
                    used: 220,
                    limit: 1000,
                }],
            }),
            openrouter: None,
            errors: std::collections::BTreeMap::new(),
        };

        (messages, sessions, friction, history, data, llm_usage)
    }

    fn bench_build_host_view(num_agents: usize) -> agent_wire::HostView {
        let (messages, sessions, friction, history, data, llm_usage) =
            bench_build_shared_slices(num_agents);
        let lead_count = (num_agents / 5).max(1);
        let agents: Vec<agent_wire::AgentRow> = (0..num_agents)
            .map(|i| {
                let waiting = i.is_multiple_of(4);
                let parent = if i < lead_count {
                    String::new()
                } else {
                    format!("worker-{}", i % lead_count)
                };
                agent_wire::AgentRow {
                    name: format!("worker-{i}"),
                    parent,
                    backend: if waiting { "agy" } else { "claude" }.to_string(),
                    model: if waiting {
                        "gemini-2.5-pro"
                    } else {
                        "claude-opus-4-6"
                    }
                    .to_string(),
                    session: format!("agent-worker-{i}"),
                    namespace: "agents".to_string(),
                    status: if waiting {
                        "waiting"
                    } else if i.is_multiple_of(3) {
                        "idle"
                    } else {
                        "processing"
                    }
                    .to_string(),
                    end_reason: String::new(),
                    detail: if waiting {
                        "waiting on Bash permission prompt".to_string()
                    } else {
                        "running cargo check across workspace crates".to_string()
                    },
                    event: if waiting {
                        "PermissionRequest"
                    } else {
                        "PreToolUse"
                    }
                    .to_string(),
                    tool: if waiting { "Bash" } else { "Read" }.to_string(),
                    tool_input: if waiting {
                        bench_sample_tool_input(i)
                    } else {
                        String::new()
                    },
                    since: "2026-12-01T12:15:00Z".to_string(),
                    status_at: "2026-12-01T12:34:50Z".to_string(),
                    created_at: "2026-12-01T09:00:00Z".to_string(),
                    ended_at: String::new(),
                    held: if i.is_multiple_of(7) { 2 } else { 0 },
                    session_id: format!("01950000-0000-7000-8000-{i:012}"),
                    transcript: format!("/workspace/sessions/proj/sess-{i:04}.jsonl"),
                    harness: if waiting { "agy" } else { "claude" }.to_string(),
                    transcript_size: 1_250_000 + (i as i64 * 65_536),
                    transcript_mtime: "2026-12-01T12:34:56Z".to_string(),
                    cwd: "/workspace/project".to_string(),
                    flags: if waiting {
                        vec!["waiting_prompt".to_string()]
                    } else {
                        Vec::new()
                    },
                    live: true,
                    attached: Some(true),
                    resumable: true,
                    adopted: false,
                    restart_state: String::new(),
                    restart_gen: 0,
                    restart_error: String::new(),
                    practice_ver: 8,
                    practice_stale: false,
                }
            })
            .collect();

        agent_wire::HostView {
            host: "bench-host".to_string(),
            bus_instance: "01950000-0000-7000-8000-000000000001".to_string(),
            host_ver: 4219,
            build: "v0.2.0-bench".to_string(),
            build_revision: "a".repeat(40),
            local_changes: false,
            reachable: true,
            error: String::new(),
            slices: agent_wire::Slice::HOST_ALL.to_vec(),
            agents,
            departed_omitted: 0,
            messages,
            sessions,
            sessions_omitted: 0,
            usage_pending: 0,
            friction,
            history,
            data,
            llm_usage: Some(llm_usage),
            practice_ver: 8,
            practice_applied_ver: 8,
            practice_drift: false,
            practice: None,
            roster: None,
        }
    }

    fn bench_build_fleet_host(num_agents: usize) -> FleetHost {
        let (messages, sessions, friction_rows, history, data, llm_usage) =
            bench_build_shared_slices(num_agents);
        let now = agent_wire::Time::date_utc(2026, 12, 1, 12, 34, 50, 0);
        let make_agent = |i: usize, spawned_by: String, children: Vec<agent_wire::FleetAgent>| {
            let waiting = i.is_multiple_of(4);
            agent_wire::FleetAgent {
                name: format!("worker-{i}"),
                session: format!("agent-worker-{i}"),
                namespace: "agents".to_string(),
                spawned_by,
                backend: if waiting { "agy" } else { "claude" }.to_string(),
                model: if waiting {
                    "gemini-2.5-pro"
                } else {
                    "claude-opus-4-6"
                }
                .to_string(),
                effort: "high".to_string(),
                status: if waiting { "waiting" } else { "processing" }.to_string(),
                end_reason: String::new(),
                detail: if waiting {
                    "waiting on Bash permission prompt".to_string()
                } else {
                    "running cargo check across workspace crates".to_string()
                },
                event: if waiting {
                    "PermissionRequest"
                } else {
                    "PreToolUse"
                }
                .to_string(),
                tool: if waiting { "Bash" } else { "Read" }.to_string(),
                tool_input: if waiting {
                    bench_sample_tool_input(i)
                } else {
                    String::new()
                },
                since: now,
                status_at: now,
                created_at: now,
                ended_at: agent_wire::Time::zero(),
                held: if i.is_multiple_of(7) { 2 } else { 0 },
                oldest_held: agent_wire::Time::zero(),
                session_id: format!("01950000-0000-7000-8000-{i:012}"),
                session_name: format!("worker-{i}-session"),
                transcript: format!("/workspace/sessions/proj/sess-{i:04}.jsonl"),
                harness: if waiting { "agy" } else { "claude" }.to_string(),
                transcript_size: 1_250_000 + (i as i64 * 65_536),
                transcript_mtime: now,
                cwd: "/workspace/project".to_string(),
                flags: if waiting {
                    vec!["waiting_prompt".to_string()]
                } else {
                    Vec::new()
                },
                children,
                live: true,
                attached: Some(true),
                resumable: Some(true),
                practice_ver: 8,
                practice_stale: false,
                cli_version: "2.1.0".to_string(),
                cli_stale: false,
                adopted: false,
                restart_state: String::new(),
                restart_gen: 0,
                restart_error: String::new(),
            }
        };

        // Group agents into realistic lead -> worker -> sub-helper trees.
        let lead_count = (num_agents / 5).max(1);
        let mut leads = Vec::with_capacity(lead_count);
        let mut next_idx = lead_count;
        for lead_i in 0..lead_count {
            let lead_name = format!("worker-{lead_i}");
            let mut children = Vec::new();
            let target_children = if lead_i + 1 == lead_count {
                num_agents.saturating_sub(next_idx)
            } else {
                (num_agents / lead_count).saturating_sub(1)
            };
            let mut added = 0;
            while added < target_children && next_idx < num_agents {
                let child_i = next_idx;
                next_idx += 1;
                added += 1;
                let mut grand = Vec::new();
                if added < target_children && next_idx < num_agents {
                    let sub_i = next_idx;
                    next_idx += 1;
                    added += 1;
                    grand.push(make_agent(sub_i, format!("worker-{child_i}"), Vec::new()));
                }
                children.push(make_agent(child_i, lead_name.clone(), grand));
            }
            leads.push(make_agent(lead_i, String::new(), children));
        }

        let mut by_kind = std::collections::BTreeMap::new();
        by_kind.insert("bug".to_string(), 5);
        by_kind.insert("docs".to_string(), 10);

        FleetHost {
            host: "bench-host".to_string(),
            bus_instance: "01950000-0000-7000-8000-000000000001".to_string(),
            host_ver: 4219,
            build: "v0.2.0-bench".to_string(),
            build_revision: "a".repeat(40),
            local_changes: false,
            reachable: true,
            error: String::new(),
            slices: agent_wire::Slice::HOST_ALL.to_vec(),
            agents: leads,
            departed_omitted: 0,
            focus: Some(agent_wire::FocusEvent {
                host: "bench-host".to_string(),
                agent: "worker-0".to_string(),
                session: "agent-worker-0".to_string(),
                at: now,
                by: "operator".to_string(),
            }),
            client_focus: Vec::new(),
            jobs: Vec::new(),
            handoffs: Vec::new(),
            friction: Some(agent_wire::FleetFriction {
                open: friction_rows.len() as i64,
                by_kind,
            }),
            friction_rows,
            report: None,
            findings: Vec::new(),
            practice_ver: 8,
            practice_applied_ver: 8,
            practice_drift: false,
            messages,
            sessions,
            sessions_omitted: 0,
            usage_pending: 0,
            history,
            data: Some(data),
            llm_usage: Some(llm_usage),
            outbox: None,
        }
    }

    #[test]
    #[ignore]
    fn bench_b3b_manage_decode_clean() {
        use std::hint::black_box;

        fn summarize_us(samples_ns: &mut [u64]) -> (f64, f64) {
            samples_ns.sort_unstable();
            let n = samples_ns.len();
            let p50_idx = ((n * 50).div_ceil(100)).saturating_sub(1).min(n - 1);
            let p50_us = samples_ns[p50_idx] as f64 / 1_000.0;
            let mean_us = (samples_ns.iter().map(|&x| x as f64).sum::<f64>() / n as f64) / 1_000.0;
            (p50_us, mean_us)
        }

        fn run_case<T>(label: &str, json: &str, iters: usize, sanitize_typed: fn(&mut T))
        where
            T: serde::de::DeserializeOwned + PartialEq + std::fmt::Debug,
        {
            // Verify typed+in-place path matches Value-DOM round-trip exactly.
            let dom_once: T = {
                let mut raw: serde_json::Value = serde_json::from_str(json).unwrap();
                clean_json_with_tool_inputs(&mut raw);
                serde_json::from_value(raw).unwrap()
            };
            let typed_once: T = {
                let mut v: T = serde_json::from_str(json).unwrap();
                sanitize_typed(&mut v);
                v
            };
            assert_eq!(
                dom_once, typed_once,
                "{label}: typed+clean reference diverged from Value-DOM round-trip"
            );

            // Warmup all three paths.
            for _ in 0..10 {
                let mut raw: serde_json::Value = serde_json::from_str(black_box(json)).unwrap();
                clean_json_with_tool_inputs(&mut raw);
                let v: T = serde_json::from_value(raw).unwrap();
                black_box(v);

                let mut v2: T = serde_json::from_str(black_box(json)).unwrap();
                sanitize_typed(&mut v2);
                black_box(v2);
            }

            let mut cur_ns = Vec::with_capacity(iters);
            for _ in 0..iters {
                let t0 = Instant::now();
                let mut raw: serde_json::Value = serde_json::from_str(black_box(json)).unwrap();
                clean_json_with_tool_inputs(&mut raw);
                let v: T = serde_json::from_value(raw).unwrap();
                black_box(v);
                cur_ns.push(t0.elapsed().as_nanos() as u64);
            }

            let mut typed_clean_ns = Vec::with_capacity(iters);
            for _ in 0..iters {
                let t0 = Instant::now();
                let mut v: T = serde_json::from_str(black_box(json)).unwrap();
                sanitize_typed(&mut v);
                black_box(v);
                typed_clean_ns.push(t0.elapsed().as_nanos() as u64);
            }

            let mut typed_only_ns = Vec::with_capacity(iters);
            for _ in 0..iters {
                let t0 = Instant::now();
                let v: T = serde_json::from_str(black_box(json)).unwrap();
                black_box(v);
                typed_only_ns.push(t0.elapsed().as_nanos() as u64);
            }

            let (cur_p50, cur_mean) = summarize_us(&mut cur_ns);
            let (tc_p50, tc_mean) = summarize_us(&mut typed_clean_ns);
            let (to_p50, to_mean) = summarize_us(&mut typed_only_ns);

            println!("[b3b] {label}: payload_bytes={} iters={iters}", json.len());
            println!(
                "      current (Value DOM + clean + from_value): p50={cur_p50:.1} us  mean={cur_mean:.1} us"
            );
            println!(
                "      direct typed + in-place sanitize:         p50={tc_p50:.1} us  mean={tc_mean:.1} us  speedup={:.2}x (p50) / {:.2}x (mean)",
                cur_p50 / tc_p50,
                cur_mean / tc_mean,
            );
            println!(
                "      direct typed from_str ceiling:            p50={to_p50:.1} us  mean={to_mean:.1} us  ceiling={:.2}x (p50) / {:.2}x (mean)",
                cur_p50 / to_p50,
                cur_mean / to_mean,
            );
        }

        let hv_20 = serde_json::to_string(&bench_build_host_view(20)).unwrap();
        let hv_100 = serde_json::to_string(&bench_build_host_view(100)).unwrap();
        run_case::<agent_wire::HostView>("HostView-20-agents", &hv_20, 1_000, clean_host_view);
        run_case::<agent_wire::HostView>("HostView-100-agents", &hv_100, 200, clean_host_view);

        let fh_20 = serde_json::to_string(&bench_build_fleet_host(20)).unwrap();
        let fh_100 = serde_json::to_string(&bench_build_fleet_host(100)).unwrap();
        run_case::<FleetHost>(
            "FleetHost-20-agents-nested",
            &fh_20,
            1_000,
            clean_fleet_host,
        );
        run_case::<FleetHost>(
            "FleetHost-100-agents-nested",
            &fh_100,
            200,
            clean_fleet_host,
        );
    }
}
