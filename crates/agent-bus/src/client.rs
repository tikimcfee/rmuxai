//! The local bus client (`ConnectLocal` in `daemon.go`) and the cross-host RPC
//! client (`internal/natsbus/rpc_client.go`).
//!
//! A [`Conn`] is a Zenoh client session of this host's router (`agent-busd`),
//! over the unix socket in the bus dir ([`zconfig::client_config`]). Outside it
//! is plain blocking functions and types (rule 4): Zenoh's sync API where a call
//! returns at once, this crate's runtime where a wait must also watch a
//! [`Context`]. Callbacks run on threads of our own, never on Zenoh's, which
//! can stall the session if blocked.

use std::collections::{BTreeMap, HashSet};
use std::os::unix::net::UnixStream;
use std::path::Path;
#[cfg(feature = "test-seams")]
use std::sync::Condvar;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, LazyLock, Mutex};
use std::time::{Duration, Instant};

use agent_base::gostd::strconv::quote;
use agent_base::gostd::time::format_duration;
use agent_base::util::{clean_grid, grid_styled, sanitize_terminal};
use serde::Serialize;
use serde::de::DeserializeOwned;
use zenoh::Wait;
use zenoh::pubsub::Subscriber;
use zenoh::query::{ConsolidationMode, Query, Queryable};
use zenoh::sample::Sample;

use crate::contract::{
    AgentInfo, AgentRef, CaptureRequest, CaptureResponse, CleanupRequest, CleanupResponse,
    DeliverResponse, ErrNoBus, FleetAgent, FleetFriction, FleetHost, FleetReport, FleetRequest,
    FocusEvent, FrictionRequest, FrictionResponse, INPUT_CLOSE, INPUT_OPEN, INPUT_RELEASE,
    INPUT_RESIZE, INPUT_SEND, INPUT_TAKE, INPUT_VIEWPORT, InputDims, InputItem, InputOpened,
    InputRequest, InputSent, InputSize, InputTake, KeysRequest, KeysResponse, LOCAL_PROBE,
    ListRequest, ListResponse, LogsRequest, LogsResponse, MAX_INPUT_LEASE_BYTES, OP_CAPTURE,
    OP_CLEANUP, OP_FLEET, OP_FRICTION, OP_INDEX, OP_INPUT, OP_KEYS, OP_LIST, OP_LOGS, OP_MANAGE,
    OP_RESPOND, OP_RESTART, OP_RESUME, OP_REVIVE, OP_ROSTER, OP_SCREEN, OP_SEND, OP_SPAWN,
    OP_STAGE, OP_STATE, OP_STATUS, OP_TEMPLATE, ProbeRequest, ProbeResponse, RESPONSE_DELIVER,
    RPCResponse, RespondRequest, RestartRequest, RestartResponse, ResumeRequest, ResumeResponse,
    ReviveRequest, ReviveResponse, SCREEN_CLOSE, SCREEN_LIST, SCREEN_NEXT, SCREEN_OPEN,
    SCREEN_POLL, SCREEN_REPAINT, SCREEN_VIEW, STAGE_STAGE, SUBJECT_ROOT, ScreenAttachment,
    ScreenFrames, ScreenList, ScreenOpened, ScreenRequest, ScreenView, SendRequest, SendResponse,
    SpawnRequest, SpawnResponse, StageRequest, StageResponse, StateRequest, StateResponse,
    StatusRequest, StatusResponse, TEMPLATE_RESUME, TEMPLATE_START, TemplateRequest,
    TemplateResponse, subject_local, subject_rpc, subject_rpc_from, subject_view, validate_host,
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

/// Bounds `stage` requests: covers daemon startup, login-shell prompt settle
/// (up to 3s), and screen capture.
pub const STAGE_TIMEOUT: Duration = Duration::from_secs(15);

/// Bounds a `screen` `next` request: the far side waits up to
/// [`SCREEN_POLL`] for a frame, then answers with none.
pub const SCREEN_NEXT_TIMEOUT: Duration = SCREEN_POLL.saturating_add(Duration::from_secs(10));

/// Local connect timeout: hooks call `connect_local` on every agent event.
pub const LOCAL_CONNECT_TIMEOUT: Duration = Duration::from_millis(500);

/// Set once a process has said its own bus answered only on the legacy key.
static LEGACY_WARNED: AtomicBool = AtomicBool::new(false);

/// The `(bus url, caller, host)` triples whose `host` has answered on its
/// verified key in this process. [`Conn::call_op`] never falls back to the
/// legacy key for them. It lives for the process rather than the [`Conn`]: a
/// local bus reconnect makes a new `Conn`, and the reconnect window is exactly
/// when a host's verified queryable can be missing for a moment while the link
/// comes back. Falling back then opened screen streams unverified, and the next
/// call on the verified key was refused as another caller's. The url and caller
/// are part of the key so scratch buses in one test process don't share it.
static VERIFIED_HOSTS: LazyLock<Mutex<HashSet<(String, String, String)>>> =
    LazyLock::new(|| Mutex::new(HashSet::new()));

/// Bounds [`VERIFIED_HOSTS`]. A host talks to a handful of peers; a test binary
/// opening many scratch buses could grow it, so it is cleared when full (the
/// cost is one more legacy fallback for a host until it answers verified again).
const MAX_VERIFIED_HOSTS: usize = 4096;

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
}

/// Returned when no bus answered a request for `host` and `op`: nothing serves
/// it, or a link's access-control list refused it.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error(
    "no bus answering for host {} (is its bus running and linked, and does it allow {}?)",
    quote(.host),
    quote(.op)
)]
pub struct NoRespondersError {
    pub host: String,
    pub op: String,
}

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

/// A message on the bus: an event, a reply, or a query to answer (from
/// [`Conn::serve`]).
#[derive(Clone)]
pub struct Msg {
    pub subject: String,
    pub data: Vec<u8>,
    /// The message's Zenoh attachment, when it has one (a `screen` `next`
    /// reply's [`crate::ScreenAttachment`]). Boxed: most messages have none.
    attachment: Option<Box<[u8]>>,
    query: Option<Query>,
    /// A delete sample: on a liveliness key, the token went away.
    deleted: bool,
}

impl std::fmt::Debug for Msg {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Msg")
            .field("subject", &self.subject)
            .field("data", &String::from_utf8_lossy(&self.data))
            .field(
                "attachment",
                &self.attachment.as_deref().map(String::from_utf8_lossy),
            )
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
            attachment: None,
            query: None,
            deleted: false,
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
        m.attachment = s.attachment().map(|a| a.to_bytes().into());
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
            attachment: q.attachment().map(|a| a.to_bytes().into()),
            query: Some(q),
            deleted: false,
        }
    }

    /// The message's attachment, if it came with one.
    pub fn attachment(&self) -> Option<&[u8]> {
        self.attachment.as_deref()
    }

    /// Answers this message's query with `data`, and `attachment` beside it
    /// (both as bytes, neither encoded); for a message that isn't a query,
    /// does nothing.
    pub fn respond_with_attachment(
        &self,
        data: impl Into<Vec<u8>>,
        attachment: impl Into<Vec<u8>>,
    ) -> anyhow::Result<()> {
        let Some(ref q) = self.query else {
            return Ok(());
        };
        q.reply(q.key_expr().clone(), data.into())
            .attachment(attachment.into())
            .wait()
            .map_err(|e| anyhow::anyhow!("answering {}: {e}", self.subject))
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

/// A viewer liveliness token held on `rmux/<caller>/view/<id>` until dropped
/// (or [`ViewerToken::undeclare`]d). Naming [`ViewerToken::id`] in `screen`
/// and `input` opens lets serving hosts reap streams and input sessions
/// immediately when this token drops or the link goes down.
pub struct ViewerToken {
    id: String,
    token: AliveToken,
}

impl ViewerToken {
    /// The viewer `<id>` chunk to pass in `screen`/`input` open requests.
    pub fn id(&self) -> &str {
        &self.id
    }

    /// Undeclares the token early so serving hosts reap its streams and input
    /// sessions immediately.
    pub fn undeclare(&mut self) -> anyhow::Result<()> {
        self.token.undeclare()
    }
}

/// 32 random lowercase hex digits for a [`ViewerToken`] id.
fn random_viewer_id() -> anyhow::Result<String> {
    use std::io::Read as _;
    let mut b = [0u8; 16];
    std::fs::File::open("/dev/urandom")
        .and_then(|mut f| f.read_exact(&mut b))
        .map_err(|e| anyhow::anyhow!("reading /dev/urandom: {e}"))?;
    Ok(b.iter().map(|x| format!("{x:02x}")).collect())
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
    fn into_error(self, host: &str, op: &str, timeout: Duration) -> anyhow::Error {
        match self {
            Self::Unanswered => NoRespondersError {
                host: host.to_string(),
                op: op.to_string(),
            }
            .into(),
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
    /// config spelling it otherwise can't send every call to the legacy key.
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
                e.into_error(host, op, timeout)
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
    /// verified caller, then, only when nothing answered it (a host, or a hub
    /// on the way, that predates it), once on the legacy key, which names no
    /// caller. Both fail at once when unanswered, so falling back costs a
    /// round trip.
    ///
    /// A host that has answered on its verified key in this process (see
    /// [`VERIFIED_HOSTS`]) never falls back: an unanswered verified call there
    /// is returned as unanswered, for the caller's own reconnect handling. A
    /// host downgraded below verified callers then stays unanswered until this
    /// process restarts.
    // TODO(verified-caller): drop the fallback one release after branch
    // verified-caller.
    fn call_op(
        &self,
        ctx: &Context,
        host: &str,
        op: &str,
        payload: Vec<u8>,
        timeout: Duration,
    ) -> Result<Msg, GetError> {
        let key = subject_rpc_from(host, op, &self.caller);
        let res = self.get(ctx, &key, payload.clone(), timeout);
        match res {
            // Any answer on the verified key, an error reply included, came
            // from a queryable serving it.
            Ok(_) | Err(GetError::ErrorReply(_)) => {
                self.mark_verified(host);
                res
            }
            Err(GetError::Unanswered) if self.is_verified(host) => res,
            Err(GetError::Unanswered) => {
                let legacy = self.get(ctx, &subject_rpc(host, op), payload, timeout);
                // This host's own bus is current with this agent, so only the
                // legacy key answering there means something here is off: a
                // bus that predates the caller's key, or a caller name its
                // list doesn't know.
                if legacy.is_ok()
                    && (host.eq_ignore_ascii_case(&self.host)
                        || host.eq_ignore_ascii_case(&self.caller))
                    && !LEGACY_WARNED.swap(true, Ordering::Relaxed)
                {
                    eprintln!(
                        "bus: this host's own bus answered {op} only on the legacy key, unverified: restart it with this agent (agent bus restart), and check its name ({}) is this host's",
                        self.caller
                    );
                }
                legacy
            }
            r => r,
        }
    }

    fn verified_key(&self, host: &str) -> (String, String, String) {
        (
            self.url.to_string(),
            self.caller.to_string(),
            host.to_ascii_lowercase(),
        )
    }

    /// Whether `host` has answered on its verified key in this process.
    fn is_verified(&self, host: &str) -> bool {
        let key = self.verified_key(host);
        VERIFIED_HOSTS
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .contains(&key)
    }

    /// Remembers that `host` answered on its verified key.
    fn mark_verified(&self, host: &str) {
        let key = self.verified_key(host);
        let mut set = VERIFIED_HOSTS.lock().unwrap_or_else(|e| e.into_inner());
        if set.contains(&key) {
            return;
        }
        if set.len() >= MAX_VERIFIED_HOSTS {
            set.clear();
        }
        set.insert(key);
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
    /// only caps a bus that never answers; it is no interval.
    pub fn alive_now(&self, key: &str, bound: Duration) -> anyhow::Result<Vec<String>> {
        self.alive_now_ctx(&Context::background(), key, bound)
    }

    /// [`Conn::alive_now`] cancellable through `ctx` (e.g. bridge shutdown).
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
                        Ok(reply) => {
                            if let Ok(sample) = reply.result() {
                                keys.push(sample.key_expr().as_str().to_string());
                            }
                        }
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

    /// Declares a fresh viewer liveliness token `rmux/<caller>/view/<id>` with
    /// a random `<id>` (never reused, so a stale DELETE can never reap a later
    /// declaration) and flushes so the local router holds it before any
    /// `screen`/`input` open is sent. Dropping the returned [`ViewerToken`]
    /// undeclares it immediately.
    pub fn declare_viewer(&self) -> anyhow::Result<ViewerToken> {
        let id = random_viewer_id()?;
        let key = subject_view(&self.caller, &id);
        let token = self.declare_alive(&key)?;
        self.flush()?;
        Ok(ViewerToken { id, token })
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
                .map_err(|e| anyhow::anyhow!("decoding probe reply: {e}")),
            Err(GetError::Unanswered) => anyhow::bail!(
                "bus: this host's agent-busd doesn't answer probes on {key} (it is older than this agent: restart the bus with a current agent-busd)"
            ),
            Err(GetError::Timeout) => anyhow::bail!("bus: timeout"),
            Err(GetError::Context(cerr)) => Err(cerr.into()),
            Err(GetError::ErrorReply(msg)) => anyhow::bail!("bus: probe: {}", clean(&msg)),
            Err(GetError::Bus(e)) => Err(e.context("bus: probe")),
        }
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
    match rx.recv_timeout(LOCAL_CONNECT_TIMEOUT) {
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
            format_duration(LOCAL_CONNECT_TIMEOUT)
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
    /// (`messages`, absent from a host that predates them): `agent export`'s.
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
        resp.tool_input = clean_tool_input(&resp.tool_input);
        resp.reported_status = clean(&resp.reported_status);
        resp.model = clean(&resp.model);
        resp.effort = clean(&resp.effort);
        Ok(resp)
    }

    /// Returns a remote agent's screen as text. With `raw`, it asks for the screen as cells and
    /// draws their styling here (SGR built from the cells, never the other host's escape
    /// sequences); a host that can't send cells gives plain text, with every control stripped.
    /// It never asks for `raw` text: that would be the other host's VT program, which an older
    /// host sends whatever else the request says.
    pub fn capture(
        &self,
        ctx: &Context,
        ref_: &AgentRef,
        lines: i64,
        raw: bool,
    ) -> anyhow::Result<String> {
        let req = CaptureRequest {
            agent: ref_.name.clone(),
            lines,
            raw: false,
            grid: raw,
        };
        let resp: CaptureResponse = self.call_agent(ctx, ref_, OP_CAPTURE, &req)?;
        match resp.grid {
            Some(g) => Ok(grid_styled(&g)),
            None => Ok(clean(&resp.output)),
        }
    }

    /// Returns a remote agent's screen as cells (termd's grid capture), their text cleaned of
    /// control characters. An error names the host when it can't send cells: its `agent` or its
    /// g3d-termd predates grid capture.
    pub fn capture_grid(
        &self,
        ctx: &Context,
        ref_: &AgentRef,
        lines: i64,
    ) -> anyhow::Result<g3d_wire::CaptureGridReply> {
        let req = CaptureRequest {
            agent: ref_.name.clone(),
            lines,
            raw: false,
            grid: true,
        };
        let resp: CaptureResponse = self.call_agent(ctx, ref_, OP_CAPTURE, &req)?;
        let Some(mut g) = resp.grid else {
            anyhow::bail!(
                "{} sent text, not cells: its agent or g3d-termd predates grid capture (termd protocol 1.7); plain capture still works",
                clean(&ref_.host)
            );
        };
        clean_grid(&mut g);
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

    /// Declares a fresh viewer liveliness token `rmux/<caller>/view/<id>` on
    /// this client's bus session (see [`Conn::declare_viewer`]).
    pub fn declare_viewer(&self) -> anyhow::Result<ViewerToken> {
        self.nc.declare_viewer()
    }

    /// Opens a live view of `ref_`'s terminal on its host (`screen` `open`),
    /// with up to `history_rows` scrollback rows in its first repaint.
    pub fn screen_open(
        &self,
        ctx: &Context,
        ref_: &AgentRef,
        history_rows: u32,
    ) -> anyhow::Result<ScreenOpened> {
        self.screen_open_agent(ctx, ref_, history_rows, "")
    }

    /// Opens a live view of `ref_`'s terminal on its host (`screen` `open`),
    /// optionally naming a viewer liveliness token `viewer` (`""` for none).
    pub fn screen_open_agent(
        &self,
        ctx: &Context,
        ref_: &AgentRef,
        history_rows: u32,
        viewer: &str,
    ) -> anyhow::Result<ScreenOpened> {
        let req = ScreenRequest {
            action: SCREEN_OPEN.to_string(),
            agent: ref_.name.clone(),
            viewer: viewer.to_string(),
            history_rows,
            ..Default::default()
        };
        let mut opened: ScreenOpened = self.call_agent(ctx, ref_, OP_SCREEN, &req)?;
        opened.stream = clean(&opened.stream);
        opened.instance = clean(&opened.instance);
        Ok(opened)
    }

    /// Opens a live view of terminal `(ns, terminal)` on `host` (`screen`
    /// `open`), with up to `history_rows` scrollback rows and optional viewer
    /// liveliness token `viewer` (`""` for none).
    pub fn screen_open_terminal(
        &self,
        ctx: &Context,
        host: &str,
        ns: &str,
        terminal: &str,
        history_rows: u32,
        viewer: &str,
    ) -> anyhow::Result<ScreenOpened> {
        let req = ScreenRequest {
            action: SCREEN_OPEN.to_string(),
            ns: ns.to_string(),
            terminal: terminal.to_string(),
            viewer: viewer.to_string(),
            history_rows,
            ..Default::default()
        };
        let mut opened: ScreenOpened = self.call(ctx, host, OP_SCREEN, &req)?;
        opened.stream = clean(&opened.stream);
        opened.instance = clean(&opened.instance);
        Ok(opened)
    }

    /// Lists live terminals in namespace `ns` on `host` (`"*"` for every
    /// allowed live termd socket on `host`), with every string sanitized.
    pub fn screen_list(&self, ctx: &Context, host: &str, ns: &str) -> anyhow::Result<ScreenList> {
        let req = ScreenRequest {
            action: SCREEN_LIST.to_string(),
            ns: ns.to_string(),
            ..Default::default()
        };
        let mut resp: ScreenList = self.call(ctx, host, OP_SCREEN, &req)?;
        for t in &mut resp.terminals {
            t.ns = clean(&t.ns);
            t.id = clean(&t.id);
            t.title = clean(&t.title);
            t.cwd = clean(&t.cwd);
            t.instance = clean(&t.instance);
        }
        Ok(resp)
    }

    /// Adjusts `stream`'s scrollback view on `host` (`screen` `view`),
    /// returning its new offset (0 = live) and deepest available offset.
    pub fn screen_view(
        &self,
        ctx: &Context,
        host: &str,
        stream: &str,
        delta: Option<i64>,
        live: Option<bool>,
    ) -> anyhow::Result<ScreenView> {
        let req = ScreenRequest {
            action: SCREEN_VIEW.to_string(),
            stream: stream.to_string(),
            delta,
            live,
            ..Default::default()
        };
        self.call(ctx, host, OP_SCREEN, &req)
    }

    /// Requests a fresh `REPAINT` frame for `stream` on `host` (`screen`
    /// `repaint`), delivered in order on subsequent `screen_next` pulls.
    /// `history_rows` is optional scrollback rows (0 for none).
    pub fn screen_repaint(
        &self,
        ctx: &Context,
        host: &str,
        stream: &str,
        history_rows: u32,
    ) -> anyhow::Result<()> {
        let req = ScreenRequest {
            action: SCREEN_REPAINT.to_string(),
            stream: stream.to_string(),
            history_rows,
            ..Default::default()
        };
        self.call_unit(ctx, host, OP_SCREEN, &req)
    }

    /// Pulls the next frames of `stream` on `host` (`screen` `next`): termd's
    /// frames as that host's relay read them, unchecked (the caller checks
    /// them before it hands them on), and what its attachment says. The
    /// stream failing is a [`RemoteError`].
    pub fn screen_next(
        &self,
        ctx: &Context,
        host: &str,
        stream: &str,
        max_bytes: usize,
    ) -> anyhow::Result<ScreenFrames> {
        validate_host(host)?;
        let req = ScreenRequest {
            action: SCREEN_NEXT.to_string(),
            stream: stream.to_string(),
            max_bytes,
            ..Default::default()
        };
        let data = serde_json::to_vec(&req)
            .map_err(|e| anyhow::anyhow!("encoding {OP_SCREEN} request: {e}"))?;
        let timeout = self.timeout.max(SCREEN_NEXT_TIMEOUT);
        let (call_ctx, cancel) = Context::with_timeout(ctx, timeout);
        let res = self.nc.call_op(&call_ctx, host, OP_SCREEN, data, timeout);
        cancel.cancel();
        let msg = res.map_err(|e| e.into_error(host, OP_SCREEN, timeout))?;
        let remote_err = |m: &str| -> anyhow::Error {
            RemoteError {
                host: host.to_string(),
                op: OP_SCREEN.to_string(),
                msg: clean(m),
            }
            .into()
        };
        let Some(att) = msg.attachment() else {
            // Failures before the request reached the op (busy, malformed, a
            // panic) come as an ordinary reply.
            let resp: RPCResponse = serde_json::from_slice(&msg.data).map_err(|e| {
                anyhow::anyhow!("malformed {OP_SCREEN} reply from host {}: {e}", quote(host))
            })?;
            if !resp.error.is_empty() {
                return Err(remote_err(&resp.error));
            }
            anyhow::bail!(
                "malformed {OP_SCREEN} reply from host {}: no attachment",
                quote(host)
            );
        };
        let att: ScreenAttachment = serde_json::from_slice(att).map_err(|e| {
            anyhow::anyhow!(
                "malformed {OP_SCREEN} attachment from host {}: {e}",
                quote(host)
            )
        })?;
        if !att.error.is_empty() {
            return Err(remote_err(&att.error));
        }
        Ok(ScreenFrames {
            frames: msg.data,
            seq: att.seq,
            lagged: att.lagged,
            closed: att.closed,
            generation: att.generation,
        })
    }

    /// Closes `stream` on `host` (`screen` `close`).
    pub fn screen_close(&self, ctx: &Context, host: &str, stream: &str) -> anyhow::Result<()> {
        let req = ScreenRequest {
            action: SCREEN_CLOSE.to_string(),
            stream: stream.to_string(),
            ..Default::default()
        };
        self.call_unit(ctx, host, OP_SCREEN, &req)
    }

    /// Opens a session typing into `ref_`'s terminal on its host (`input`
    /// `open`), as `from` (`name@host`, or `user@host` for a person).
    pub fn input_open(
        &self,
        ctx: &Context,
        ref_: &AgentRef,
        from: &str,
    ) -> anyhow::Result<InputOpened> {
        self.input_open_agent(ctx, ref_, from, "")
    }

    /// Opens a session typing into `ref_`'s terminal on its host (`input`
    /// `open`), as `from`, optionally naming a viewer liveliness token
    /// `viewer` (`""` for none).
    pub fn input_open_agent(
        &self,
        ctx: &Context,
        ref_: &AgentRef,
        from: &str,
        viewer: &str,
    ) -> anyhow::Result<InputOpened> {
        self.input_open_agent_with(ctx, ref_, from, viewer, None)
    }

    /// [`RpcClient::input_open_agent`] with optional 1.9 advisory `viewport`.
    pub fn input_open_agent_with(
        &self,
        ctx: &Context,
        ref_: &AgentRef,
        from: &str,
        viewer: &str,
        viewport: Option<InputDims>,
    ) -> anyhow::Result<InputOpened> {
        let req = InputRequest {
            action: INPUT_OPEN.to_string(),
            agent: ref_.name.clone(),
            viewer: viewer.to_string(),
            from: from.to_string(),
            viewport,
            ..Default::default()
        };
        let mut opened: InputOpened = self.call_agent(ctx, ref_, OP_INPUT, &req)?;
        opened.session = clean(&opened.session);
        opened.instance = clean(&opened.instance);
        Ok(opened)
    }

    /// Opens a session typing into terminal `(ns, terminal)` on `host`
    /// (`input` `open`), as `from`, optionally naming a viewer liveliness
    /// token `viewer` (`""` for none).
    pub fn input_open_terminal(
        &self,
        ctx: &Context,
        host: &str,
        ns: &str,
        terminal: &str,
        from: &str,
        viewer: &str,
    ) -> anyhow::Result<InputOpened> {
        self.input_open_terminal_with(ctx, host, ns, terminal, from, viewer, None)
    }

    /// [`RpcClient::input_open_terminal`] with optional 1.9 advisory `viewport`.
    #[allow(clippy::too_many_arguments)]
    pub fn input_open_terminal_with(
        &self,
        ctx: &Context,
        host: &str,
        ns: &str,
        terminal: &str,
        from: &str,
        viewer: &str,
        viewport: Option<InputDims>,
    ) -> anyhow::Result<InputOpened> {
        let req = InputRequest {
            action: INPUT_OPEN.to_string(),
            ns: ns.to_string(),
            terminal: terminal.to_string(),
            viewer: viewer.to_string(),
            from: from.to_string(),
            viewport,
            ..Default::default()
        };
        let mut opened: InputOpened = self.call(ctx, host, OP_INPUT, &req)?;
        opened.session = clean(&opened.session);
        opened.instance = clean(&opened.instance);
        Ok(opened)
    }

    /// Sends `items` to `session` on `host` as batch `seq` (`input` `send`):
    /// applied there in order, once for that seq, so sending it again after
    /// no answer types nothing twice.
    pub fn input_send(
        &self,
        ctx: &Context,
        host: &str,
        session: &str,
        seq: u64,
        items: Vec<InputItem>,
    ) -> anyhow::Result<InputSent> {
        let req = InputRequest {
            action: INPUT_SEND.to_string(),
            session: session.to_string(),
            seq,
            items,
            ..Default::default()
        };
        let mut sent: InputSent = self.call(ctx, host, OP_INPUT, &req)?;
        if let Some(f) = &mut sent.failed {
            f.code = clean(&f.code);
            f.message = clean(&f.message);
        }
        if !sent.role_reason.is_empty() {
            sent.role_reason = clean_single_line(&sent.role_reason);
        }
        Ok(sent)
    }

    /// Takes `session`'s terminal on `host` (`input` `take`), resized to
    /// `cols`x`rows` (0 keeps a side); `force` takes it from another owner.
    pub fn input_take(
        &self,
        ctx: &Context,
        host: &str,
        session: &str,
        cols: u16,
        rows: u16,
        force: bool,
    ) -> anyhow::Result<InputSize> {
        let req = InputRequest {
            action: INPUT_TAKE.to_string(),
            session: session.to_string(),
            cols,
            rows,
            force,
            ..Default::default()
        };
        let mut sz: InputSize = self.call(ctx, host, OP_INPUT, &req)?;
        sanitize_input_size(&mut sz);
        Ok(sz)
    }

    /// 1.9 `input` `take` with explicit `if_vacant`, `transient`, optional
    /// same-generation `lease` recall token, and optional recall-only `recall`.
    /// Also sets legacy `force = !if_vacant` so older serving hosts obey the
    /// displacement intent.
    pub fn input_take_with(
        &self,
        ctx: &Context,
        host: &str,
        session: &str,
        opts: InputTake,
    ) -> anyhow::Result<InputSize> {
        let req = InputRequest {
            action: INPUT_TAKE.to_string(),
            session: session.to_string(),
            cols: opts.cols.unwrap_or(0),
            rows: opts.rows.unwrap_or(0),
            force: !opts.if_vacant,
            if_vacant: Some(opts.if_vacant),
            transient: Some(opts.transient),
            lease: opts.lease.unwrap_or_default(),
            recall: opts.recall,
            ..Default::default()
        };
        let mut sz: InputSize = self.call(ctx, host, OP_INPUT, &req)?;
        sanitize_input_size(&mut sz);
        Ok(sz)
    }

    /// Resizes the terminal `session` owns on `host` (`input` `resize`).
    pub fn input_resize(
        &self,
        ctx: &Context,
        host: &str,
        session: &str,
        cols: u16,
        rows: u16,
    ) -> anyhow::Result<InputSize> {
        let req = InputRequest {
            action: INPUT_RESIZE.to_string(),
            session: session.to_string(),
            cols,
            rows,
            ..Default::default()
        };
        let mut sz: InputSize = self.call(ctx, host, OP_INPUT, &req)?;
        sanitize_input_size(&mut sz);
        Ok(sz)
    }

    /// Lets go of the terminal `session` owns on `host`, its size put back
    /// (`input` `release`).
    pub fn input_release(
        &self,
        ctx: &Context,
        host: &str,
        session: &str,
    ) -> anyhow::Result<InputSize> {
        self.input_release_with(ctx, host, session, None)
    }

    /// Lets go of the terminal `session` owns on `host` (`input` `release`),
    /// with optional 1.9 explicit `restore` dimensions.
    pub fn input_release_with(
        &self,
        ctx: &Context,
        host: &str,
        session: &str,
        restore: Option<InputDims>,
    ) -> anyhow::Result<InputSize> {
        let req = InputRequest {
            action: INPUT_RELEASE.to_string(),
            session: session.to_string(),
            restore,
            ..Default::default()
        };
        let mut sz: InputSize = self.call(ctx, host, OP_INPUT, &req)?;
        sanitize_input_size(&mut sz);
        Ok(sz)
    }

    /// Records the viewer's advisory viewport dimensions (`input` `viewport`).
    pub fn input_viewport(
        &self,
        ctx: &Context,
        host: &str,
        session: &str,
        cols: u16,
        rows: u16,
    ) -> anyhow::Result<()> {
        let req = InputRequest {
            action: INPUT_VIEWPORT.to_string(),
            session: session.to_string(),
            cols,
            rows,
            ..Default::default()
        };
        self.call_unit(ctx, host, OP_INPUT, &req)
    }

    /// Closes `session` on `host` (`input` `close`).
    pub fn input_close(&self, ctx: &Context, host: &str, session: &str) -> anyhow::Result<()> {
        let req = InputRequest {
            action: INPUT_CLOSE.to_string(),
            session: session.to_string(),
            ..Default::default()
        };
        self.call_unit(ctx, host, OP_INPUT, &req)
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
        let min_timeout = if req.detach {
            DEFAULT_RPC_TIMEOUT
        } else {
            let requested = Duration::from_millis(req.timeout_ms);
            requested
                .saturating_add(Duration::from_secs(15))
                .max(SPAWN_TIMEOUT)
        };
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
        req: &agent_manage::Request,
    ) -> anyhow::Result<agent_manage::HostView> {
        let mut raw: serde_json::Value = self.call(ctx, host, OP_MANAGE, req)?;
        clean_json(&mut raw);
        let mut view: agent_manage::HostView = serde_json::from_value(raw)?;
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
        if view.messages.len() > agent_manage::MESSAGE_LINES_KEPT {
            let start = view.messages.len() - agent_manage::MESSAGE_LINES_KEPT;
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
        let Some(raw) = resp.data else {
            anyhow::bail!("empty {op} reply from host {}", quote(host));
        };
        let s = raw.get().trim();
        if s.is_empty() {
            anyhow::bail!("empty {op} reply from host {}", quote(host));
        }
        if s == "null" {
            return Ok(Out::default());
        }
        serde_json::from_str(s)
            .map_err(|e| anyhow::anyhow!("malformed {op} reply from host {}: {e}", quote(host)))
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
        let out = serde_json::from_str(s)
            .map_err(|e| anyhow::anyhow!("malformed {op} reply from host {}: {e}", quote(host)))?;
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

    fn send_rpc<Req: Serialize>(
        &self,
        ctx: &Context,
        host: &str,
        op: &str,
        req: &Req,
    ) -> anyhow::Result<RPCResponse> {
        validate_host(host)?;
        let data =
            serde_json::to_vec(req).map_err(|e| anyhow::anyhow!("encoding {op} request: {e}"))?;

        let (call_ctx, cancel) = Context::with_timeout(ctx, self.timeout);
        let res = self.nc.call_op(&call_ctx, host, op, data, self.timeout);
        cancel.cancel();
        let msg = res.map_err(|e| e.into_error(host, op, self.timeout))?;

        let resp: RPCResponse = serde_json::from_slice(&msg.data)
            .map_err(|e| anyhow::anyhow!("malformed {op} reply from host {}: {e}", quote(host)))?;
        if !resp.error.is_empty() {
            return Err(RemoteError {
                host: host.to_string(),
                op: op.to_string(),
                msg: clean(&resp.error),
            }
            .into());
        }
        Ok(resp)
    }
}

fn clean(s: &str) -> String {
    sanitize_terminal(s)
}

fn clean_single_line(s: &str) -> String {
    let mut out = String::with_capacity(s.len().min(MAX_INPUT_LEASE_BYTES));
    for c in s.chars() {
        if agent_base::util::is_disallowed_identity_char(c) {
            continue;
        }
        if out.len() + c.len_utf8() > MAX_INPUT_LEASE_BYTES {
            break;
        }
        out.push(c);
    }
    out
}

fn sanitize_input_size(sz: &mut InputSize) {
    if !sz.lease.is_empty() {
        sz.lease = clean_single_line(&sz.lease);
    }
    if let Some(owned) = &mut sz.owned {
        owned.message = clean(&owned.message);
        if let Some(owner) = &mut owned.owner {
            owner.client = clean_single_line(&owner.client);
        }
    }
}

/// Sanitizes every string in a JSON document, keys included.
pub(crate) fn clean_json(v: &mut serde_json::Value) {
    match v {
        serde_json::Value::String(s) => *s = clean(s),
        serde_json::Value::Array(a) => a.iter_mut().for_each(clean_json),
        serde_json::Value::Object(o) => {
            let old = std::mem::take(o);
            for (k, mut val) in old {
                clean_json(&mut val);
                o.insert(clean(&k), val);
            }
        }
        _ => {}
    }
}

/// Sanitizes `tool_input` both as raw text and — when it is JSON — inside every
/// decoded string value/key, so JSON-escaped control sequences (`\u001b]52;...`)
/// cannot survive into `formatToolInput` when the CLI decodes `tool_input`.
fn clean_tool_input(s: &str) -> String {
    let cleaned = clean(s);
    if cleaned.is_empty() {
        return cleaned;
    }
    if let Ok(mut val) = serde_json::from_str::<serde_json::Value>(&cleaned) {
        clean_json_value(&mut val);
        if let Ok(reencoded) = serde_json::to_string(&val) {
            return reencoded;
        }
    }
    cleaned
}

fn clean_json_value(v: &mut serde_json::Value) {
    match v {
        serde_json::Value::String(s) => *s = clean(s),
        serde_json::Value::Array(arr) => {
            for item in arr {
                clean_json_value(item);
            }
        }
        serde_json::Value::Object(map) => {
            let entries: Vec<(String, serde_json::Value)> = std::mem::take(map)
                .into_iter()
                .map(|(k, mut val)| {
                    clean_json_value(&mut val);
                    (clean(&k), val)
                })
                .collect();
            for (k, val) in entries {
                map.insert(k, val);
            }
        }
        _ => {}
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

fn clean_focus_event(ev: &mut FocusEvent) {
    ev.host = clean(&ev.host);
    ev.agent = clean(&ev.agent);
    ev.session = clean(&ev.session);
    ev.by = clean(&ev.by);
}

fn clean_fleet_agent(a: &mut FleetAgent) {
    a.name = clean(&a.name);
    a.session = clean(&a.session);
    a.spawned_by = clean(&a.spawned_by);
    a.backend = clean(&a.backend);
    a.model = clean(&a.model);
    a.effort = clean(&a.effort);
    a.status = clean(&a.status);
    a.end_reason = clean(&a.end_reason);
    a.detail = clean(&a.detail);
    a.session_id = clean(&a.session_id);
    a.session_name = clean(&a.session_name);
    a.cwd = clean(&a.cwd);
    a.cli_version = clean(&a.cli_version);
    for f in &mut a.flags {
        *f = clean(f);
    }
    for c in &mut a.children {
        clean_fleet_agent(c);
    }
}

fn clean_map(m: &BTreeMap<String, i64>) -> BTreeMap<String, i64> {
    m.iter().map(|(k, &v)| (clean(k), v)).collect()
}

fn clean_fleet_friction(f: &mut FleetFriction) {
    f.by_kind = clean_map(&f.by_kind);
}

fn clean_fleet_report(r: &mut FleetReport) {
    r.agents_by_status = clean_map(&r.agents_by_status);
    r.agents_by_backend = clean_map(&r.agents_by_backend);
    r.sessions_7d_by_harness = clean_map(&r.sessions_7d_by_harness);
    r.messages_per_day_7d = clean_map(&r.messages_per_day_7d);
    r.friction_open_by_kind = clean_map(&r.friction_open_by_kind);
    r.friction_resolved_by_kind = clean_map(&r.friction_resolved_by_kind);
    for s in &mut r.long_sessions {
        s.agent = clean(&s.agent);
        s.session_id = clean(&s.session_id);
        s.backend = clean(&s.backend);
    }
}

fn clean_fleet_host(h: &mut FleetHost) {
    h.host = clean(&h.host);
    h.build = clean(&h.build);
    h.build_revision = clean(&h.build_revision);
    h.error = clean(&h.error);
    for a in &mut h.agents {
        clean_fleet_agent(a);
    }
    if let Some(ref mut f) = h.focus {
        clean_focus_event(f);
    }
    for j in &mut h.jobs {
        j.script = clean(&j.script);
        j.by = clean(&j.by);
        j.unit = clean(&j.unit);
        j.memory_max = clean(&j.memory_max);
    }
    for ho in &mut h.handoffs {
        ho.agent = clean(&ho.agent);
        ho.path = clean(&ho.path);
        ho.error = clean(&ho.error);
    }
    if let Some(ref mut fr) = h.friction {
        clean_fleet_friction(fr);
    }
    if let Some(ref mut rep) = h.report {
        clean_fleet_report(rep);
    }
    for f in &mut h.findings {
        f.project = clean(&f.project);
        f.kind = clean(&f.kind);
        f.summary = clean(&f.summary);
        f.owner = clean(&f.owner);
    }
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
}
