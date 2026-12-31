//! Local bus session [`Conn`], [`connect_local`], query/get/liveliness
//! primitives, and error translation.

use std::os::unix::net::UnixStream;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
#[cfg(feature = "test-seams")]
use std::sync::{Condvar, Mutex};
use std::time::{Duration, Instant};

use agent_base::gostd::strconv::quote;
use agent_base::gostd::time::format_duration;
use zenoh::Wait;
use zenoh::query::ConsolidationMode;
use zenoh::sample::{Sample, SampleKind};

use crate::contract::{
    ErrNoBus, LOCAL_PROBE, LOCAL_RELOAD_TRUST, LOCAL_TRUSTED, ProbeRequest, ProbeResponse,
    ReloadTrustResponse, SUBJECT_ROOT, TrustedPeersResponse, subject_local, subject_rpc_from,
    validate_host,
};
use crate::daemon::BUS_URL_FILE;
use crate::runtime::{Context, ContextError, block_on};
use crate::zconfig;

use super::sanitize::clean;
use super::subscription::{
    AliveToken, AliveWatch, CallbackSubscription, Delivery, Entity, Msg, QueryableMatchWatch,
    SubscribeKey, Subscription,
};
use super::{
    AliveTimeoutError, LOCAL_CONNECT_TIMEOUT, NoRespondersError, QUEUE_CAPACITY, TimeoutError,
};

/// Bounds [`Conn::flush`].
const FLUSH_TIMEOUT: Duration = Duration::from_secs(10);

/// How long Zenoh keeps a get open past our own deadline, so that ours decides.
const GET_TIMEOUT_MARGIN: Duration = Duration::from_secs(1);

/// How `bus.url` starts when it names this host's bus: the local socket's
/// locator ([`zconfig::local_locator`]). Anything else is no bus.
const LOCAL_LOCATOR_PREFIX: &str = "unixsock-stream/";

/// Why [`Conn::reload_trust`] failed, so a caller can say what to do next.
#[derive(Debug)]
pub enum ReloadTrustError {
    /// Nothing answers `reload_trust`: this host's `agent-busd` predates it,
    /// and only a restart applies a trust change.
    Unanswered,
    /// No reply in time. `agent-busd` may still have applied the change.
    Timeout,
    /// `agent-busd` refused the reload and changed nothing (its error reply).
    Refused(String),
    /// The request or its reply failed on the way.
    Failed(anyhow::Error),
}

impl std::fmt::Display for ReloadTrustError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Unanswered => {
                f.write_str("this host's agent-busd doesn't answer reload_trust (older build)")
            }
            Self::Timeout => f.write_str(
                "bus: reload_trust timed out (agent-busd may still have applied it: agent bus status shows the trusted peers)",
            ),
            Self::Refused(msg) => write!(f, "bus: reload_trust: {msg}"),
            Self::Failed(e) => write!(f, "{e:#}"),
        }
    }
}

impl std::error::Error for ReloadTrustError {}

/// Why [`Conn::trusted_peers`] failed.
#[derive(Debug)]
pub enum TrustedPeersError {
    /// Nothing answers `local/trusted`: this host's `agent-busd` predates it.
    Unanswered,
    /// No reply in time.
    Timeout,
    /// The request or its reply failed.
    Failed(anyhow::Error),
}

impl std::fmt::Display for TrustedPeersError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Unanswered => {
                f.write_str("this host's agent-busd doesn't answer trusted (older build)")
            }
            Self::Timeout => f.write_str("bus: trusted peers query timed out"),
            Self::Failed(e) => write!(f, "{e:#}"),
        }
    }
}

impl std::error::Error for TrustedPeersError {}

/// Why a get ended without an answer.
pub(super) enum GetError {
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
    pub(super) fn into_error(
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

    #[cfg(test)]
    pub(crate) fn from_test_session(session: zenoh::Session, host: impl Into<String>) -> Self {
        let host: Arc<str> = Arc::from(host.into());
        Self {
            session,
            url: Arc::from("inproc://test"),
            caller: Arc::clone(&host),
            host,
        }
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
    pub(super) fn call_op(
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
        Ok(Subscription::from_zenoh(
            subs,
            rx,
            dropped,
            #[cfg(feature = "test-seams")]
            dropped_signal,
        ))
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
        Ok(AliveToken::new(token))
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
                Ok::<_, anyhow::Error>(QueryableMatchWatch::new(listener, querier))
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
                Ok::<_, anyhow::Error>(AliveWatch::new(sub))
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

    /// Asks this host's `agent-busd` (`subject_local(host, LOCAL_RELOAD_TRUST)`)
    /// to reload peer trust from `<bus_dir>/peers/*.json` live without restarting.
    pub fn reload_trust(&self, timeout: Duration) -> Result<ReloadTrustResponse, ReloadTrustError> {
        let key = subject_local(&self.host, LOCAL_RELOAD_TRUST);
        match self.get(&Context::background(), &key, Vec::new(), timeout) {
            Ok(msg) => serde_json::from_slice(&msg.data).map_err(|e| {
                ReloadTrustError::Failed(anyhow::anyhow!(
                    "decoding reload_trust reply: {}",
                    clean(&e.to_string())
                ))
            }),
            Err(GetError::Unanswered) => Err(ReloadTrustError::Unanswered),
            Err(GetError::Timeout) => Err(ReloadTrustError::Timeout),
            Err(GetError::Context(cerr)) => Err(ReloadTrustError::Failed(cerr.into())),
            Err(GetError::ErrorReply(msg)) => Err(ReloadTrustError::Refused(clean(&msg))),
            Err(GetError::Bus(e)) => Err(ReloadTrustError::Failed(e.context("bus: reload_trust"))),
        }
    }

    /// Queries this host's `agent-busd` (`subject_local(host, LOCAL_TRUSTED)`)
    /// for the peer host names currently applied in the live router and data plane, and the
    /// ones among them held to one way.
    pub fn trusted_peers(
        &self,
        timeout: Duration,
    ) -> Result<TrustedPeersResponse, TrustedPeersError> {
        let key = subject_local(&self.host, LOCAL_TRUSTED);
        match self.get(&Context::background(), &key, Vec::new(), timeout) {
            Ok(msg) => serde_json::from_slice::<TrustedPeersResponse>(&msg.data).map_err(|e| {
                TrustedPeersError::Failed(anyhow::anyhow!(
                    "decoding trusted reply: {}",
                    clean(&e.to_string())
                ))
            }),
            Err(GetError::Unanswered) => Err(TrustedPeersError::Unanswered),
            Err(GetError::Timeout) => Err(TrustedPeersError::Timeout),
            Err(GetError::Context(cerr)) => Err(TrustedPeersError::Failed(cerr.into())),
            Err(GetError::ErrorReply(msg)) => Err(TrustedPeersError::Failed(anyhow::anyhow!(
                "{}",
                clean(&msg)
            ))),
            Err(GetError::Bus(e)) => Err(TrustedPeersError::Failed(e.context("bus: trusted"))),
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

pub(super) fn liveliness_reply_error(
    key: &str,
    raw_msg: &str,
    partial_keys: Vec<String>,
) -> anyhow::Error {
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
