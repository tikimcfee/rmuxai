//! Target-host stream acceptor, shared incoming stream caps, and B1/B2/B3/B6 enforcement.

use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::os::fd::OwnedFd;
#[cfg(feature = "test-seams")]
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use crate::client::{
    AliveToken, CallbackSubscription, Conn, DEFAULT_RPC_TIMEOUT, Msg, SubscribeKey,
};
use crate::contract::{
    MAX_STREAMS_PER_CALLER, MAX_STREAMS_PER_HOST, OP_STREAM, STREAM_DIR_C2S, STREAM_DIR_S2C,
    STREAM_WINDOW, StreamOpenReply, StreamOpenRequest, host_of_key, stream_open_caller_of,
    stream_token_parts, subject_alive, subject_serves, subject_stream_data,
    subject_stream_open_any_caller, subject_stream_token, validate_host, validate_stream_id,
    validate_stream_service,
};
use crate::runtime::{CancelFn, Context, ContextError};

use super::channel::{PubMatch, RxState, declare_stream_publisher, declare_stream_subscriber};
use super::io::{StreamAbort, WakeSender, wake_pipe};
use super::pump::{PumpParts, PumpRole, run_stream_pump};
use super::{
    ResolvedService, ServiceResolver, SharedStreamCaps, SharedStreamSlotGuard, StreamErrorCode,
};

/// Maximum recently-deleted stream IDs remembered per caller by [`StreamTarget`]
/// to close the window where a caller crashes and its token `DELETE` arrives
/// before its `stream/open` query is registered without letting unrelated mesh
/// churn flush another caller's ring.
const RECENTLY_DELETED_PER_CALLER: usize = 64;
/// Maximum distinct callers tracked in [`StreamTarget`]'s deleted-token map.
const RECENTLY_DELETED_MAX_CALLERS: usize = 256;

/// Configuration for [`StreamTarget`].
#[derive(Debug, Clone)]
pub struct StreamTargetConfig {
    pub host: String,
    pub max_streams_per_host: usize,
    pub max_streams_per_caller: usize,
    pub window: u32,
    pub open_timeout: Duration,
    /// Whether `StreamTarget::start` immediately declares `rmux/<host>/serves/stream`
    /// after declaring `rmux/<host>/stream/open/*` (default `true`; tests can set
    /// `false` to verify B1 gating before calling [`StreamTarget::declare_serves_stream`]).
    pub declare_serves: bool,
    /// Optional shared incoming stream cap counter shared across Zenoh + QUIC (`I4`).
    /// When `None`, [`StreamTarget::start`] creates a standalone counter sized from
    /// `max_streams_per_host` / `max_streams_per_caller`.
    pub shared_caps: Option<Arc<SharedStreamCaps>>,
}

impl StreamTargetConfig {
    pub fn new(host: impl Into<String>) -> Self {
        Self {
            host: host.into(),
            max_streams_per_host: MAX_STREAMS_PER_HOST,
            max_streams_per_caller: MAX_STREAMS_PER_CALLER,
            window: STREAM_WINDOW,
            open_timeout: DEFAULT_RPC_TIMEOUT,
            declare_serves: true,
            shared_caps: None,
        }
    }
}

#[derive(Default)]
struct CallerDeletedRing {
    order: VecDeque<String>,
    set: HashSet<String>,
}

struct TargetRegistry {
    stopped: bool,
    active: HashMap<(String, String), StreamAbort>,
    by_caller_ids: HashMap<String, HashSet<String>>,
    /// Per-caller bounded FIFO rings of recently-deleted stream tokens so mesh
    /// churn from unrelated callers cannot evict an early DELETE (L6).
    deleted_by_caller: HashMap<String, CallerDeletedRing>,
    deleted_callers_order: VecDeque<String>,
    active_workers: usize,
    #[cfg(feature = "test-seams")]
    rx_states: HashMap<(String, String), Arc<RxState>>,
}

impl TargetRegistry {
    fn new() -> Self {
        Self {
            stopped: false,
            active: HashMap::new(),
            by_caller_ids: HashMap::new(),
            deleted_by_caller: HashMap::new(),
            deleted_callers_order: VecDeque::new(),
            active_workers: 0,
            #[cfg(feature = "test-seams")]
            rx_states: HashMap::new(),
        }
    }

    fn record_deleted_token(&mut self, caller: String, id: String) {
        if !self.deleted_by_caller.contains_key(&caller) {
            while self.deleted_callers_order.len() >= RECENTLY_DELETED_MAX_CALLERS {
                if let Some(old_caller) = self.deleted_callers_order.pop_front() {
                    self.deleted_by_caller.remove(&old_caller);
                }
            }
            self.deleted_callers_order.push_back(caller.clone());
            self.deleted_by_caller
                .insert(caller.clone(), CallerDeletedRing::default());
        }
        if let Some(ring) = self.deleted_by_caller.get_mut(&caller)
            && ring.set.insert(id.clone())
        {
            ring.order.push_back(id);
            while ring.order.len() > RECENTLY_DELETED_PER_CALLER {
                if let Some(old) = ring.order.pop_front() {
                    ring.set.remove(&old);
                }
            }
        }
    }

    fn is_deleted_token(&self, caller: &str, id: &str) -> bool {
        self.deleted_by_caller
            .get(caller)
            .is_some_and(|ring| ring.set.contains(id))
    }
}

struct TargetShared {
    cfg: StreamTargetConfig,
    conn: Conn,
    resolver: Arc<dyn ServiceResolver>,
    caps: Arc<SharedStreamCaps>,
    stop_ctx: Context,
    reg: Mutex<TargetRegistry>,
    workers_cv: Condvar,
    #[cfg(feature = "test-seams")]
    suppress_rst: Arc<AtomicBool>,
}

struct TargetSlotGuard {
    shared: Arc<TargetShared>,
    caller: String,
    stream_id: String,
    _cap_guard: SharedStreamSlotGuard,
}

impl Drop for TargetSlotGuard {
    fn drop(&mut self) {
        let mut reg = self.shared.reg.lock().unwrap_or_else(|e| e.into_inner());
        let key = (self.caller.clone(), self.stream_id.clone());
        reg.active.remove(&key);
        #[cfg(feature = "test-seams")]
        reg.rx_states.remove(&key);
        if let Some(ids) = reg.by_caller_ids.get_mut(&self.caller) {
            ids.remove(&self.stream_id);
            if ids.is_empty() {
                reg.by_caller_ids.remove(&self.caller);
            }
        }
    }
}

struct WorkerCountGuard {
    shared: Arc<TargetShared>,
}

impl Drop for WorkerCountGuard {
    fn drop(&mut self) {
        let mut reg = self.shared.reg.lock().unwrap_or_else(|e| e.into_inner());
        reg.active_workers = reg.active_workers.saturating_sub(1);
        if reg.active_workers == 0 {
            self.shared.workers_cv.notify_all();
        }
    }
}

/// Target-side stream server for one host: serves `rmux/<host>/stream/open/*`,
/// enforces B6 caps and B3 liveliness teardown, and advertises
/// `rmux/<host>/serves/stream` strictly after its queryable is ready (B1).
pub struct StreamTarget {
    shared: Arc<TargetShared>,
    stop_cancel: CancelFn,
    serves_token: Mutex<Option<AliveToken>>,
    open_sub: Mutex<Option<CallbackSubscription>>,
    watcher_thread: Mutex<Option<JoinHandle<()>>>,
}

impl StreamTarget {
    /// Starts serving incoming streams on `conn` using `resolver`.
    ///
    /// Strict B1 order: starts liveliness watcher -> declares `stream/open/*`
    /// queryable -> flushes router -> declares `serves/stream` (if enabled).
    pub fn start(
        conn: Conn,
        cfg: StreamTargetConfig,
        resolver: Arc<dyn ServiceResolver>,
    ) -> anyhow::Result<Self> {
        validate_host(&cfg.host)?;
        if cfg.window == 0 || cfg.window > STREAM_WINDOW {
            anyhow::bail!("invalid stream window {}", cfg.window);
        }

        let (stop_ctx, stop_cancel) = Context::with_cancel(&Context::background());
        let caps = cfg.shared_caps.clone().unwrap_or_else(|| {
            SharedStreamCaps::new(cfg.max_streams_per_host, cfg.max_streams_per_caller)
        });
        let shared = Arc::new(TargetShared {
            cfg: cfg.clone(),
            conn: conn.clone(),
            resolver,
            caps,
            stop_ctx: stop_ctx.clone(),
            reg: Mutex::new(TargetRegistry::new()),
            workers_cv: Condvar::new(),
            #[cfg(feature = "test-seams")]
            suppress_rst: Arc::new(AtomicBool::new(false)),
        });

        // 1. Subscribe to both host `alive` and per-stream `stream/<id>` liveliness
        //    on one FIFO subscription (B3: DELETE events only, never `alive_now`).
        let mut watch_sub = conn.subscribe_keys(&[
            SubscribeKey::Alive(subject_alive("*")),
            SubscribeKey::Alive(subject_stream_token("*", "*")),
        ])?;
        let watch_shared = Arc::clone(&shared);
        let watch_ctx = stop_ctx.clone();
        let watcher_thread = std::thread::Builder::new()
            .name("bus-stream-target-watch".to_string())
            .spawn(move || {
                while let Ok(msg) = watch_sub.next_msg_ctx(&watch_ctx) {
                    // L5: if any liveliness event was dropped, abort all active
                    // streams fail-closed so a missed DELETE can never leak one.
                    if watch_sub.take_dropped() {
                        let aborts: Vec<StreamAbort> = {
                            let reg = watch_shared.reg.lock().unwrap_or_else(|e| e.into_inner());
                            reg.active.values().cloned().collect()
                        };
                        for a in aborts {
                            a.trigger("liveliness_dropped");
                        }
                    }
                    if !msg.is_delete() {
                        continue;
                    }
                    if let Some((caller, stream_id)) = stream_token_parts(&msg.subject) {
                        let abort = {
                            let mut reg =
                                watch_shared.reg.lock().unwrap_or_else(|e| e.into_inner());
                            reg.record_deleted_token(caller.to_string(), stream_id.to_string());
                            reg.active
                                .get(&(caller.to_string(), stream_id.to_string()))
                                .cloned()
                        };
                        if let Some(a) = abort {
                            a.trigger("token_delete");
                        }
                        continue;
                    }
                    let host = host_of_key(&msg.subject, "alive");
                    if !host.is_empty() {
                        let aborts: Vec<StreamAbort> = {
                            let reg = watch_shared.reg.lock().unwrap_or_else(|e| e.into_inner());
                            reg.by_caller_ids
                                .get(host)
                                .map(|ids| {
                                    ids.iter()
                                        .filter_map(|id| {
                                            reg.active.get(&(host.to_string(), id.clone())).cloned()
                                        })
                                        .collect()
                                })
                                .unwrap_or_default()
                        };
                        for a in aborts {
                            a.trigger("alive_delete");
                        }
                    }
                }
            })
            .map_err(|e| anyhow::anyhow!("spawning stream target watcher: {e}"))?;

        // 2. Declare the `rmux/<host>/stream/open/*` queryable.
        let open_shared = Arc::clone(&shared);
        let open_sub = match conn.serve(&subject_stream_open_any_caller(&cfg.host), move |msg| {
            handle_target_open(&open_shared, msg);
        }) {
            Ok(s) => s,
            Err(e) => {
                stop_cancel.cancel();
                let _ = watcher_thread.join();
                return Err(e);
            }
        };

        // 3. Flush router so both liveliness sub and `stream/open/*` queryable
        //    are installed BEFORE advertising `serves/stream` (B1).
        if let Err(e) = conn.flush_timeout(cfg.open_timeout) {
            drop(open_sub);
            stop_cancel.cancel();
            let _ = watcher_thread.join();
            return Err(e);
        }

        // 4. Declare `rmux/<host>/serves/stream` strictly AFTER queryable is ready.
        let serves_token = if cfg.declare_serves {
            match conn.declare_alive(&subject_serves(&cfg.host, OP_STREAM)) {
                Ok(tok) => {
                    let _ = conn.flush_timeout(cfg.open_timeout);
                    Some(tok)
                }
                Err(e) => {
                    drop(open_sub);
                    stop_cancel.cancel();
                    let _ = watcher_thread.join();
                    return Err(e);
                }
            }
        } else {
            None
        };

        Ok(Self {
            shared,
            stop_cancel,
            serves_token: Mutex::new(serves_token),
            open_sub: Mutex::new(Some(open_sub)),
            watcher_thread: Mutex::new(Some(watcher_thread)),
        })
    }

    /// Declares `rmux/<host>/serves/stream` if not already held (used by tests
    /// verifying B1 readiness gating).
    #[doc(hidden)]
    pub fn declare_serves_stream(&self) -> anyhow::Result<()> {
        {
            let guard = self.serves_token.lock().unwrap_or_else(|e| e.into_inner());
            if guard.is_some() {
                return Ok(());
            }
        }
        let mut tok = Some(
            self.shared
                .conn
                .declare_alive(&subject_serves(&self.shared.cfg.host, OP_STREAM))?,
        );
        {
            let mut guard = self.serves_token.lock().unwrap_or_else(|e| e.into_inner());
            if !self.shared.stop_ctx.is_done() && guard.is_none() {
                *guard = tok.take();
            }
        }
        if let Some(mut extra) = tok {
            let _ = extra.undeclare();
            return Ok(());
        }
        self.shared
            .conn
            .flush_timeout(self.shared.cfg.open_timeout)?;
        Ok(())
    }

    /// Undeclares `rmux/<host>/serves/stream` immediately.
    #[doc(hidden)]
    pub fn undeclare_serves_stream(&self) -> anyhow::Result<()> {
        let tok = self
            .serves_token
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take();
        if let Some(mut tok) = tok {
            tok.undeclare()?;
            let _ = self.shared.conn.flush_timeout(self.shared.cfg.open_timeout);
        }
        Ok(())
    }

    /// Current active incoming stream count and breakdown by verified caller host
    /// (combined across Zenoh and QUIC when backed by [`SharedStreamCaps`]).
    pub fn counts(&self) -> (usize, BTreeMap<String, usize>) {
        self.shared.caps.counts()
    }

    /// Waits on `workers_cv` until all active incoming stream workers have
    /// exited and released their cap slots, or until `timeout` elapses.
    pub fn wait_idle(&self, timeout: Duration) -> bool {
        let deadline = Instant::now() + timeout;
        let mut reg = self.shared.reg.lock().unwrap_or_else(|e| e.into_inner());
        while reg.active_workers > 0 {
            let rem = deadline.saturating_duration_since(Instant::now());
            if rem.is_zero() {
                return false;
            }
            let (g, _) = self
                .shared
                .workers_cv
                .wait_timeout(reg, rem)
                .unwrap_or_else(|e| e.into_inner());
            reg = g;
        }
        true
    }

    /// Suppresses epilogue `0x04 RST` frames on target stream exits (`test-seams`
    /// hook verifying that `is_peer_gone()` alone does not close the caller and
    /// that a lost `RST` closes on `alive` / stream-token `DELETE`).
    #[cfg(feature = "test-seams")]
    #[doc(hidden)]
    pub fn set_suppress_rst(&self, suppress: bool) {
        self.shared.suppress_rst.store(suppress, Ordering::SeqCst);
    }

    /// Current userspace buffered bytes on a specific target stream (`test-seams`).
    #[cfg(feature = "test-seams")]
    #[doc(hidden)]
    pub fn max_buffered_bytes(&self) -> usize {
        let reg = self.shared.reg.lock().unwrap_or_else(|e| e.into_inner());
        reg.rx_states
            .values()
            .map(|r| r.buffered_bytes())
            .max()
            .unwrap_or(0)
    }

    /// Stops serving incoming streams cleanly: undeclares `serves/stream` first,
    /// then stops the queryable, aborts active streams, and joins all threads.
    pub fn stop(&self) {
        // 1. Undeclare `serves/stream` FIRST so peers stop dialing right away.
        let tok = self
            .serves_token
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take();
        if let Some(mut tok) = tok {
            let _ = tok.undeclare();
        }
        // 2. Undeclare `stream/open/*` queryable.
        let sub = self
            .open_sub
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take();
        if let Some(mut sub) = sub {
            let _ = sub.unsubscribe();
        }
        // 3. Mark stopped and abort every active stream.
        let aborts: Vec<StreamAbort> = {
            let mut reg = self.shared.reg.lock().unwrap_or_else(|e| e.into_inner());
            reg.stopped = true;
            reg.active.values().cloned().collect()
        };
        self.stop_cancel.cancel();
        for a in aborts {
            a.trigger("shutdown");
        }
        // 4. Join liveliness watcher and wait for all worker/pump threads.
        if let Some(t) = self
            .watcher_thread
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take()
        {
            let _ = t.join();
        }
        let mut reg = self.shared.reg.lock().unwrap_or_else(|e| e.into_inner());
        while reg.active_workers > 0 {
            reg = self
                .shared
                .workers_cv
                .wait(reg)
                .unwrap_or_else(|e| e.into_inner());
        }
    }
}

impl Drop for StreamTarget {
    fn drop(&mut self) {
        self.stop();
    }
}

fn send_open_reply(msg: &Msg, reply: &StreamOpenReply) {
    if !msg.wants_reply() {
        return;
    }
    if let Ok(bytes) = serde_json::to_vec(reply) {
        let _ = msg.respond(bytes);
    }
}

/// Reserved incoming stream handed off from the queryable callback to its dedicated
/// worker thread, bundling its RAII cap/worker guards with its B2 handshake state.
struct PendingTargetStream {
    shared: Arc<TargetShared>,
    msg: Msg,
    caller: String,
    req: StreamOpenRequest,
    wake_rd: OwnedFd,
    wake_tx: WakeSender,
    abort: StreamAbort,
    abort_ctx: Context,
    rx_state: Arc<RxState>,
    _slot_guard: TargetSlotGuard,
    _worker_guard: WorkerCountGuard,
}

impl PendingTargetStream {
    fn run(self) {
        let open_start = Instant::now();
        let host = &self.shared.cfg.host;
        let c2s_key = subject_stream_data(host, &self.caller, &self.req.stream_id, STREAM_DIR_C2S);
        let s2c_key = subject_stream_data(host, &self.caller, &self.req.stream_id, STREAM_DIR_S2C);

        // B2 step 2a: declare `c2s` subscriber BEFORE replying ok or waiting on `s2c`.
        let c2s_sub = match declare_stream_subscriber(
            &self.shared.conn,
            &c2s_key,
            Arc::clone(&self.rx_state),
        ) {
            Ok(s) => s,
            Err(e) => {
                send_open_reply(
                    &self.msg,
                    &StreamOpenReply::err(StreamErrorCode::BusDown.as_str(), format!("{e:#}")),
                );
                return;
            }
        };

        // B2 step 2b: connect local allowlisted service socket BEFORE replying ok.
        let resolved = match self
            .shared
            .resolver
            .connect(&self.caller, &self.req.service)
        {
            Ok(r) => r,
            Err(e) => {
                send_open_reply(&self.msg, &e.to_open_reply());
                return;
            }
        };
        let ResolvedService {
            stream: local_sock,
            on_close,
        } = resolved;

        // B2 step 2c: declare `s2c` publisher (`Priority::DataLow`, `CongestionControl::Block`)
        // and attach matching listener.
        let s2c_pub = match declare_stream_publisher(&self.shared.conn, &s2c_key) {
            Ok(p) => p,
            Err(e) => {
                if let Some(cb) = on_close {
                    cb("bus_down", open_start.elapsed());
                }
                send_open_reply(
                    &self.msg,
                    &StreamOpenReply::err(StreamErrorCode::BusDown.as_str(), format!("{e:#}")),
                );
                return;
            }
        };
        let mut pub_match = match PubMatch::attach(&s2c_pub, self.wake_tx) {
            Ok(m) => m,
            Err(e) => {
                if let Some(cb) = on_close {
                    cb("bus_down", open_start.elapsed());
                }
                send_open_reply(
                    &self.msg,
                    &StreamOpenReply::err(StreamErrorCode::BusDown.as_str(), format!("{e:#}")),
                );
                return;
            }
        };
        self.rx_state
            .notify_on_peer_terminal(pub_match.terminal_notifier());

        // Flush router so `c2s` subscriber is installed on our router before replying ok.
        if let Err(e) = self.shared.conn.flush_timeout(self.shared.cfg.open_timeout) {
            if let Some(cb) = on_close {
                cb("bus_down", open_start.elapsed());
            }
            send_open_reply(
                &self.msg,
                &StreamOpenReply::err(StreamErrorCode::BusDown.as_str(), format!("{e:#}")),
            );
            return;
        }

        // B2 step 2d: confirm caller's `s2c` subscriber is routed to us before replying
        // ok (0 extra wait when already present; closes 2-hop hub declaration overtaking).
        let (match_ctx, match_cancel) =
            Context::with_timeout(&self.abort_ctx, self.shared.cfg.open_timeout);
        let match_res = pub_match.wait_matched(&match_ctx);
        match_cancel.cancel();
        if let Err(cerr) = match_res {
            let (code, why) = match cerr {
                ContextError::DeadlineExceeded => (StreamErrorCode::Timeout, "open_timeout"),
                ContextError::Canceled => (StreamErrorCode::HostOffline, self.abort.reason()),
            };
            if let Some(cb) = on_close {
                cb(why, open_start.elapsed());
            }
            send_open_reply(
                &self.msg,
                &StreamOpenReply::err(
                    code.as_str(),
                    format!("caller s2c subscriber not ready: {why}"),
                ),
            );
            return;
        }

        // B2 step 2e: reply ok, then enter StreamPump on this thread.
        send_open_reply(&self.msg, &StreamOpenReply::ok(self.shared.cfg.window));
        drop(self.msg);

        let reason = run_stream_pump(
            PumpParts {
                role: PumpRole::Target,
                tx_pub: s2c_pub,
                pub_match,
                _rx_sub: c2s_sub,
                stream_token: None,
                rx_state: self.rx_state,
                wake_rd: self.wake_rd,
                abort: self.abort,
                abort_ctx: self.abort_ctx,
                peer_init_window: self.req.init_window.min(STREAM_WINDOW),
                rx_window_limit: self.shared.cfg.window,
                #[cfg(test)]
                loop_iters: None,
                #[cfg(test)]
                on_drain_mid: None,
                #[cfg(feature = "test-seams")]
                suppress_rst: Some(Arc::clone(&self.shared.suppress_rst)),
                #[cfg(all(test, not(feature = "test-seams")))]
                suppress_rst: None,
            },
            local_sock,
            Vec::new(),
        );

        if let Some(cb) = on_close {
            cb(reason, open_start.elapsed());
        }
    }
}

fn handle_target_open(shared: &Arc<TargetShared>, msg: Msg) {
    // 1. Verify caller strictly from the ACL-protected key.
    let caller = match stream_open_caller_of(&msg.subject) {
        Ok(c) => c.to_string(),
        Err(e) => {
            send_open_reply(
                &msg,
                &StreamOpenReply::err(StreamErrorCode::BadRequest.as_str(), format!("{e:#}")),
            );
            return;
        }
    };
    if caller.eq_ignore_ascii_case(&shared.cfg.host) {
        send_open_reply(
            &msg,
            &StreamOpenReply::err(
                StreamErrorCode::Local.as_str(),
                format!(
                    "dial the local service directly instead of streaming to self host {}",
                    shared.cfg.host
                ),
            ),
        );
        return;
    }

    // 2. Decode and validate request payload.
    let req: StreamOpenRequest = match serde_json::from_slice(&msg.data) {
        Ok(r) => r,
        Err(e) => {
            send_open_reply(
                &msg,
                &StreamOpenReply::err(
                    StreamErrorCode::BadRequest.as_str(),
                    format!("invalid stream open request: {e}"),
                ),
            );
            return;
        }
    };
    if let Err(e) = validate_stream_id(&req.stream_id) {
        send_open_reply(
            &msg,
            &StreamOpenReply::err(StreamErrorCode::BadRequest.as_str(), format!("{e:#}")),
        );
        return;
    }
    if let Err(e) = validate_stream_service(&req.service) {
        send_open_reply(
            &msg,
            &StreamOpenReply::err(StreamErrorCode::BadRequest.as_str(), format!("{e:#}")),
        );
        return;
    }
    if req.init_window == 0 || req.init_window > STREAM_WINDOW {
        send_open_reply(
            &msg,
            &StreamOpenReply::err(
                StreamErrorCode::BadRequest.as_str(),
                format!("init_window must be 1..={STREAM_WINDOW}"),
            ),
        );
        return;
    }

    // 3. Allocate wake pipe + abort handle and reserve cap slot atomically (B6).
    let (wake_rd, wake_tx) = match wake_pipe() {
        Ok(p) => p,
        Err(e) => {
            send_open_reply(
                &msg,
                &StreamOpenReply::err(
                    StreamErrorCode::Refused.as_str(),
                    format!("allocating stream wake pipe: {e}"),
                ),
            );
            return;
        }
    };
    let (abort, abort_ctx) = StreamAbort::new(&shared.stop_ctx, wake_tx.clone());
    let rx_state = RxState::new(shared.cfg.window, wake_tx.clone());

    // L1: build any rejection reply under the registry lock, send outside it.
    let reserved = {
        let mut reg = shared.reg.lock().unwrap_or_else(|e| e.into_inner());
        let key = (caller.clone(), req.stream_id.clone());
        if reg.stopped {
            Err(StreamOpenReply::err(
                StreamErrorCode::BusDown.as_str(),
                "stream target stopping",
            ))
        } else if reg.is_deleted_token(&caller, &req.stream_id) {
            Err(StreamOpenReply::err(
                StreamErrorCode::HostOffline.as_str(),
                "caller stream token already closed",
            ))
        } else if reg.active.contains_key(&key) {
            Err(StreamOpenReply::err(
                StreamErrorCode::Refused.as_str(),
                "duplicate stream id already open",
            ))
        } else {
            match shared.caps.try_acquire(&caller) {
                Err(err) => Err(err.to_open_reply()),
                Ok(cap_guard) => {
                    reg.active.insert(key.clone(), abort.clone());
                    #[cfg(feature = "test-seams")]
                    reg.rx_states.insert(key, Arc::clone(&rx_state));
                    reg.by_caller_ids
                        .entry(caller.clone())
                        .or_default()
                        .insert(req.stream_id.clone());
                    reg.active_workers += 1;
                    Ok((
                        TargetSlotGuard {
                            shared: Arc::clone(shared),
                            caller: caller.clone(),
                            stream_id: req.stream_id.clone(),
                            _cap_guard: cap_guard,
                        },
                        WorkerCountGuard {
                            shared: Arc::clone(shared),
                        },
                    ))
                }
            }
        }
    };
    let (slot_guard, worker_guard) = match reserved {
        Ok(guards) => guards,
        Err(reply) => {
            send_open_reply(&msg, &reply);
            return;
        }
    };

    // 4. Run B2 open handshake + StreamPump on one dedicated stream thread
    //    (bounded by max_streams_per_host, so the queryable callback never stalls).
    let short_id: String = req.stream_id.chars().take(8).collect();
    let pending = PendingTargetStream {
        shared: Arc::clone(shared),
        msg,
        caller,
        req,
        wake_rd,
        wake_tx,
        abort,
        abort_ctx,
        rx_state,
        _slot_guard: slot_guard,
        _worker_guard: worker_guard,
    };
    if let Err(e) = std::thread::Builder::new()
        .name(format!("bus-stream-in-{short_id}"))
        .spawn(move || pending.run())
    {
        // Note: on spawn failure, `pending` (carrying `_slot_guard` and
        // `_worker_guard`) was moved into the closure and dropped when `spawn`
        // returned `Err`, releasing the slot.
        let _ = e;
    }
}
