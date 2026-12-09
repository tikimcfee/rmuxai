//! Monotonic per-host version counter and FIFO self-host event funnel.
//!
//! Each `agent bus run` process owns one [`HostVersionState`] with a random
//! `bus_instance` UUID v4 and a monotonic `host_ver` starting at `1`.
//! [`HostVersionFunnel`] subscribes on a single FIFO Zenoh subscription to
//! every event key published for its own host:
//!
//! - `rmux/<host>/agent/*/status`
//! - `rmux/<host>/agent/*/lifecycle`
//! - `rmux/<host>/focus`
//! - `rmux/<host>/focus/*`
//! - `rmux/<host>/message`
//! - `rmux/<host>/session`
//! - `rmux/<host>/changed`
//!
//! Every delivered event increments `host_ver` by 1 and runs the optional
//! `on_bump` hook (used by `agent bus run` to invalidate `RpcServer`'s
//! `OP_MANAGE` reply cache without coupling `HostVersionState` to
//! `ReplyCache.generation`). An optional [`StoreBackstop`] lets the same
//! single funnel controller observe SQLite `store_meta.seq` advances woken by
//! an OS file watcher so a CLI killed between commit and exit flush (or one
//! whose bus connect fails) cannot leave `host_ver` behind the store.
//! No timers, sleeps, or polling loops are used.

use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, mpsc};
use std::time::Duration;
#[cfg(any(test, feature = "test-seams"))]
use std::time::Instant;

use anyhow::Context as _;
use uuid::Uuid;

use crate::client::{Conn, Msg, SubscribeKey, Subscription};
use crate::contract::{
    CHANGED_AGENTS, CHANGED_DECISIONS, CHANGED_FINDINGS, CHANGED_FLEET, CHANGED_FRICTION,
    CHANGED_JOBS, CHANGED_PRACTICE, CHANGED_RESTART, CHANGED_SESSIONS, CHANGED_STATE,
    CHANGED_STORE, CHANGED_TASKS, ChangedEvent, subject_all_status, subject_changed,
    subject_client_focus, subject_focus, subject_lifecycle, subject_message, subject_session,
    validate_host,
};
use crate::events::decode_changed_event;
use crate::runtime::{CancelFn, Context, block_on};

/// Bounds the initial subscription flush so `agent-busd` registers all seven
/// own-host event keys before [`HostVersionFunnel::start`] returns.
const SUBSCRIBE_FLUSH_TIMEOUT: Duration = Duration::from_secs(2);

/// Bounds how long [`HostVersionFunnel::stop`] waits for the worker thread
/// after canceling its context.
const STOP_WAIT: Duration = Duration::from_secs(2);

/// Event delivered synchronously to [`BumpHook`] on the FIFO funnel thread
/// immediately before each `host_ver` increment so manage-cache invalidation
/// precedes visibility of the new `host_ver`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct VersionBump {
    /// New monotonic `host_ver` about to be published by this bump.
    pub host_ver: u64,
    /// True when the event (or a queue overflow) can change an `OP_MANAGE`
    /// [`agent_wire::HostView`] reply and should invalidate the manage reply
    /// cache.
    pub invalidates_manage: bool,
}

/// Callback invoked synchronously on the FIFO funnel thread immediately before
/// each `host_ver` increment.
pub type BumpHook = Arc<dyn Fn(VersionBump) + Send + Sync>;

/// One own-host event fanned out by [`HostVersionFunnel`] strictly after any
/// [`BumpHook`] (such as `OP_MANAGE` cache invalidation) finishes and
/// [`HostVersionState`] advances.
#[derive(Debug, Clone)]
pub struct FunnelEvent {
    pub bus_instance: String,
    pub host_ver: u64,
    pub event: agent_wire::KindedEvent,
}

/// Callback registered on [`FunnelFanout`]. Invoked synchronously on the FIFO
/// funnel thread after `host_ver` advances; must be non-blocking (for example,
/// enqueue into a bounded buffer and write 1 byte to a wake pipe).
pub type FunnelListener = Arc<dyn Fn(&FunnelEvent) + Send + Sync>;

struct FunnelFanoutInner {
    next_id: AtomicU64,
    listeners: Mutex<HashMap<u64, FunnelListener>>,
}

/// Cloneable registry of post-bump own-host event listeners owned by
/// [`HostVersionFunnel`].
#[derive(Clone)]
pub struct FunnelFanout {
    inner: Arc<FunnelFanoutInner>,
}

/// Unregisters a listener from [`FunnelFanout`] when dropped.
pub struct FunnelGuard {
    inner: Arc<FunnelFanoutInner>,
    id: u64,
}

impl Drop for FunnelGuard {
    fn drop(&mut self) {
        self.inner
            .listeners
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&self.id);
    }
}

impl FunnelFanout {
    /// Creates an empty fan-out registry (public under `test-seams` so tests
    /// can register listeners before starting a pre-filled bounded funnel).
    #[cfg(feature = "test-seams")]
    #[doc(hidden)]
    pub fn new() -> Self {
        Self::new_inner()
    }

    fn new_inner() -> Self {
        Self {
            inner: Arc::new(FunnelFanoutInner {
                next_id: AtomicU64::new(1),
                listeners: Mutex::new(HashMap::new()),
            }),
        }
    }

    /// Registers `listener` to receive every subsequent own-host [`FunnelEvent`]
    /// strictly after `host_ver` advances. Dropping the returned [`FunnelGuard`]
    /// unregisters it.
    pub fn register(&self, listener: FunnelListener) -> FunnelGuard {
        let id = self.inner.next_id.fetch_add(1, Ordering::Relaxed);
        self.inner
            .listeners
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(id, listener);
        FunnelGuard {
            inner: Arc::clone(&self.inner),
            id,
        }
    }

    fn emit(&self, ev: &FunnelEvent) {
        let snapshot: Vec<FunnelListener> = self
            .inner
            .listeners
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .values()
            .cloned()
            .collect();
        for cb in snapshot {
            cb(ev);
        }
    }
}

/// Live health of a [`HostVersionFunnel`], readable from `agent bus status`.
#[derive(Clone)]
pub struct FunnelStatus {
    inner: Arc<(Mutex<Option<String>>, Condvar)>,
}

impl FunnelStatus {
    fn new() -> Self {
        Self {
            inner: Arc::new((Mutex::new(None), Condvar::new())),
        }
    }

    fn set_stopped(&self, reason: String) {
        let (lock, cvar) = &*self.inner;
        let mut guard = lock.lock().unwrap_or_else(|e| e.into_inner());
        *guard = Some(reason);
        cvar.notify_all();
    }

    /// `"running"` while healthy, or `"stopped: <reason>"` if the subscription
    /// ended unexpectedly.
    pub fn label(&self) -> String {
        let (lock, _) = &*self.inner;
        match lock.lock().unwrap_or_else(|e| e.into_inner()).as_deref() {
            None => "running".to_string(),
            Some(reason) => format!("stopped: {reason}"),
        }
    }

    /// True while no unexpected subscription failure has been recorded.
    pub fn is_running(&self) -> bool {
        let (lock, _) = &*self.inner;
        lock.lock().unwrap_or_else(|e| e.into_inner()).is_none()
    }

    /// Waits on a condition variable until the funnel records an unexpected
    /// stop or `timeout` elapses, returning the reason if stopped.
    #[cfg(any(test, feature = "test-seams"))]
    #[doc(hidden)]
    pub fn wait_stopped(&self, timeout: Duration) -> Option<String> {
        let (lock, cvar) = &*self.inner;
        let deadline = Instant::now() + timeout;
        let mut guard = lock.lock().unwrap_or_else(|e| e.into_inner());
        while guard.is_none() {
            let Some(rem) = deadline.checked_duration_since(Instant::now()) else {
                break;
            };
            let (next, res) = cvar
                .wait_timeout(guard, rem)
                .unwrap_or_else(|e| e.into_inner());
            guard = next;
            if res.timed_out() {
                break;
            }
        }
        guard.clone()
    }
}

/// Per-bus-instance monotonic host state version `(bus_instance, host_ver)`.
///
/// `bus_instance` is a random UUID v4 chosen once per `agent bus run` process
/// lifetime; `host_ver` starts at `1` and increments monotonically on every
/// own-host bus event delivered to [`HostVersionFunnel`].
pub struct HostVersionState {
    bus_instance: String,
    host_ver: AtomicU64,
    #[cfg(any(test, feature = "test-seams"))]
    notify: (Mutex<u64>, Condvar),
}

impl HostVersionState {
    /// Creates a fresh version state with a random UUID v4 `bus_instance` and
    /// `host_ver == 1`.
    pub fn new() -> Self {
        Self {
            bus_instance: Uuid::new_v4().to_string(),
            host_ver: AtomicU64::new(1),
            #[cfg(any(test, feature = "test-seams"))]
            notify: (Mutex::new(1), Condvar::new()),
        }
    }

    /// Random UUID v4 identifying this `agent bus run` process lifetime.
    pub fn bus_instance(&self) -> &str {
        &self.bus_instance
    }

    /// Current monotonic `host_ver` (`>= 1`).
    pub fn host_ver(&self) -> u64 {
        self.host_ver.load(Ordering::Acquire)
    }

    /// Captures `(bus_instance, host_ver)` for stamping onto a snapshot before
    /// reading SQLite.
    pub fn snapshot(&self) -> (String, u64) {
        (self.bus_instance.clone(), self.host_ver())
    }

    /// Monotonically advances `host_ver` by 1 and returns the new version.
    ///
    /// Production callers must not bump directly: [`HostVersionFunnel`] is the
    /// sole writer.
    pub(crate) fn bump_inner(&self) -> u64 {
        #[cfg(any(test, feature = "test-seams"))]
        {
            let (lock, cvar) = &self.notify;
            let mut guard = lock.lock().unwrap_or_else(|e| e.into_inner());
            let next = self.host_ver.fetch_add(1, Ordering::AcqRel) + 1;
            *guard = next;
            cvar.notify_all();
            next
        }
        #[cfg(not(any(test, feature = "test-seams")))]
        {
            self.host_ver.fetch_add(1, Ordering::AcqRel) + 1
        }
    }

    /// Test-only seam to advance `host_ver` without a live funnel.
    #[cfg(any(test, feature = "test-seams"))]
    #[doc(hidden)]
    pub fn bump(&self) -> u64 {
        self.bump_inner()
    }

    /// Waits on a condition variable until `host_ver >= min_ver` or `timeout`
    /// elapses, returning the observed version. Strictly test support — not
    /// compiled into non-test production builds.
    #[cfg(any(test, feature = "test-seams"))]
    #[doc(hidden)]
    pub fn wait_ver(&self, min_ver: u64, timeout: Duration) -> u64 {
        let (lock, cvar) = &self.notify;
        let deadline = Instant::now() + timeout;
        let mut guard = lock.lock().unwrap_or_else(|e| e.into_inner());
        while *guard < min_ver {
            let Some(rem) = deadline.checked_duration_since(Instant::now()) else {
                break;
            };
            let (next, res) = cvar
                .wait_timeout(guard, rem)
                .unwrap_or_else(|e| e.into_inner());
            guard = next;
            if res.timed_out() {
                break;
            }
        }
        *guard
    }
}

impl Default for HostVersionState {
    fn default() -> Self {
        Self::new()
    }
}

impl std::fmt::Debug for HostVersionState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HostVersionState")
            .field("bus_instance", &self.bus_instance)
            .field("host_ver", &self.host_ver())
            .finish()
    }
}

/// The exact seven own-host Zenoh event keys subscribed by [`HostVersionFunnel`].
///
/// Mirrors `zconfig::events_of(host)` with pairwise-disjoint key expressions so
/// every published own-host event is delivered once.
pub fn own_host_version_keys(host: &str) -> Vec<SubscribeKey> {
    vec![
        SubscribeKey::Put(subject_all_status(host)),
        SubscribeKey::Put(subject_lifecycle(host, "*")),
        SubscribeKey::Put(subject_focus(host)),
        SubscribeKey::Put(subject_client_focus(host, "*")),
        SubscribeKey::Put(subject_message(host)),
        SubscribeKey::Put(subject_session(host)),
        SubscribeKey::Put(subject_changed(host)),
    ]
}

/// Atomic snapshot of the local SQLite store's monotonic total write sequence
/// (`store_meta.seq`) and per-slice write sequences (`store_slice_seq`).
///
/// Defined in `agent-bus` so `agent-bus` remains decoupled from `agent-store`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct StoreSeqSnapshot {
    /// Total monotonic write sequence (`store_meta.seq`).
    pub total: i64,
    /// Per-slice monotonic write sequences (`slice -> seq`). Empty on pre-v2
    /// stores lacking `store_slice_seq` (triggers fallback [`CHANGED_STORE`]).
    pub slices: BTreeMap<String, i64>,
}

impl StoreSeqSnapshot {
    /// Convenience constructor for a legacy scalar-only snapshot (empty
    /// `slices`, triggering [`CHANGED_STORE`] fallback).
    pub fn total_only(total: i64) -> Self {
        Self {
            total,
            slices: BTreeMap::new(),
        }
    }
}

/// Callback reading the local SQLite store's monotonic write sequence snapshot
/// (`store_meta.seq` + `store_slice_seq`). Returns `Ok(None)` when a
/// pre-migration store lacks `store_meta`.
pub type ReadStoreSeq = Arc<dyn Fn() -> anyhow::Result<Option<StoreSeqSnapshot>> + Send + Sync>;

/// Non-blocking callback invoked on the funnel thread when an own-host Zenoh
/// event arrives so an OS store watcher with a pending timed-out barrier can
/// re-run its barrier on the watcher thread without any timer.
pub type RetryBarrierHook = Arc<dyn Fn() + Send + Sync>;

/// Live health state of the store backstop's `store_meta.seq` reader,
/// surfaced alongside watcher health in `agent bus status`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StoreReaderState {
    /// Reading `store_meta.seq` cleanly.
    Running,
    /// Store lacks `store_meta` (pre-migration store); backstop is inert.
    Inert,
    /// `read_seq` returned an error.
    Error(String),
}

/// Callback invoked whenever the store backstop reader's [`StoreReaderState`]
/// changes.
pub type StoreReaderStateHook = Arc<dyn Fn(StoreReaderState) + Send + Sync>;

/// Synchronous, cloneable wake handle handed to an OS store-file watcher.
///
/// Calling [`StoreWake::notify`] is wait-free, naturally coalesces bursts into
/// one pending check, and keeps Tokio types private to `agent-bus`.
#[derive(Clone)]
pub struct StoreWake {
    tx: tokio::sync::mpsc::Sender<()>,
}

impl StoreWake {
    /// Signals [`HostVersionFunnel`] to re-read `store_meta.seq`.
    pub fn notify(&self) {
        let _ = self.tx.try_send(());
    }
}

/// Decoupled store-level backstop wired into [`HostVersionFunnel`].
///
/// `agent-bus` does not depend on `agent-store`; callers construct this pair
/// from a read-only sequence snapshot reader and pass the [`StoreWake`] handle
/// to their OS file watcher.
pub struct StoreBackstop {
    read_seq: ReadStoreSeq,
    wake_rx: tokio::sync::mpsc::Receiver<()>,
    on_state: Option<StoreReaderStateHook>,
    on_retry_barrier: Option<RetryBarrierHook>,
}

impl StoreBackstop {
    /// Creates a `(StoreBackstop, StoreWake)` pair backed by `read_seq`.
    pub fn new(read_seq: ReadStoreSeq) -> (Self, StoreWake) {
        let (tx, wake_rx) = tokio::sync::mpsc::channel(1);
        (
            Self {
                read_seq,
                wake_rx,
                on_state: None,
                on_retry_barrier: None,
            },
            StoreWake { tx },
        )
    }

    /// Attaches a status hook notified whenever the seq reader transitions
    /// between [`StoreReaderState::Running`], [`StoreReaderState::Inert`], and
    /// [`StoreReaderState::Error`].
    pub fn with_state_hook(mut self, hook: StoreReaderStateHook) -> Self {
        self.on_state = Some(hook);
        self
    }

    /// Attaches a non-blocking barrier-retry hook invoked on own-host Zenoh
    /// events so a timed-out watcher barrier retries event-driven without any
    /// timer.
    pub fn with_retry_barrier(mut self, hook: RetryBarrierHook) -> Self {
        self.on_retry_barrier = Some(hook);
        self
    }
}

/// Single-threaded FIFO Zenoh subscriber that advances [`HostVersionState`] on
/// every own-host state/change event (and optional [`StoreBackstop`] wakeups).
pub struct HostVersionFunnel {
    cancel: CancelFn,
    done: Mutex<Option<mpsc::Receiver<()>>>,
    stopped: AtomicBool,
    status: FunnelStatus,
    fanout: FunnelFanout,
}

impl HostVersionFunnel {
    /// Subscribes to all seven own-host event keys, flushes the registration
    /// to `agent-busd`, and spawns the FIFO funnel thread.
    pub fn start(
        nc: &Conn,
        host: &str,
        state: Arc<HostVersionState>,
        on_bump: Option<BumpHook>,
    ) -> anyhow::Result<Self> {
        Self::start_with_backstop(nc, host, state, on_bump, None)
    }

    /// Like [`Self::start`], also wiring an optional [`StoreBackstop`].
    ///
    /// Callers must arm their OS file watcher **before** calling this method:
    /// initial `seen_store_seq` is snapshotted synchronously here after the
    /// Zenoh subscription flush and before returning, so every SQLite commit
    /// occurring after startup is guaranteed to be observed.
    pub fn start_with_backstop(
        nc: &Conn,
        host: &str,
        state: Arc<HostVersionState>,
        on_bump: Option<BumpHook>,
        backstop: Option<StoreBackstop>,
    ) -> anyhow::Result<Self> {
        validate_host(host)?;
        let keys = own_host_version_keys(host);
        let sub = nc
            .subscribe_keys(&keys)
            .context("subscribing host version funnel to own-host events")?;
        nc.flush_timeout(SUBSCRIBE_FLUSH_TIMEOUT)
            .context("flushing host version funnel subscriptions")?;
        Self::spawn_funnel(
            host,
            sub,
            state,
            on_bump,
            FunnelFanout::new_inner(),
            backstop,
        )
    }

    /// Test-only seam that runs the funnel on a pre-created [`Subscription`]
    /// (for example a bounded-capacity subscription to deterministically test
    /// overflow handling or subscription closure without sleeps).
    #[cfg(feature = "test-seams")]
    #[doc(hidden)]
    pub fn start_with_sub(
        host: &str,
        sub: Subscription,
        state: Arc<HostVersionState>,
        on_bump: Option<BumpHook>,
    ) -> anyhow::Result<Self> {
        validate_host(host)?;
        Self::spawn_funnel(host, sub, state, on_bump, FunnelFanout::new_inner(), None)
    }

    /// Test-only seam like [`Self::start_with_sub`] taking a pre-created
    /// [`FunnelFanout`] so listeners can be registered before draining a
    /// pre-populated bounded subscription.
    #[cfg(feature = "test-seams")]
    #[doc(hidden)]
    pub fn start_with_sub_and_fanout(
        host: &str,
        sub: Subscription,
        state: Arc<HostVersionState>,
        on_bump: Option<BumpHook>,
        fanout: FunnelFanout,
    ) -> anyhow::Result<Self> {
        validate_host(host)?;
        Self::spawn_funnel(host, sub, state, on_bump, fanout, None)
    }

    /// Test-only seam taking both a pre-created [`FunnelFanout`] and a
    /// [`StoreBackstop`] for deterministic backstop tests without sleeps.
    #[cfg(any(test, feature = "test-seams"))]
    #[doc(hidden)]
    pub fn start_with_sub_fanout_and_backstop(
        host: &str,
        sub: Subscription,
        state: Arc<HostVersionState>,
        on_bump: Option<BumpHook>,
        fanout: FunnelFanout,
        backstop: Option<StoreBackstop>,
    ) -> anyhow::Result<Self> {
        validate_host(host)?;
        Self::spawn_funnel(host, sub, state, on_bump, fanout, backstop)
    }

    fn spawn_funnel(
        host: &str,
        mut sub: Subscription,
        state: Arc<HostVersionState>,
        on_bump: Option<BumpHook>,
        fanout: FunnelFanout,
        backstop: Option<StoreBackstop>,
    ) -> anyhow::Result<Self> {
        let host_owned = host.to_string();
        let prefix = format!("rmux/{host}/");
        // Snapshot the store's initial write sequence synchronously BEFORE
        // returning so any commit made immediately after `start_with_backstop`
        // returns is strictly newer than `seen_store_seq`.
        let (initial_seq, initial_reader_state) = match backstop.as_ref().map(|b| (b.read_seq)()) {
            Some(Ok(Some(seq))) => (Some(seq), Some(StoreReaderState::Running)),
            Some(Ok(None)) => (None, Some(StoreReaderState::Inert)),
            Some(Err(e)) => {
                let reason = format!("{e:#}");
                eprintln!("agent bus: initial store backstop seq read failed: {reason}");
                (None, Some(StoreReaderState::Error(reason)))
            }
            None => (None, None),
        };
        if let (Some(b), Some(st)) = (backstop.as_ref(), initial_reader_state.as_ref())
            && let Some(hook) = b.on_state.as_ref()
        {
            hook(st.clone());
        }
        let status = FunnelStatus::new();
        let status_bg = status.clone();
        let fanout_bg = fanout.clone();
        let (ctx, cancel) = Context::with_cancel(&Context::background());
        let (done_tx, done_rx) = mpsc::channel();
        let thread = std::thread::Builder::new()
            .name("agent-bus-host-ver".to_string())
            .spawn(move || {
                run_funnel(
                    &ctx,
                    &host_owned,
                    &prefix,
                    &mut sub,
                    &state,
                    on_bump.as_ref(),
                    &fanout_bg,
                    &status_bg,
                    backstop,
                    initial_seq,
                    initial_reader_state,
                );
                let _ = sub.unsubscribe();
                let _ = done_tx.send(());
            });
        if let Err(e) = thread {
            cancel.cancel();
            return Err(anyhow::anyhow!("starting host version funnel thread: {e}"));
        }
        Ok(Self {
            cancel,
            done: Mutex::new(Some(done_rx)),
            stopped: AtomicBool::new(false),
            status,
            fanout,
        })
    }

    /// Cloneable handle reporting `"running"` or `"stopped: <reason>"`.
    pub fn status_handle(&self) -> FunnelStatus {
        self.status.clone()
    }

    /// Cloneable fan-out registry emitting decoded own-host [`FunnelEvent`]s
    /// strictly after `host_ver` bumps and `on_bump` completes.
    pub fn fanout(&self) -> FunnelFanout {
        self.fanout.clone()
    }

    /// `"running"` while healthy, or `"stopped: <reason>"` if the subscription
    /// ended unexpectedly.
    pub fn status_label(&self) -> String {
        self.status.label()
    }

    /// Cancels the funnel subscription and waits briefly for its worker thread
    /// to unsubscribe and exit. Idempotent.
    pub fn stop(&self) {
        if self.stopped.swap(true, Ordering::AcqRel) {
            return;
        }
        self.cancel.cancel();
        let done = self.done.lock().unwrap_or_else(|e| e.into_inner()).take();
        if let Some(rx) = done {
            let _ = rx.recv_timeout(STOP_WAIT);
        }
    }
}

impl Drop for HostVersionFunnel {
    fn drop(&mut self) {
        self.stop();
    }
}

/// Returns whether a bus event delivered to [`HostVersionFunnel`] can affect
/// an `OP_MANAGE` (`HostView`) reply.
///
/// `HostView`'s `Slice::Data` counts every SQLite table (`table_counts()` and
/// `db_bytes`), so `agent/*/status`, `agent/*/lifecycle`, `message`, `session`,
/// `focus`, `focus/*`, and every `changed` kind that writes a counted table or
/// `HostView` slice (`friction`, `roster`, `history`, `tasks`, `decisions`,
/// `usage`, `practice`, `sessions`, `data`, `jobs`, `findings`, `state`)
/// invalidate the reply cache. Only `changed(restart)` (a pure in-memory
/// turn-boundary phase broadcast) bumps `host_ver` without invalidating the
/// manage reply cache. Malformed `changed` payloads fail safe by returning
/// `true`.
pub(crate) fn event_invalidates_manage(prefix: &str, msg: &Msg) -> bool {
    let Some(rest) = msg.subject.strip_prefix(prefix) else {
        return true;
    };
    if rest == "changed" {
        let Ok(ev) = decode_changed_event(msg) else {
            return true;
        };
        return ev.what.as_str() != CHANGED_RESTART;
    }
    true
}

/// Which per-slice counter(s) an own-host Zenoh event may absorb from
/// `store_slice_seq` into `SeenStoreSeq`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum AbsorbedSlices {
    None,
    One(&'static str),
    All,
}

/// Returns which tracked slice counter(s) a delivered own-host Zenoh event
/// corresponds to so its preceding SQLite write is absorbed without double
/// bumping, while leaving all other slices unabsorbed so concurrent killed
/// writers in other slices are never shadowed.
///
/// Events that do not write a tracked table (`changed(restart)`,
/// `changed(usage)`, `changed(history)`,
/// `changed(roster)`, `changed(data)`) and malformed `changed` payloads return
/// [`AbsorbedSlices::None`].
pub(crate) fn event_absorbed_slices(prefix: &str, msg: &Msg) -> AbsorbedSlices {
    let Some(rest) = msg.subject.strip_prefix(prefix) else {
        return AbsorbedSlices::None;
    };
    if rest == "changed" {
        let Ok(ev) = decode_changed_event(msg) else {
            return AbsorbedSlices::None;
        };
        return match ev.what.as_str() {
            CHANGED_AGENTS | CHANGED_STATE => AbsorbedSlices::One(CHANGED_AGENTS),
            CHANGED_SESSIONS => AbsorbedSlices::One(CHANGED_SESSIONS),
            CHANGED_FRICTION => AbsorbedSlices::One(CHANGED_FRICTION),
            CHANGED_TASKS => AbsorbedSlices::One(CHANGED_TASKS),
            CHANGED_DECISIONS => AbsorbedSlices::One(CHANGED_DECISIONS),
            CHANGED_JOBS => AbsorbedSlices::One(CHANGED_JOBS),
            CHANGED_FINDINGS => AbsorbedSlices::One(CHANGED_FINDINGS),
            CHANGED_FLEET => AbsorbedSlices::One(CHANGED_FLEET),
            CHANGED_PRACTICE => AbsorbedSlices::One(CHANGED_PRACTICE),
            CHANGED_STORE => AbsorbedSlices::All,
            _ => AbsorbedSlices::None,
        };
    }
    if rest == "session" {
        return AbsorbedSlices::One(CHANGED_SESSIONS);
    }
    if rest == "focus" || rest.starts_with("focus/") {
        return AbsorbedSlices::One(CHANGED_FLEET);
    }
    AbsorbedSlices::One(CHANGED_AGENTS)
}

#[derive(Debug, Default)]
struct SeenStoreSeq {
    total: Option<i64>,
    slices: BTreeMap<String, i64>,
}

impl SeenStoreSeq {
    fn from_initial(snap: Option<StoreSeqSnapshot>) -> Self {
        match snap {
            Some(s) => Self {
                total: Some(s.total),
                slices: s.slices,
            },
            None => Self::default(),
        }
    }

    fn absorb(&mut self, pre: &StoreSeqSnapshot, mode: AbsorbedSlices) {
        match mode {
            AbsorbedSlices::None => {}
            AbsorbedSlices::All => {
                for (k, &v) in &pre.slices {
                    let entry = self.slices.entry(k.clone()).or_insert(0);
                    if v > *entry {
                        *entry = v;
                    }
                }
                self.total = Some(self.total.map_or(pre.total, |prev| prev.max(pre.total)));
            }
            AbsorbedSlices::One(slice) => {
                if pre.slices.is_empty() {
                    // Legacy pre-v2 store lacking `store_slice_seq`: fall back to scalar total.
                    self.total = Some(self.total.map_or(pre.total, |prev| prev.max(pre.total)));
                    return;
                }
                if let Some(&v) = pre.slices.get(slice) {
                    let prev = self.slices.get(slice).copied().unwrap_or(0);
                    if v > prev {
                        let delta = v.saturating_sub(prev);
                        self.slices.insert(slice.to_string(), v);
                        self.total = Some(match self.total {
                            Some(t) => t.saturating_add(delta).min(pre.total),
                            None => pre.total,
                        });
                    }
                }
            }
        }
    }

    /// Compares `cur` against previously observed state, updates observed state,
    /// and returns the ordered `CHANGED_*` slice names to emit (or
    /// `[CHANGED_STORE]` on legacy/fallback changes).
    fn diff_and_advance(&mut self, cur: StoreSeqSnapshot) -> Vec<String> {
        let mut out = Vec::new();
        if !cur.slices.is_empty() {
            for (slice, &cur_v) in &cur.slices {
                let prev_v = self.slices.get(slice).copied().unwrap_or(0);
                if cur_v != prev_v {
                    out.push(slice.clone());
                }
            }
            if out.is_empty() && self.total != Some(cur.total) {
                // `store_meta.seq` moved without a matching per-slice counter
                // change (e.g. a future trigger_ver or replaced DB with equal
                // slice counters): fail safe with `CHANGED_STORE`.
                out.push(CHANGED_STORE.to_string());
            }
            self.slices = cur.slices;
            self.total = Some(cur.total);
        } else {
            if self.total != Some(cur.total) || !self.slices.is_empty() {
                out.push(CHANGED_STORE.to_string());
            }
            self.slices.clear();
            self.total = Some(cur.total);
        }
        out
    }
}

fn bump_and_emit(
    state: &HostVersionState,
    on_bump: Option<&BumpHook>,
    fanout: &FunnelFanout,
    invalidates_manage: bool,
    event: agent_wire::KindedEvent,
) {
    let next_ver = state.host_ver() + 1;
    if let Some(cb) = on_bump {
        cb(VersionBump {
            host_ver: next_ver,
            invalidates_manage,
        });
    }
    let ver = state.bump_inner();
    fanout.emit(&FunnelEvent {
        bus_instance: state.bus_instance().to_string(),
        host_ver: ver,
        event,
    });
}

fn store_backstop_event(host: &str, what: &str) -> agent_wire::KindedEvent {
    agent_wire::KindedEvent::Changed(ChangedEvent {
        host: host.to_string(),
        what: what.to_string(),
        id: String::new(),
        at: crate::gotime::now(),
    })
}

async fn next_store_wake(rx: &mut Option<tokio::sync::mpsc::Receiver<()>>) -> Option<()> {
    match rx.as_mut() {
        Some(r) => r.recv().await,
        None => std::future::pending().await,
    }
}

fn update_reader_state(
    last: &mut Option<StoreReaderState>,
    hook: Option<&StoreReaderStateHook>,
    next: StoreReaderState,
) {
    if last.as_ref() != Some(&next) {
        if let Some(cb) = hook {
            cb(next.clone());
        }
        *last = Some(next);
    }
}

#[allow(clippy::too_many_arguments)]
fn run_funnel(
    ctx: &Context,
    host: &str,
    prefix: &str,
    sub: &mut Subscription,
    state: &HostVersionState,
    on_bump: Option<&BumpHook>,
    fanout: &FunnelFanout,
    status: &FunnelStatus,
    backstop: Option<StoreBackstop>,
    initial_seq: Option<StoreSeqSnapshot>,
    initial_reader_state: Option<StoreReaderState>,
) {
    let (read_seq, mut wake_rx, on_state, on_retry_barrier) = match backstop {
        Some(b) => (
            Some(b.read_seq),
            Some(b.wake_rx),
            b.on_state,
            b.on_retry_barrier,
        ),
        None => (None, None, None, None),
    };
    let mut seen_store = SeenStoreSeq::from_initial(initial_seq);
    let mut last_reader_state = initial_reader_state;
    // Tracks whether we already emitted a fail-safe bump for the current
    // consecutive `read_seq` error streak (L2): one fail-safe bump per streak.
    let mut in_read_error = false;

    block_on(async {
        loop {
            tokio::select! {
                biased;
                _ = ctx.done() => break,
                maybe_msg = sub.recv() => {
                    let Some(msg) = maybe_msg else {
                        if !ctx.is_done() {
                            let reason = "bus: subscription closed".to_string();
                            eprintln!("agent bus: version funnel stopped unexpectedly: {reason}");
                            status.set_stopped(reason);
                        }
                        break;
                    };
                    // If a previous watcher barrier timed out, nudge the watcher
                    // thread (non-blocking) to retry its barrier on this event.
                    if let Some(retry) = on_retry_barrier.as_ref() {
                        retry();
                    }
                    // Snapshot `pre_seq` BEFORE `on_bump` and `bump_inner` so a
                    // concurrent killed writer committing mid-callback cannot be
                    // swallowed into `seen_store`.
                    let pre_seq = read_seq.as_ref().and_then(|f| match f() {
                        Ok(Some(s)) => {
                            in_read_error = false;
                            update_reader_state(
                                &mut last_reader_state,
                                on_state.as_ref(),
                                StoreReaderState::Running,
                            );
                            Some(s)
                        }
                        Ok(None) => {
                            in_read_error = false;
                            update_reader_state(
                                &mut last_reader_state,
                                on_state.as_ref(),
                                StoreReaderState::Inert,
                            );
                            None
                        }
                        Err(e) => {
                            let reason = format!("{e:#}");
                            if last_reader_state != Some(StoreReaderState::Error(reason.clone())) {
                                eprintln!(
                                    "agent bus: store backstop pre_seq read failed: {reason}"
                                );
                            }
                            update_reader_state(
                                &mut last_reader_state,
                                on_state.as_ref(),
                                StoreReaderState::Error(reason),
                            );
                            None
                        }
                    });
                    // If the subscription queue dropped a burst before this event,
                    // invalidate the manage reply cache before bumping `host_ver`,
                    // then notify listeners with `Connected(dropped)`.
                    if sub.take_dropped() {
                        bump_and_emit(
                            state,
                            on_bump,
                            fanout,
                            true,
                            agent_wire::KindedEvent::Connected {
                                reason: crate::events::CONNECTED_DROPPED.to_string(),
                                at: crate::gotime::now(),
                            },
                        );
                        if let Some(ref s) = pre_seq {
                            seen_store.absorb(s, AbsorbedSlices::All);
                        }
                    }
                    let invalidates_manage = event_invalidates_manage(prefix, &msg);
                    let event = match crate::events::decode_kinded_event(&msg) {
                        Some(Ok(event)) => event,
                        Some(Err(e)) => {
                            eprintln!(
                                "agent bus: version funnel failed to decode {}: {e:#}",
                                msg.subject
                            );
                            agent_wire::KindedEvent::Connected {
                                reason: crate::events::CONNECTED_DROPPED.to_string(),
                                at: crate::gotime::now(),
                            }
                        }
                        None => agent_wire::KindedEvent::Connected {
                            reason: crate::events::CONNECTED_DROPPED.to_string(),
                            at: crate::gotime::now(),
                        },
                    };
                    bump_and_emit(state, on_bump, fanout, invalidates_manage, event);
                    if let Some(ref s) = pre_seq {
                        seen_store.absorb(s, event_absorbed_slices(prefix, &msg));
                    }
                }
                maybe_wake = next_store_wake(&mut wake_rx) => {
                    if maybe_wake.is_none() {
                        // StoreFileWatcher stopped; disable this arm so we never spin.
                        wake_rx = None;
                        continue;
                    }
                    let Some(read_fn) = read_seq.as_ref() else {
                        continue;
                    };
                    match read_fn() {
                        Ok(Some(cur_snap)) => {
                            in_read_error = false;
                            update_reader_state(
                                &mut last_reader_state,
                                on_state.as_ref(),
                                StoreReaderState::Running,
                            );
                            for what in seen_store.diff_and_advance(cur_snap) {
                                bump_and_emit(
                                    state,
                                    on_bump,
                                    fanout,
                                    true,
                                    store_backstop_event(host, &what),
                                );
                            }
                        }
                        Ok(None) => {
                            in_read_error = false;
                            update_reader_state(
                                &mut last_reader_state,
                                on_state.as_ref(),
                                StoreReaderState::Inert,
                            );
                        }
                        Err(e) => {
                            let reason = format!("{e:#}");
                            update_reader_state(
                                &mut last_reader_state,
                                on_state.as_ref(),
                                StoreReaderState::Error(reason.clone()),
                            );
                            // L2: emit at most ONE fail-safe bump per consecutive
                            // read_seq error streak without advancing seen_store.
                            if !in_read_error {
                                in_read_error = true;
                                eprintln!("agent bus: store backstop seq read failed: {reason}");
                                bump_and_emit(
                                    state,
                                    on_bump,
                                    fanout,
                                    true,
                                    store_backstop_event(host, CHANGED_STORE),
                                );
                            }
                        }
                    }
                }
            }
        }
    });
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::sync::atomic::{AtomicBool, AtomicI64, AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex, mpsc};
    use std::time::Duration;

    use super::{
        FunnelEvent, FunnelFanout, HostVersionFunnel, HostVersionState, StoreBackstop,
        StoreReaderState, StoreSeqSnapshot, VersionBump, own_host_version_keys,
    };
    use crate::client::{Msg, SubscribeKey, Subscription};
    use crate::client_focus::ClientFocus;
    use crate::contract::{
        CHANGED_AGENTS, CHANGED_DATA, CHANGED_DECISIONS, CHANGED_FINDINGS, CHANGED_FLEET,
        CHANGED_FRICTION, CHANGED_HISTORY, CHANGED_JOBS, CHANGED_RESTART, CHANGED_ROSTER,
        CHANGED_SESSIONS, CHANGED_STORE, CHANGED_TASKS, CHANGED_USAGE, ChangedEvent, FocusEvent,
        StatusEvent, subject_changed, subject_client_focus, subject_focus, subject_status,
    };

    const TIMEOUT: Duration = Duration::from_secs(5);

    fn changed_msg(host: &str, what: &str) -> Msg {
        let ev = ChangedEvent {
            host: host.to_string(),
            what: what.to_string(),
            id: String::new(),
            at: crate::gotime::now(),
        };
        Msg::new(subject_changed(host), serde_json::to_vec(&ev).unwrap())
    }

    fn status_msg(host: &str, agent: &str) -> Msg {
        let ev = StatusEvent {
            host: host.to_string(),
            agent: agent.to_string(),
            status: "processing".to_string(),
            event: "PreToolUse".to_string(),
            at: crate::gotime::now(),
            ..Default::default()
        };
        Msg::new(
            subject_status(host, agent),
            serde_json::to_vec(&ev).unwrap(),
        )
    }

    fn slice_snap(entries: &[(&str, i64)]) -> StoreSeqSnapshot {
        let mut slices = BTreeMap::from([
            (CHANGED_AGENTS.to_string(), 0),
            (CHANGED_SESSIONS.to_string(), 0),
            (CHANGED_FRICTION.to_string(), 0),
            (CHANGED_TASKS.to_string(), 0),
            (CHANGED_DECISIONS.to_string(), 0),
            (CHANGED_JOBS.to_string(), 0),
            (CHANGED_FINDINGS.to_string(), 0),
            (CHANGED_FLEET.to_string(), 0),
        ]);
        for &(k, v) in entries {
            slices.insert(k.to_string(), v);
        }
        let total = slices.values().sum();
        StoreSeqSnapshot { total, slices }
    }

    #[test]
    fn initial_state_and_distinct_bus_instances() {
        let a = HostVersionState::new();
        let b = HostVersionState::new();
        assert_eq!(a.host_ver(), 1);
        assert_eq!(b.host_ver(), 1);
        assert!(!a.bus_instance().is_empty());
        assert_ne!(
            a.bus_instance(),
            b.bus_instance(),
            "each bus process instance must receive a distinct random UUID"
        );
        assert_eq!(a.snapshot(), (a.bus_instance().to_string(), 1));
    }

    #[test]
    fn bump_and_wait_ver_wake_on_condvar() {
        let state = Arc::new(HostVersionState::new());
        let bg = Arc::clone(&state);
        let handle = std::thread::spawn(move || {
            assert_eq!(bg.bump(), 2);
            assert_eq!(bg.bump(), 3);
        });
        let seen = state.wait_ver(3, TIMEOUT);
        handle.join().unwrap();
        assert_eq!(seen, 3);
        assert_eq!(state.host_ver(), 3);
    }

    #[test]
    fn own_host_version_keys_match_all_seven_event_subjects() {
        let keys: Vec<String> = own_host_version_keys("workstation")
            .into_iter()
            .map(|k| match k {
                SubscribeKey::Put(s) => s,
                SubscribeKey::Alive(s) => panic!("unexpected liveliness key: {s}"),
            })
            .collect();
        assert_eq!(
            keys,
            vec![
                "rmux/workstation/agent/*/status",
                "rmux/workstation/agent/*/lifecycle",
                "rmux/workstation/focus",
                "rmux/workstation/focus/*",
                "rmux/workstation/message",
                "rmux/workstation/session",
                "rmux/workstation/changed",
            ]
        );
    }

    #[test]
    fn backstop_bumps_invalidates_and_emits_when_seq_advances() {
        let (_msg_tx, sub) = Subscription::from_test_channel(8);
        let state = Arc::new(HostVersionState::new());
        let seq = Arc::new(AtomicI64::new(0));
        let seq_reader = Arc::clone(&seq);
        let (backstop, wake) = StoreBackstop::new(Arc::new(move || {
            Ok(Some(StoreSeqSnapshot::total_only(
                seq_reader.load(Ordering::SeqCst),
            )))
        }));

        let bumps: Arc<Mutex<Vec<(VersionBump, u64)>>> = Arc::new(Mutex::new(Vec::new()));
        let bumps_cb = Arc::clone(&bumps);
        let state_cb = Arc::clone(&state);
        let on_bump = Some(Arc::new(move |b: VersionBump| {
            // `on_bump` MUST run strictly before `state.host_ver()` increments.
            bumps_cb.lock().unwrap().push((b, state_cb.host_ver()));
        }) as _);

        let fanout = FunnelFanout::new_inner();
        let (ev_tx, ev_rx) = mpsc::channel::<FunnelEvent>();
        let _guard = fanout.register(Arc::new(move |ev| {
            let _ = ev_tx.send(ev.clone());
        }));

        let funnel = HostVersionFunnel::start_with_sub_fanout_and_backstop(
            "workstation",
            sub,
            Arc::clone(&state),
            on_bump,
            fanout,
            Some(backstop),
        )
        .unwrap();

        seq.store(1, Ordering::SeqCst);
        wake.notify();

        assert_eq!(state.wait_ver(2, TIMEOUT), 2);
        let ev = ev_rx.recv_timeout(TIMEOUT).unwrap();
        assert_eq!(ev.bus_instance, state.bus_instance());
        assert_eq!(ev.host_ver, 2);
        match ev.event {
            agent_wire::KindedEvent::Changed(c) => {
                assert_eq!(c.host, "workstation");
                assert_eq!(c.what, CHANGED_STORE);
                assert!(c.id.is_empty());
            }
            other => panic!("expected Changed(store), got {other:?}"),
        }
        let recorded = bumps.lock().unwrap();
        assert_eq!(recorded.len(), 1);
        assert_eq!(
            recorded[0],
            (
                VersionBump {
                    host_ver: 2,
                    invalidates_manage: true,
                },
                1
            )
        );
        funnel.stop();
    }

    #[test]
    fn backstop_noop_when_seq_unchanged() {
        let (msg_tx, sub) = Subscription::from_test_channel(8);
        let state = Arc::new(HostVersionState::new());
        let seq = Arc::new(AtomicI64::new(7));
        let seq_reader = Arc::clone(&seq);
        let (backstop, wake) = StoreBackstop::new(Arc::new(move || {
            Ok(Some(StoreSeqSnapshot::total_only(
                seq_reader.load(Ordering::SeqCst),
            )))
        }));

        let fanout = FunnelFanout::new_inner();
        let (ev_tx, ev_rx) = mpsc::channel::<FunnelEvent>();
        let _guard = fanout.register(Arc::new(move |ev| {
            let _ = ev_tx.send(ev.clone());
        }));

        let funnel = HostVersionFunnel::start_with_sub_fanout_and_backstop(
            "workstation",
            sub,
            Arc::clone(&state),
            None,
            fanout,
            Some(backstop),
        )
        .unwrap();

        // Spurious wake without advancing seq must NOT bump.
        wake.notify();
        // Follow with a sentinel Zenoh event; if wake bumped, sentinel would be ver 3.
        msg_tx
            .try_send(changed_msg("workstation", CHANGED_FRICTION))
            .unwrap();
        let ev = ev_rx.recv_timeout(TIMEOUT).unwrap();
        assert_eq!(ev.host_ver, 2, "unchanged seq wake must produce 0 bumps");
        assert!(matches!(
            ev.event,
            agent_wire::KindedEvent::Changed(ref c) if c.what == CHANGED_FRICTION
        ));
        funnel.stop();
    }

    #[test]
    fn zenoh_event_absorbs_pre_seq_preventing_double_bump() {
        let (msg_tx, sub) = Subscription::from_test_channel(8);
        let state = Arc::new(HostVersionState::new());
        let seq = Arc::new(AtomicI64::new(0));
        let seq_reader = Arc::clone(&seq);
        let (backstop, wake) = StoreBackstop::new(Arc::new(move || {
            Ok(Some(StoreSeqSnapshot::total_only(
                seq_reader.load(Ordering::SeqCst),
            )))
        }));

        // Pre-populate BOTH the Zenoh message and a queued wake AFTER initial seq=0
        // is captured? Capture initial=0 by advancing seq only inside a barrier?
        // Easier: start funnel at seq=0, block funnel inside `on_bump` of a warm-up
        // sentinel while we advance seq=1, enqueue Zenoh event #2 AND call wake.notify().
        let (enter_tx, enter_rx) = mpsc::channel::<()>();
        let (release_tx, release_rx) = mpsc::channel::<()>();
        let release_rx = Arc::new(Mutex::new(release_rx));
        let block_first = Arc::new(AtomicBool::new(true));
        let on_bump = Some(Arc::new(move |_b: VersionBump| {
            if block_first.swap(false, Ordering::SeqCst) {
                let _ = enter_tx.send(());
                let _ = release_rx.lock().unwrap().recv_timeout(TIMEOUT);
            }
        }) as _);

        let fanout = FunnelFanout::new_inner();
        let (ev_tx, ev_rx) = mpsc::channel::<FunnelEvent>();
        let _guard = fanout.register(Arc::new(move |ev| {
            let _ = ev_tx.send(ev.clone());
        }));

        let funnel = HostVersionFunnel::start_with_sub_fanout_and_backstop(
            "workstation",
            sub,
            Arc::clone(&state),
            on_bump,
            fanout,
            Some(backstop),
        )
        .unwrap();

        // 1. Trigger warm-up event and pause the funnel thread inside `on_bump`.
        msg_tx
            .try_send(changed_msg("workstation", CHANGED_FRICTION))
            .unwrap();
        enter_rx.recv_timeout(TIMEOUT).unwrap();

        // 2. While paused, advance seq (0 -> 1), enqueue the corresponding Zenoh
        //    event AND queue a store wake simultaneously, plus a trailing sentinel.
        //    `biased;` polls `sub.recv()` first, absorbing seq=1 so the wake is a no-op.
        seq.store(1, Ordering::SeqCst);
        msg_tx
            .try_send(changed_msg("workstation", CHANGED_FRICTION))
            .unwrap();
        wake.notify();
        msg_tx
            .try_send(changed_msg("workstation", CHANGED_FRICTION))
            .unwrap();

        // 3. Resume funnel and observe exactly 3 events (vers 2, 3, 4) — zero store bump!
        release_tx.send(()).unwrap();
        let e1 = ev_rx.recv_timeout(TIMEOUT).unwrap();
        let e2 = ev_rx.recv_timeout(TIMEOUT).unwrap();
        let e3 = ev_rx.recv_timeout(TIMEOUT).unwrap();
        assert_eq!((e1.host_ver, e2.host_ver, e3.host_ver), (2, 3, 4));
        for e in [&e1, &e2, &e3] {
            assert!(
                matches!(e.event, agent_wire::KindedEvent::Changed(ref c) if c.what == CHANGED_FRICTION),
                "unexpected backstop double-bump: {e:?}"
            );
        }
        funnel.stop();
    }

    #[test]
    fn pre_seq_read_before_on_bump_does_not_swallow_concurrent_write() {
        let (msg_tx, sub) = Subscription::from_test_channel(8);
        let state = Arc::new(HostVersionState::new());
        let seq = Arc::new(AtomicI64::new(0));
        let seq_reader = Arc::clone(&seq);
        let (backstop, wake) = StoreBackstop::new(Arc::new(move || {
            Ok(Some(StoreSeqSnapshot::total_only(
                seq_reader.load(Ordering::SeqCst),
            )))
        }));

        // Simulate a concurrent killed CLI committing (seq: 1 -> 2) DURING `on_bump`
        // of event #1 (which saw pre_seq == 1 before `on_bump`).
        let seq_cb = Arc::clone(&seq);
        let wake_cb = wake.clone();
        let fired = Arc::new(AtomicBool::new(false));
        let on_bump = Some(Arc::new(move |_b: VersionBump| {
            if !fired.swap(true, Ordering::SeqCst) {
                seq_cb.store(2, Ordering::SeqCst);
                wake_cb.notify();
            }
        }) as _);

        let fanout = FunnelFanout::new_inner();
        let (ev_tx, ev_rx) = mpsc::channel::<FunnelEvent>();
        let _guard = fanout.register(Arc::new(move |ev| {
            let _ = ev_tx.send(ev.clone());
        }));

        let funnel = HostVersionFunnel::start_with_sub_fanout_and_backstop(
            "workstation",
            sub,
            Arc::clone(&state),
            on_bump,
            fanout,
            Some(backstop),
        )
        .unwrap();

        seq.store(1, Ordering::SeqCst);
        msg_tx
            .try_send(changed_msg("workstation", CHANGED_FRICTION))
            .unwrap();

        let e1 = ev_rx.recv_timeout(TIMEOUT).unwrap();
        let e2 = ev_rx.recv_timeout(TIMEOUT).unwrap();
        assert_eq!(e1.host_ver, 2);
        assert_eq!(e2.host_ver, 3);
        assert!(matches!(
            e1.event,
            agent_wire::KindedEvent::Changed(ref c) if c.what == CHANGED_FRICTION
        ));
        assert!(matches!(
            e2.event,
            agent_wire::KindedEvent::Changed(ref c) if c.what == CHANGED_STORE
        ));
        funnel.stop();
    }

    #[test]
    fn non_db_events_and_malformed_changed_do_not_absorb_pending_store_seq() {
        let (msg_tx, sub) = Subscription::from_test_channel(8);
        let state = Arc::new(HostVersionState::new());
        let seq = Arc::new(AtomicI64::new(0));
        let seq_reader = Arc::clone(&seq);
        let (backstop, wake) = StoreBackstop::new(Arc::new(move || {
            Ok(Some(StoreSeqSnapshot::total_only(
                seq_reader.load(Ordering::SeqCst),
            )))
        }));

        let fanout = FunnelFanout::new_inner();
        let (ev_tx, ev_rx) = mpsc::channel::<FunnelEvent>();
        let _guard = fanout.register(Arc::new(move |ev| {
            let _ = ev_tx.send(ev.clone());
        }));

        let funnel = HostVersionFunnel::start_with_sub_fanout_and_backstop(
            "workstation",
            sub,
            Arc::clone(&state),
            None,
            fanout,
            Some(backstop),
        )
        .unwrap();

        // Killed writer commits (seq: 0 -> 1), then non-tracked events (including
        // CHANGED_DATA) + 1 malformed changed payload arrive BEFORE the store wake.
        // None may absorb seq=1.
        seq.store(1, Ordering::SeqCst);
        for what in [
            CHANGED_RESTART,
            CHANGED_USAGE,
            CHANGED_HISTORY,
            CHANGED_ROSTER,
            CHANGED_DATA,
        ] {
            msg_tx.try_send(changed_msg("workstation", what)).unwrap();
        }
        msg_tx
            .try_send(Msg::new(subject_changed("workstation"), b"{bad".to_vec()))
            .unwrap();
        assert_eq!(state.wait_ver(7, TIMEOUT), 7);
        for _ in 0..6 {
            let _ = ev_rx.recv_timeout(TIMEOUT).unwrap();
        }

        // Now wake fires: seq=1 was NOT absorbed, so backstop MUST bump to 8!
        wake.notify();
        assert_eq!(state.wait_ver(8, TIMEOUT), 8);
        let ev = ev_rx.recv_timeout(TIMEOUT).unwrap();
        assert_eq!(ev.host_ver, 8);
        assert!(matches!(
            ev.event,
            agent_wire::KindedEvent::Changed(ref c) if c.what == CHANGED_STORE
        ));
        funnel.stop();
    }

    #[test]
    fn read_seq_error_fails_safe_and_dropping_wake_does_not_break_funnel() {
        let (msg_tx, sub) = Subscription::from_test_channel(8);
        let state = Arc::new(HostVersionState::new());
        let seq = Arc::new(AtomicI64::new(0));
        let fail_next = Arc::new(AtomicBool::new(false));
        let seq_reader = Arc::clone(&seq);
        let fail_reader = Arc::clone(&fail_next);
        let (backstop, wake) = StoreBackstop::new(Arc::new(move || {
            if fail_reader.swap(false, Ordering::SeqCst) {
                anyhow::bail!("simulated sqlite busy")
            }
            Ok(Some(StoreSeqSnapshot::total_only(
                seq_reader.load(Ordering::SeqCst),
            )))
        }));

        let fanout = FunnelFanout::new_inner();
        let (ev_tx, ev_rx) = mpsc::channel::<FunnelEvent>();
        let _guard = fanout.register(Arc::new(move |ev| {
            let _ = ev_tx.send(ev.clone());
        }));

        let funnel = HostVersionFunnel::start_with_sub_fanout_and_backstop(
            "workstation",
            sub,
            Arc::clone(&state),
            None,
            fanout,
            Some(backstop),
        )
        .unwrap();

        // 1. Transient read error on wake -> fail-safe bump, seen_store_seq unchanged.
        seq.store(1, Ordering::SeqCst);
        fail_next.store(true, Ordering::SeqCst);
        wake.notify();
        assert_eq!(state.wait_ver(2, TIMEOUT), 2);
        let e1 = ev_rx.recv_timeout(TIMEOUT).unwrap();
        assert!(matches!(
            e1.event,
            agent_wire::KindedEvent::Changed(ref c) if c.what == CHANGED_STORE
        ));

        // 2. Subsequent healthy wake still observes seq=1 (unabsorbed) and catches up.
        wake.notify();
        assert_eq!(state.wait_ver(3, TIMEOUT), 3);
        let e2 = ev_rx.recv_timeout(TIMEOUT).unwrap();
        assert!(matches!(
            e2.event,
            agent_wire::KindedEvent::Changed(ref c) if c.what == CHANGED_STORE
        ));

        // 3. Dropping StoreWake closes wake_rx cleanly; Zenoh events keep working.
        drop(wake);
        msg_tx
            .try_send(changed_msg("workstation", CHANGED_FRICTION))
            .unwrap();
        assert_eq!(state.wait_ver(4, TIMEOUT), 4);
        let e3 = ev_rx.recv_timeout(TIMEOUT).unwrap();
        assert!(matches!(
            e3.event,
            agent_wire::KindedEvent::Changed(ref c) if c.what == CHANGED_FRICTION
        ));
        funnel.stop();
    }

    #[test]
    fn persistent_read_seq_error_streak_emits_one_bump_and_tracks_reader_state() {
        use std::sync::Condvar;

        let (msg_tx, sub) = Subscription::from_test_channel(8);
        let state = Arc::new(HostVersionState::new());
        let seq = Arc::new(AtomicI64::new(0));
        let err_msg: Arc<Mutex<Option<String>>> = Arc::new(Mutex::new(None));
        let read_calls = Arc::new((Mutex::new(0usize), Condvar::new()));

        let seq_r = Arc::clone(&seq);
        let err_r = Arc::clone(&err_msg);
        let calls_r = Arc::clone(&read_calls);
        let (backstop, wake) = StoreBackstop::new(Arc::new(move || {
            let res = if let Some(msg) = err_r.lock().unwrap().clone() {
                Err(anyhow::anyhow!("{msg}"))
            } else {
                Ok(Some(StoreSeqSnapshot::total_only(
                    seq_r.load(Ordering::SeqCst),
                )))
            };
            let (lock, cvar) = &*calls_r;
            *lock.lock().unwrap() += 1;
            cvar.notify_all();
            res
        }));

        let states: Arc<Mutex<Vec<StoreReaderState>>> = Arc::new(Mutex::new(Vec::new()));
        let states_cb = Arc::clone(&states);
        let backstop = backstop.with_state_hook(Arc::new(move |st| {
            states_cb.lock().unwrap().push(st);
        }));

        let fanout = FunnelFanout::new_inner();
        let (ev_tx, ev_rx) = mpsc::channel::<FunnelEvent>();
        let _guard = fanout.register(Arc::new(move |ev| {
            let _ = ev_tx.send(ev.clone());
        }));

        let funnel = HostVersionFunnel::start_with_sub_fanout_and_backstop(
            "workstation",
            sub,
            Arc::clone(&state),
            None,
            fanout,
            Some(backstop),
        )
        .unwrap();

        let wait_calls = |min: usize| {
            let (lock, cvar) = &*read_calls;
            let mut g = lock.lock().unwrap();
            let deadline = std::time::Instant::now() + TIMEOUT;
            while *g < min {
                let rem = deadline.saturating_duration_since(std::time::Instant::now());
                assert!(!rem.is_zero(), "timed out waiting for read_calls >= {min}");
                g = cvar.wait_timeout(g, rem).unwrap().0;
            }
        };

        assert_eq!(
            states.lock().unwrap().last(),
            Some(&StoreReaderState::Running)
        );

        // 3 consecutive read errors in one streak -> EXACTLY 1 fail-safe bump (1 -> 2),
        // while updating the latest recorded error message.
        let base_calls = *read_calls.0.lock().unwrap();
        *err_msg.lock().unwrap() = Some("err-1".into());
        wake.notify();
        wait_calls(base_calls + 1);
        assert_eq!(state.wait_ver(2, TIMEOUT), 2);
        let _ = ev_rx.recv_timeout(TIMEOUT).unwrap();

        *err_msg.lock().unwrap() = Some("err-2".into());
        wake.notify();
        wait_calls(base_calls + 2);

        *err_msg.lock().unwrap() = Some("err-3".into());
        wake.notify();
        wait_calls(base_calls + 3);

        // Sentinel Zenoh event lands at host_ver == 3 (proving err-2 and err-3 did NOT bump!).
        msg_tx
            .try_send(changed_msg("workstation", CHANGED_FRICTION))
            .unwrap();
        let sentinel = ev_rx.recv_timeout(TIMEOUT).unwrap();
        assert_eq!(
            sentinel.host_ver, 3,
            "persistent error streak must produce only 1 fail-safe bump"
        );
        assert_eq!(
            states.lock().unwrap().last(),
            Some(&StoreReaderState::Error("err-3".into()))
        );

        // Recover reader: state returns to Running and a new seq advances host_ver.
        *err_msg.lock().unwrap() = None;
        seq.store(5, Ordering::SeqCst);
        wake.notify();
        assert_eq!(state.wait_ver(4, TIMEOUT), 4);
        assert_eq!(
            states.lock().unwrap().last(),
            Some(&StoreReaderState::Running)
        );

        // A second distinct error streak triggers a fresh fail-safe bump (4 -> 5).
        *err_msg.lock().unwrap() = Some("err-next-streak".into());
        wake.notify();
        assert_eq!(state.wait_ver(5, TIMEOUT), 5);
        assert_eq!(
            states.lock().unwrap().last(),
            Some(&StoreReaderState::Error("err-next-streak".into()))
        );
        funnel.stop();
    }

    #[test]
    fn missing_store_meta_reports_inert_reader_state() {
        let (_msg_tx, sub) = Subscription::from_test_channel(4);
        let state = Arc::new(HostVersionState::new());
        let (backstop, wake) = StoreBackstop::new(Arc::new(|| Ok(None)));
        let recorded = Arc::new(Mutex::new(Vec::new()));
        let rec_cb = Arc::clone(&recorded);
        let backstop = backstop.with_state_hook(Arc::new(move |st| {
            rec_cb.lock().unwrap().push(st);
        }));

        let funnel = HostVersionFunnel::start_with_sub_fanout_and_backstop(
            "workstation",
            sub,
            Arc::clone(&state),
            None,
            FunnelFanout::new_inner(),
            Some(backstop),
        )
        .unwrap();

        assert_eq!(
            recorded.lock().unwrap().as_slice(),
            &[StoreReaderState::Inert]
        );
        wake.notify();
        assert_eq!(state.host_ver(), 1);
        funnel.stop();
    }

    #[test]
    fn per_slice_backstop_emits_exact_slices_and_prevents_cross_slice_shadowing() {
        let (msg_tx, sub) = Subscription::from_test_channel(16);
        let state = Arc::new(HostVersionState::new());
        let snap = Arc::new(Mutex::new(slice_snap(&[])));
        let snap_r = Arc::clone(&snap);
        let retry_calls = Arc::new(AtomicUsize::new(0));
        let retry_cb = Arc::clone(&retry_calls);
        let (backstop, wake) =
            StoreBackstop::new(Arc::new(move || Ok(Some(snap_r.lock().unwrap().clone()))));
        let backstop = backstop.with_retry_barrier(Arc::new(move || {
            retry_cb.fetch_add(1, Ordering::SeqCst);
        }));

        let fanout = FunnelFanout::new_inner();
        let (ev_tx, ev_rx) = mpsc::channel::<FunnelEvent>();
        let _guard = fanout.register(Arc::new(move |ev| {
            let _ = ev_tx.send(ev.clone());
        }));

        let funnel = HostVersionFunnel::start_with_sub_fanout_and_backstop(
            "workstation",
            sub,
            Arc::clone(&state),
            None,
            fanout,
            Some(backstop),
        )
        .unwrap();

        // 1. Killed writer mutates `friction` (0 -> 1); concurrently a normal hook
        //    mutates `agents` (0 -> 1) and delivers Zenoh `agent/a/status` BEFORE
        //    the store wake. `Status` absorbs ONLY `agents` (and calls retry_barrier),
        //    so the store wake MUST still emit exact `Changed("friction")`!
        *snap.lock().unwrap() = slice_snap(&[(CHANGED_FRICTION, 1), (CHANGED_AGENTS, 1)]);
        msg_tx.try_send(status_msg("workstation", "alpha")).unwrap();
        let e1 = ev_rx.recv_timeout(TIMEOUT).unwrap();
        assert_eq!(e1.host_ver, 2);
        assert!(matches!(e1.event, agent_wire::KindedEvent::Status(_)));
        assert_eq!(retry_calls.load(Ordering::SeqCst), 1);

        wake.notify();
        let e2 = ev_rx.recv_timeout(TIMEOUT).unwrap();
        assert_eq!(e2.host_ver, 3);
        assert!(matches!(
            e2.event,
            agent_wire::KindedEvent::Changed(ref c) if c.what == CHANGED_FRICTION && c.id.is_empty()
        ));

        // 2. A multi-slice silent write (`tasks` + `decisions`) emits both exact slices
        //    in deterministic BTreeMap order (`decisions`, then `tasks`), never `store`.
        *snap.lock().unwrap() = slice_snap(&[
            (CHANGED_FRICTION, 1),
            (CHANGED_AGENTS, 1),
            (CHANGED_TASKS, 1),
            (CHANGED_DECISIONS, 2),
        ]);
        wake.notify();
        let e3 = ev_rx.recv_timeout(TIMEOUT).unwrap();
        let e4 = ev_rx.recv_timeout(TIMEOUT).unwrap();
        assert_eq!((e3.host_ver, e4.host_ver), (4, 5));
        assert!(matches!(
            e3.event,
            agent_wire::KindedEvent::Changed(ref c) if c.what == CHANGED_DECISIONS
        ));
        assert!(matches!(
            e4.event,
            agent_wire::KindedEvent::Changed(ref c) if c.what == CHANGED_TASKS
        ));

        // 3. `CHANGED_DATA` does NOT absorb a silent `sessions` write!
        *snap.lock().unwrap() = slice_snap(&[
            (CHANGED_FRICTION, 1),
            (CHANGED_AGENTS, 1),
            (CHANGED_TASKS, 1),
            (CHANGED_DECISIONS, 2),
            (CHANGED_SESSIONS, 1),
        ]);
        msg_tx
            .try_send(changed_msg("workstation", CHANGED_DATA))
            .unwrap();
        let e5 = ev_rx.recv_timeout(TIMEOUT).unwrap();
        assert_eq!(e5.host_ver, 6);
        assert!(matches!(
            e5.event,
            agent_wire::KindedEvent::Changed(ref c) if c.what == CHANGED_DATA
        ));
        wake.notify();
        let e6 = ev_rx.recv_timeout(TIMEOUT).unwrap();
        assert_eq!(e6.host_ver, 7);
        assert!(matches!(
            e6.event,
            agent_wire::KindedEvent::Changed(ref c) if c.what == CHANGED_SESSIONS
        ));

        // 4. If `store_meta.seq` moves without any slice counter changing (future
        //    trigger_ver or replaced DB), backstop fails safe with `CHANGED_STORE`.
        {
            let mut g = snap.lock().unwrap();
            g.total += 1;
        }
        wake.notify();
        let e7 = ev_rx.recv_timeout(TIMEOUT).unwrap();
        assert_eq!(e7.host_ver, 8);
        assert!(matches!(
            e7.event,
            agent_wire::KindedEvent::Changed(ref c) if c.what == CHANGED_STORE
        ));
        funnel.stop();
    }

    #[test]
    fn healthy_jobs_findings_and_focus_events_do_not_hide_killed_agents_write() {
        let (msg_tx, sub) = Subscription::from_test_channel(16);
        let state = Arc::new(HostVersionState::new());
        let snap = Arc::new(Mutex::new(slice_snap(&[])));
        let snap_r = Arc::clone(&snap);
        let (backstop, wake) =
            StoreBackstop::new(Arc::new(move || Ok(Some(snap_r.lock().unwrap().clone()))));

        let fanout = FunnelFanout::new_inner();
        let (ev_tx, ev_rx) = mpsc::channel::<FunnelEvent>();
        let _guard = fanout.register(Arc::new(move |ev| {
            let _ = ev_tx.send(ev.clone());
        }));

        let funnel = HostVersionFunnel::start_with_sub_fanout_and_backstop(
            "workstation",
            sub,
            Arc::clone(&state),
            None,
            fanout,
            Some(backstop),
        )
        .unwrap();

        // Killed writer commits to `agents` (0 -> 1); concurrently healthy jobs,
        // findings, focus, and client_focus writers commit and deliver their
        // Zenoh events BEFORE the store wake. None of them may absorb `agents`!
        *snap.lock().unwrap() = slice_snap(&[
            (CHANGED_AGENTS, 1),
            (CHANGED_JOBS, 1),
            (CHANGED_FINDINGS, 1),
            (CHANGED_FLEET, 2),
        ]);
        msg_tx
            .try_send(changed_msg("workstation", CHANGED_JOBS))
            .unwrap();
        msg_tx
            .try_send(changed_msg("workstation", CHANGED_FINDINGS))
            .unwrap();
        msg_tx
            .try_send(Msg::new(
                subject_focus("workstation"),
                serde_json::to_vec(&FocusEvent {
                    host: "workstation".into(),
                    agent: "alpha".into(),
                    at: crate::gotime::now(),
                    ..Default::default()
                })
                .unwrap(),
            ))
            .unwrap();
        msg_tx
            .try_send(Msg::new(
                subject_client_focus("workstation", "wall"),
                serde_json::to_vec(&ClientFocus {
                    host: "workstation".into(),
                    target_host: "workstation".into(),
                    client: "wall".into(),
                    agent: Some("alpha".into()),
                    at: crate::gotime::now(),
                    ..Default::default()
                })
                .unwrap(),
            ))
            .unwrap();
        for _ in 0..4 {
            let _ = ev_rx.recv_timeout(TIMEOUT).unwrap();
        }
        assert_eq!(state.host_ver(), 5);

        // Now the store wake arrives: `jobs`, `findings`, and `fleet` were
        // absorbed by their own healthy events, while `agents` was NOT absorbed
        // and MUST emit exact `Changed("agents")`!
        wake.notify();
        let ev = ev_rx.recv_timeout(TIMEOUT).unwrap();
        assert_eq!(ev.host_ver, 6);
        assert!(matches!(
            ev.event,
            agent_wire::KindedEvent::Changed(ref c) if c.what == CHANGED_AGENTS && c.id.is_empty()
        ));
        funnel.stop();
    }
}
