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
//! `ReplyCache.generation`). No timers, sleeps, or polling loops are used.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, mpsc};
use std::time::Duration;
#[cfg(any(test, feature = "test-seams"))]
use std::time::Instant;

use anyhow::Context as _;
use uuid::Uuid;

use crate::client::{Conn, Msg, SubscribeKey, Subscription};
use crate::contract::{
    CHANGED_RESTART, subject_all_status, subject_changed, subject_client_focus, subject_focus,
    subject_lifecycle, subject_message, subject_session, validate_host,
};
use crate::events::decode_changed_event;
use crate::runtime::{CancelFn, Context};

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

/// Single-threaded FIFO Zenoh subscriber that advances [`HostVersionState`] on
/// every own-host state/change event.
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
        validate_host(host)?;
        let keys = own_host_version_keys(host);
        let sub = nc
            .subscribe_keys(&keys)
            .context("subscribing host version funnel to own-host events")?;
        nc.flush_timeout(SUBSCRIBE_FLUSH_TIMEOUT)
            .context("flushing host version funnel subscriptions")?;
        Self::spawn_funnel(host, sub, state, on_bump, FunnelFanout::new_inner())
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
        Self::spawn_funnel(host, sub, state, on_bump, FunnelFanout::new_inner())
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
        Self::spawn_funnel(host, sub, state, on_bump, fanout)
    }

    fn spawn_funnel(
        host: &str,
        mut sub: Subscription,
        state: Arc<HostVersionState>,
        on_bump: Option<BumpHook>,
        fanout: FunnelFanout,
    ) -> anyhow::Result<Self> {
        let prefix = format!("rmux/{host}/");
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
                    &prefix,
                    &mut sub,
                    &state,
                    on_bump.as_ref(),
                    &fanout_bg,
                    &status_bg,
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

fn run_funnel(
    ctx: &Context,
    prefix: &str,
    sub: &mut Subscription,
    state: &HostVersionState,
    on_bump: Option<&BumpHook>,
    fanout: &FunnelFanout,
    status: &FunnelStatus,
) {
    loop {
        match sub.next_msg_ctx(ctx) {
            Ok(msg) => {
                // If the subscription queue dropped a burst before this event,
                // invalidate the manage reply cache before bumping `host_ver`,
                // then notify listeners with `Connected(dropped)`.
                if sub.take_dropped() {
                    let next_ver = state.host_ver() + 1;
                    if let Some(cb) = on_bump {
                        cb(VersionBump {
                            host_ver: next_ver,
                            invalidates_manage: true,
                        });
                    }
                    let ver = state.bump_inner();
                    fanout.emit(&FunnelEvent {
                        bus_instance: state.bus_instance().to_string(),
                        host_ver: ver,
                        event: agent_wire::KindedEvent::Connected {
                            reason: crate::events::CONNECTED_DROPPED.to_string(),
                            at: crate::gotime::now(),
                        },
                    });
                }
                let invalidates_manage = event_invalidates_manage(prefix, &msg);
                let next_ver = state.host_ver() + 1;
                if let Some(cb) = on_bump {
                    cb(VersionBump {
                        host_ver: next_ver,
                        invalidates_manage,
                    });
                }
                let ver = state.bump_inner();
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
                fanout.emit(&FunnelEvent {
                    bus_instance: state.bus_instance().to_string(),
                    host_ver: ver,
                    event,
                });
            }
            Err(e) => {
                if !ctx.is_done() {
                    let reason = format!("{e:#}");
                    eprintln!("agent bus: version funnel stopped unexpectedly: {reason}");
                    status.set_stopped(reason);
                }
                break;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::time::Duration;

    use super::{HostVersionState, own_host_version_keys};
    use crate::client::SubscribeKey;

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
        let seen = state.wait_ver(3, Duration::from_secs(5));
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
}
