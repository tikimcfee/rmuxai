//! `agent bus run`'s event-driven claim liveness watcher (`docs/TASKS.md`, section 6).
//!
//! Runs inside `serve_bus` only while this host serves the fleet task store
//! (`serve_tasks` is true). Zero timers, zero TTLs, zero polling intervals, zero sleeps:
//!
//! - Subscribes to the exact single-chunk wildcard keys `subject_status("*", "*")`,
//!   `subject_lifecycle("*", "*")`, and `subject_alive("*")` (single-chunk wildcards
//!   cross Zenoh links; `**` does not).
//! - Only events that can release (`removed` with `cleanup`/`failed_spawn`/empty reason,
//!   or `ended (parent)`) and reconcile passes read the task store; routine status/lifecycle
//!   events perform zero store reads (unless that host needs a retry after a failed reconcile
//!   `list`).
//! - Delegates every hold/release decision to `agent_service::task_claims`
//!   (`claim_on_event`, `claim_after_confirm`, `claim_on_reconcile`).
//! - Before releasing, always confirms once via local `AgentService::status_info`
//!   (for this host) or `OP_STATUS` (for another host, bounded by
//!   [`agent_bus::DEFAULT_RPC_TIMEOUT`]).
//! - Releases through `AgentService::tasks` (`TaskAction::Update` with `release: true`)
//!   as `TaskCaller::local(<store_host>, "claim-watcher", None)`, guarded by
//!   `expected_version` CAS (and `claimed_at` on retry) and `ctx.is_done()`, leaving a
//!   release note naming both the triggering event and the confirmation result.
//! - Reconciles strictly by events — one `list` per claim-holding host at watcher start,
//!   on `Connected(reconnected|dropped)`, on `Alive(up: true)` for a host with claims,
//!   and on the next event from a host whose earlier reconcile `list` failed.
//! - Uses exact recorded claim provenance (zero heuristics): an absent owner releases
//!   during reconciliation iff local (`claim_run_id != 0` and that run is closed in `runs`)
//!   or remote (`self_claimed == true`). Everything else holds.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::{Arc, Condvar, Mutex, mpsc};
use std::time::Duration;

use agent_base::gostd::strconv::quote;
use agent_base::types::Status;
use agent_bus::{
    AGENT_CHANGE_REASON_CLEANUP, AGENT_CHANGE_REASON_FAILED_SPAWN, AGENT_CHANGE_REMOVED,
    AgentChangeEvent, AgentRef, CancelFn, Conn, Context, DEFAULT_RPC_TIMEOUT, Msg, RemoteError,
    RpcClient, StatusEvent, SubscribeKey, TaskAction, TaskItem, TaskListRequest, TaskReply,
    TaskRequest, TaskState, TaskUpdateRequest, canonical_host, decode_agent_change,
    decode_status_event, host_of_key, is_canceled, subject_alive, subject_lifecycle,
    subject_status,
};
use agent_service::{
    AgentNotFoundError, AgentService, ClaimDecision, ConfirmedOwnerStatus, OwnerEvent, TaskCaller,
    claim_after_confirm, claim_on_event, claim_on_reconcile,
};
use agent_store::TaskUpdateConflictError;
use anyhow::Context as _;

use super::bus_gone::Log;

/// Caller agent name used when the watcher releases a claim through `AgentService::tasks`.
pub const WATCHER_CALLER: &str = "claim-watcher";

/// How long [`ClaimWatcher::stop`] waits for the watcher thread after canceling its
/// context: bounds shutdown even if a store or bus call lags.
const STOP_WAIT: Duration = Duration::from_secs(2);

/// Bounds the initial subscription flush so the router has all three subscriptions
/// before [`ClaimWatcher::start`] returns and startup reconciliation begins.
const SUBSCRIBE_FLUSH_TIMEOUT: Duration = Duration::from_secs(2);

/// Event-driven claim liveness watcher running beside [`super::bus_gone::GoneWatcher`]
/// on hosts serving the fleet task store (`serve_tasks`).
pub struct ClaimWatcher {
    inner: Arc<Inner>,
}

struct Inner {
    local_host: String,
    svc: Arc<AgentService>,
    rpc: RpcClient,
    log: Log,
    cancel: CancelFn,
    state: Mutex<WatcherState>,
    /// Hosts currently known up (canonical names) from `Alive` tokens or a
    /// successful reconcile `list`, hosts needing a reconcile retry after a
    /// failed `list`, and whether this host's own alive token was seen down
    /// (so its return is `Connected(reconnected)`).
    liveness: Mutex<LivenessState>,
    /// Event-driven progress counters for deterministic synchronization in tests
    /// (zero polling/sleeps).
    progress: (Mutex<Progress>, Condvar),
    /// Held around each confirmation step (tests may lock to order events).
    confirming: Mutex<()>,
    /// Event-driven observer for `sub` queue overflows (tests).
    #[cfg(test)]
    dropped_signal: agent_bus::DroppedSignal,
}

struct WatcherState {
    done: Option<mpsc::Receiver<()>>,
    stopped: bool,
}

#[derive(Default)]
struct LivenessState {
    own_started: bool,
    own_up: Option<bool>,
    host_up: HashMap<String, bool>,
    /// Hosts whose last reconcile `list` failed or timed out; cleared on the
    /// next successful `list` (triggered by `Alive(up)` or any event from that host).
    retry_reconcile: HashSet<String>,
}

#[derive(Default)]
struct Progress {
    events_handled: usize,
    reconciles_completed: usize,
    confirmations_entered: usize,
    confirmations: usize,
    store_reads: usize,
}

/// Owned form of [`ConfirmedOwnerStatus`] returned by [`Inner::confirm_owner`].
#[derive(Debug, Clone, PartialEq, Eq)]
enum ConfirmedStatus {
    Absent,
    Present { status: Status, end_reason: String },
}

impl ConfirmedStatus {
    fn as_ref(&self) -> ConfirmedOwnerStatus<'_> {
        match self {
            Self::Absent => ConfirmedOwnerStatus::Absent,
            Self::Present { status, end_reason } => ConfirmedOwnerStatus::Present {
                status: *status,
                end_reason: end_reason.as_str(),
            },
        }
    }

    fn describe(&self) -> String {
        match self {
            Self::Absent => "absent".to_string(),
            Self::Present { status, end_reason } if !end_reason.is_empty() => {
                format!("{} ({end_reason})", status.as_str())
            }
            Self::Present { status, .. } => status.as_str().to_string(),
        }
    }
}

impl ClaimWatcher {
    /// Starts watching bus events on `nc` and reconciling claims for `svc`'s task store.
    ///
    /// Remote `OP_STATUS` and `OP_LIST` calls use [`DEFAULT_RPC_TIMEOUT`] (the existing
    /// bus RPC deadline) so an unresponsive peer never wedges the watcher.
    pub fn start(nc: Conn, svc: Arc<AgentService>, log: Log) -> anyhow::Result<Self> {
        // Remote status/list calls to a peer that may never answer are bounded by
        // `agent_bus::DEFAULT_RPC_TIMEOUT` (the existing bus RPC deadline).
        Self::start_with(nc, svc, log, DEFAULT_RPC_TIMEOUT, None)
    }

    /// Starts the watcher for `serve_bus`, logging any startup failure instead
    /// of aborting the bus (a non-critical watcher failure must not take down
    /// `agent bus run`).
    pub fn start_or_log(nc: Conn, svc: Arc<AgentService>, log: Log) -> Option<Self> {
        match Self::start(nc, svc, Arc::clone(&log)) {
            Ok(w) => Some(w),
            Err(e) => {
                log(&format!(
                    "agent bus: claim watcher failed to start (continuing without it): {e:#}"
                ));
                None
            }
        }
    }

    /// [`ClaimWatcher::start`] with configurable RPC deadline and subscription queue
    /// capacity (for tests: short peer timeout, small queue to exercise `dropped`).
    pub fn start_with(
        nc: Conn,
        svc: Arc<AgentService>,
        log: Log,
        rpc_timeout: Duration,
        queue_capacity: Option<usize>,
    ) -> anyhow::Result<Self> {
        let local_host = agent_bus::identity_host(svc.config().bus_dir())
            .unwrap_or_else(|| svc.config().host.clone());
        // Exact single-chunk wildcard keys: these cross Zenoh hub<->leaf links,
        // whereas `**` does not (see `agent-bus/src/zconfig.rs` and `docs/TASKS.md` §6).
        let keys = [
            SubscribeKey::Put(subject_status("*", "*")),
            SubscribeKey::Put(subject_lifecycle("*", "*")),
            SubscribeKey::Alive(subject_alive("*")),
        ];
        let mut sub = match queue_capacity {
            Some(cap) => nc
                .subscribe_keys_with(&keys, cap)
                .context("subscribing claim watcher to bus events")?,
            None => nc
                .subscribe_keys(&keys)
                .context("subscribing claim watcher to bus events")?,
        };
        nc.flush_timeout(SUBSCRIBE_FLUSH_TIMEOUT)
            .context("flushing claim watcher subscriptions")?;
        #[cfg(test)]
        let dropped_signal = sub.dropped_signal();

        let (ctx, cancel) = Context::with_cancel(&Context::background());
        let (done_tx, done_rx) = mpsc::channel();
        // Remote `status` / `list` RPCs use `rpc_timeout` (default: `DEFAULT_RPC_TIMEOUT`,
        // the existing bus RPC deadline) and are canceled immediately on `stop()`.
        let rpc = RpcClient::new(nc, rpc_timeout);
        let inner = Arc::new(Inner {
            local_host,
            svc,
            rpc,
            log,
            cancel,
            state: Mutex::new(WatcherState {
                done: Some(done_rx),
                stopped: false,
            }),
            liveness: Mutex::new(LivenessState::default()),
            progress: (Mutex::new(Progress::default()), Condvar::new()),
            confirming: Mutex::new(()),
            #[cfg(test)]
            dropped_signal,
        });
        let me = Arc::clone(&inner);
        let thread = std::thread::Builder::new()
            .name("agent-bus-claims".to_string())
            .spawn(move || {
                me.run(&ctx, &mut sub);
                let _ = sub.unsubscribe();
                let _ = done_tx.send(());
            });
        if let Err(e) = thread {
            inner.cancel.cancel();
            inner.state.lock().unwrap().done = None;
            return Err(anyhow::anyhow!("starting claim watcher thread: {e}"));
        }
        Ok(Self { inner })
    }

    /// Stops the watcher and waits up to [`STOP_WAIT`] for its thread to finish.
    /// Safe to call multiple times.
    pub fn stop(&self) {
        let done = {
            let mut st = self.inner.state.lock().unwrap();
            st.stopped = true;
            st.done.take()
        };
        self.inner.cancel.cancel();
        if let Some(done) = done {
            let _ = done.recv_timeout(STOP_WAIT);
        }
    }

    /// Cancels the watcher context without waiting for its thread (tests).
    #[cfg(test)]
    pub fn cancel_now(&self) {
        self.inner.cancel.cancel();
    }

    /// Number of bus messages processed so far (tests).
    #[cfg(test)]
    pub fn events_handled(&self) -> usize {
        self.inner.progress.0.lock().unwrap().events_handled
    }

    /// Number of reconcile passes completed so far (tests).
    #[cfg(test)]
    pub fn reconciles_completed(&self) -> usize {
        self.inner.progress.0.lock().unwrap().reconciles_completed
    }

    /// Number of owner status confirmations issued so far (tests).
    #[cfg(test)]
    pub fn confirmations(&self) -> usize {
        self.inner.progress.0.lock().unwrap().confirmations
    }

    /// Number of times `confirm_owner` was entered (before acquiring `confirming`) (tests).
    #[cfg(test)]
    pub fn confirmations_entered(&self) -> usize {
        self.inner.progress.0.lock().unwrap().confirmations_entered
    }

    /// Number of task-store `List` queries performed so far (tests).
    #[cfg(test)]
    pub fn store_reads(&self) -> usize {
        self.inner.progress.0.lock().unwrap().store_reads
    }

    /// Blocks on a condition variable (zero sleeps) until at least `target` bus
    /// events have been handled, or `timeout` elapses.
    #[cfg(test)]
    pub fn wait_events(&self, target: usize, timeout: Duration) -> bool {
        self.wait_progress(|p| p.events_handled >= target, timeout)
    }

    /// Blocks on a condition variable (zero sleeps) until at least `target`
    /// reconcile passes have completed, or `timeout` elapses.
    #[cfg(test)]
    pub fn wait_reconciles(&self, target: usize, timeout: Duration) -> bool {
        self.wait_progress(|p| p.reconciles_completed >= target, timeout)
    }

    /// Blocks on a condition variable (zero sleeps) until `confirm_owner` has been
    /// entered at least `target` times, or `timeout` elapses.
    #[cfg(test)]
    pub fn wait_confirmations_entered(&self, target: usize, timeout: Duration) -> bool {
        self.wait_progress(|p| p.confirmations_entered >= target, timeout)
    }

    /// Holds back confirmation checks until the guard drops (tests).
    #[cfg(test)]
    pub fn hold_confirmations(&self) -> std::sync::MutexGuard<'_, ()> {
        self.inner.confirming.lock().unwrap()
    }

    /// Total number of bus messages dropped by the subscription's bounded queue (tests).
    #[cfg(test)]
    pub fn dropped_count(&self) -> usize {
        self.inner.dropped_signal.count()
    }

    /// Blocks on a condition variable (zero sleeps) until the subscription's
    /// bounded queue has dropped at least `target` messages (and latched
    /// `dropped`), or `timeout` elapses (tests).
    #[cfg(test)]
    pub fn wait_dropped_count(&self, target: usize, timeout: Duration) -> bool {
        self.inner.dropped_signal.wait_count(target, timeout)
    }

    #[cfg(test)]
    fn wait_progress(&self, pred: impl Fn(&Progress) -> bool, timeout: Duration) -> bool {
        let deadline = std::time::Instant::now() + timeout;
        let (lock, cvar) = &self.inner.progress;
        let mut guard = lock.lock().unwrap();
        while !pred(&guard) {
            let Some(rem) = deadline.checked_duration_since(std::time::Instant::now()) else {
                return false;
            };
            let (g, res) = cvar.wait_timeout(guard, rem).unwrap();
            guard = g;
            if res.timed_out() {
                return pred(&guard);
            }
        }
        true
    }
}

impl Drop for ClaimWatcher {
    fn drop(&mut self) {
        self.stop();
    }
}

impl Inner {
    fn run(self: &Arc<Self>, ctx: &Context, sub: &mut agent_bus::Subscription) {
        // One event-triggered reconciliation pass at watcher start.
        self.reconcile_all(ctx, "start", true);

        loop {
            if ctx.is_done() {
                break;
            }
            if sub.take_dropped() {
                self.drain_and_handle_dropped(ctx, sub, None);
                continue;
            }
            let msg = match sub.next_msg_ctx(ctx) {
                Ok(m) => m,
                Err(e) if is_canceled(&e) => break,
                Err(e) => {
                    (self.log)(&format!(
                        "agent bus: claim watcher subscription closed: {e:#}"
                    ));
                    break;
                }
            };
            if sub.take_dropped() {
                self.drain_and_handle_dropped(ctx, sub, Some(msg));
                continue;
            }
            self.handle_msg_inner(ctx, &msg, true);
            self.note_event_handled();
        }
    }

    /// Empties the saturated subscription queue before reconciling so a burst
    /// does not cascade into repeated `dropped` reconciliations while RPCs are
    /// in flight, skips stale pre-drop `Alive` messages (since `host_up` is
    /// cleared), and still processes any buffered release-candidate events.
    fn drain_and_handle_dropped(
        &self,
        ctx: &Context,
        sub: &mut agent_bus::Subscription,
        first: Option<Msg>,
    ) {
        const MAX_DROP_DRAIN: usize = 65_536;
        let mut drained = Vec::new();
        if let Some(m) = first {
            drained.push(m);
        }
        while drained.len() < MAX_DROP_DRAIN {
            match sub.try_next() {
                Some(m) => drained.push(m),
                None => break,
            }
        }
        // Collapse any drops latched while draining the backlog into this
        // single reconcile pass.
        let _ = sub.take_dropped();
        self.handle_dropped(ctx);
        for msg in &drained {
            if ctx.is_done() {
                break;
            }
            if host_of_key(&msg.subject, "alive").is_empty() {
                self.handle_msg_inner(ctx, msg, false);
            }
            self.note_event_handled();
        }
    }

    fn handle_dropped(&self, ctx: &Context) {
        // A dropped queue may have missed `Alive(down)` for any peer, so clear
        // every cached `host_up` entry before reconciling and do NOT re-mark
        // `host_up` from this pass: a subsequent `Alive(up)` will always be
        // treated as a real state change.
        self.liveness.lock().unwrap().host_up.clear();
        self.reconcile_all(ctx, "connected (dropped)", false);
    }

    fn note_event_handled(&self) {
        let (lock, cvar) = &self.progress;
        let mut p = lock.lock().unwrap();
        p.events_handled += 1;
        cvar.notify_all();
    }

    fn note_reconcile_completed(&self) {
        let (lock, cvar) = &self.progress;
        let mut p = lock.lock().unwrap();
        p.reconciles_completed += 1;
        cvar.notify_all();
    }

    fn note_confirmation_entered(&self) {
        let (lock, cvar) = &self.progress;
        let mut p = lock.lock().unwrap();
        p.confirmations_entered += 1;
        cvar.notify_all();
    }

    fn note_confirmation(&self) {
        let (lock, cvar) = &self.progress;
        let mut p = lock.lock().unwrap();
        p.confirmations += 1;
        cvar.notify_all();
    }

    fn note_store_read(&self) {
        let (lock, cvar) = &self.progress;
        let mut p = lock.lock().unwrap();
        p.store_reads += 1;
        cvar.notify_all();
    }

    /// Resolves `host` ignoring case and through former host names (local
    /// `previous_hosts` and trusted peers' `aka` lists), matching `name@host`
    /// resolution elsewhere.
    fn canonical_host(&self, host: &str) -> String {
        canonical_host(self.svc.config().bus_dir(), &self.local_host, host)
    }

    fn is_local_host(&self, host: &str) -> bool {
        self.canonical_host(host) == self.local_host
    }

    fn handle_msg_inner(&self, ctx: &Context, msg: &Msg, allow_retry: bool) {
        let alive_host = host_of_key(&msg.subject, "alive");
        if !alive_host.is_empty() {
            self.handle_alive(ctx, alive_host, !msg.is_delete());
            return;
        }
        if msg.subject.ends_with("/status") {
            match decode_status_event(msg) {
                Ok(ev) => self.handle_status(ctx, &ev, allow_retry),
                Err(e) => (self.log)(&format!("agent bus: claim watcher: {e:#}")),
            }
            return;
        }
        if msg.subject.ends_with("/lifecycle") {
            match decode_agent_change(msg) {
                Ok(ev) => self.handle_lifecycle(ctx, &ev, allow_retry),
                Err(e) => (self.log)(&format!("agent bus: claim watcher: {e:#}")),
            }
        }
    }

    fn handle_alive(&self, ctx: &Context, raw_host: &str, up: bool) {
        let host = self.canonical_host(raw_host);
        if host == self.local_host {
            let reconnected = {
                let mut st = self.liveness.lock().unwrap();
                let reconnected = if up && !st.own_started {
                    st.own_started = true;
                    false
                } else {
                    up && st.own_up == Some(false)
                };
                st.own_up = Some(up);
                st.host_up.insert(host, up);
                reconnected
            };
            if reconnected {
                self.reconcile_all(ctx, "connected (reconnected)", false);
            }
            return;
        }

        if !up {
            // `OwnerEvent::HostAlive { up: false }` always holds: host link
            // dropped means agent state is unknown, not ended.
            let mut st = self.liveness.lock().unwrap();
            st.host_up.insert(host.clone(), false);
            st.retry_reconcile.remove(&host);
            return;
        }

        let already_up = self.liveness.lock().unwrap().host_up.get(&host) == Some(&true);
        if already_up {
            return;
        }
        // Only record `host_up[host] = true` once reconciliation succeeds (or
        // sees no claims for `host`), so a failed or timed-out `list` leaves
        // `host_up` unset and `retry_reconcile` set for the next event or `Alive(up)`.
        self.reconcile_host(ctx, &host, "alive (up)", true);
    }

    /// If `canon_host` had a failed reconcile `list` earlier, retry reconciliation
    /// now that an event proved the host is reachable.
    fn retry_failed_reconcile_if_needed(&self, ctx: &Context, canon_host: &str) {
        let needs_retry = self
            .liveness
            .lock()
            .unwrap()
            .retry_reconcile
            .contains(canon_host);
        if needs_retry {
            self.reconcile_host(ctx, canon_host, "event after failed reconcile", false);
        }
    }

    fn handle_status(&self, ctx: &Context, ev: &StatusEvent, allow_retry: bool) {
        let canon_host = self.canonical_host(&ev.host);
        if allow_retry {
            self.retry_failed_reconcile_if_needed(ctx, &canon_host);
        }

        let status = Status::from_name(&ev.status);
        let owner_ev = OwnerEvent::Status {
            status,
            end_reason: ev.end_reason.as_str(),
        };
        // Fast path: skip the store read entirely for status events that always hold.
        if claim_on_event(TaskState::InProgress, owner_ev) != ClaimDecision::ConfirmThenRelease {
            return;
        }

        let items = match self.in_progress_for_owner(&canon_host, &ev.agent) {
            Ok(v) if !v.is_empty() => v,
            Ok(_) => return,
            Err(e) => {
                (self.log)(&format!(
                    "agent bus: claim watcher reading claims for {}@{canon_host}: {e:#}",
                    ev.agent
                ));
                return;
            }
        };

        let confirmed = match self.confirm_owner(ctx, &canon_host, &ev.agent) {
            Ok(c) => c,
            Err(e) => {
                if !is_canceled(&e) {
                    (self.log)(&format!(
                        "agent bus: claim watcher could not confirm {}@{canon_host} (holding claim): {e:#}",
                        ev.agent
                    ));
                }
                return;
            }
        };

        let event_desc = if ev.end_reason.is_empty() {
            format!("status {}", status.as_str())
        } else {
            format!("status {} ({})", status.as_str(), ev.end_reason)
        };
        let note = format!(
            "auto-released claim for {}@{canon_host}: observed {event_desc}; confirmed {} via status",
            ev.agent,
            confirmed.describe()
        );
        for item in &items {
            if ctx.is_done() {
                return;
            }
            if claim_after_confirm(item.state, owner_ev, confirmed.as_ref()) {
                self.release_item(ctx, item, &note);
            }
        }
    }

    fn handle_lifecycle(&self, ctx: &Context, ev: &AgentChangeEvent, allow_retry: bool) {
        let canon_host = self.canonical_host(&ev.host);
        if allow_retry {
            self.retry_failed_reconcile_if_needed(ctx, &canon_host);
        }

        let owner_ev = OwnerEvent::AgentChange {
            change: ev.change.as_str(),
            reason: ev.reason.as_str(),
        };
        // Fast path: skip the store read for lifecycle events that always hold
        // (`spawned`, `removed (replaced)`, unknown reasons).
        if claim_on_event(TaskState::InProgress, owner_ev) != ClaimDecision::ConfirmThenRelease {
            return;
        }

        let items = match self.in_progress_for_owner(&canon_host, &ev.agent) {
            Ok(v) if !v.is_empty() => v,
            Ok(_) => return,
            Err(e) => {
                (self.log)(&format!(
                    "agent bus: claim watcher reading claims for {}@{canon_host}: {e:#}",
                    ev.agent
                ));
                return;
            }
        };

        let confirmed = match self.confirm_owner(ctx, &canon_host, &ev.agent) {
            Ok(c) => c,
            Err(e) => {
                if !is_canceled(&e) {
                    (self.log)(&format!(
                        "agent bus: claim watcher could not confirm {}@{canon_host} (holding claim): {e:#}",
                        ev.agent
                    ));
                }
                return;
            }
        };

        let is_local = canon_host == self.local_host;
        let is_explicit_removal = ev.change == AGENT_CHANGE_REMOVED
            && matches!(
                ev.reason.as_str(),
                AGENT_CHANGE_REASON_CLEANUP | AGENT_CHANGE_REASON_FAILED_SPAWN
            );
        let event_desc = if ev.reason.is_empty() {
            format!("lifecycle {} (no reason; legacy host)", ev.change)
        } else {
            format!("lifecycle {} ({})", ev.change, ev.reason)
        };
        for item in &items {
            if ctx.is_done() {
                return;
            }
            if claim_after_confirm(item.state, owner_ev, confirmed.as_ref()) {
                let note = format!(
                    "auto-released claim for {}@{canon_host}: observed {event_desc}; confirmed {} via status",
                    ev.agent,
                    confirmed.describe()
                );
                self.release_item(ctx, item, &note);
            } else if is_local
                && is_explicit_removal
                && self.local_claim_run_closed(item.claim_run_id)
                && claim_after_confirm(item.state, owner_ev, ConfirmedOwnerStatus::Absent)
            {
                // Local owner's recorded run is closed, even though a new agent
                // with the same name has already been spawned before confirmation.
                let note = format!(
                    "auto-released claim for {}@{canon_host}: observed {event_desc}; confirmed claiming run #{} closed (name respawned)",
                    ev.agent, item.claim_run_id
                );
                self.release_item(ctx, item, &note);
            }
        }
    }

    /// Reconciles every host currently holding `in_progress` claims (one `list` per host).
    fn reconcile_all(&self, ctx: &Context, trigger: &str, mark_host_up: bool) {
        let items = match self.all_in_progress() {
            Ok(v) => v,
            Err(e) => {
                (self.log)(&format!(
                    "agent bus: claim watcher listing claims for reconcile ({trigger}): {e:#}"
                ));
                self.note_reconcile_completed();
                return;
            }
        };
        let mut by_host: BTreeMap<String, Vec<TaskItem>> = BTreeMap::new();
        for item in items {
            if item.claim_host.is_empty() || item.claim_agent.is_empty() {
                continue;
            }
            let canon = self.canonical_host(&item.claim_host);
            by_host.entry(canon).or_default().push(item);
        }
        for (host, host_items) in by_host {
            if ctx.is_done() {
                break;
            }
            self.reconcile_host_items(ctx, &host, &host_items, trigger, mark_host_up);
        }
        self.note_reconcile_completed();
    }

    /// Reconciles one canonical host if it currently holds any `in_progress` claims.
    fn reconcile_host(&self, ctx: &Context, canon_host: &str, trigger: &str, mark_host_up: bool) {
        let items = match self.all_in_progress() {
            Ok(v) => v
                .into_iter()
                .filter(|it| {
                    !it.claim_host.is_empty()
                        && !it.claim_agent.is_empty()
                        && self.canonical_host(&it.claim_host) == canon_host
                })
                .collect::<Vec<_>>(),
            Err(e) => {
                (self.log)(&format!(
                    "agent bus: claim watcher listing claims for {canon_host} ({trigger}): {e:#}"
                ));
                return;
            }
        };
        if items.is_empty() {
            self.record_reconcile_list_succeeded(canon_host, mark_host_up);
            return;
        }
        self.reconcile_host_items(ctx, canon_host, &items, trigger, mark_host_up);
        self.note_reconcile_completed();
    }

    /// Runs one `list` for canonical `host` and confirms/releases any owner that
    /// is absent with recorded releasing provenance (`claim_run_id` closed for
    /// local owners; `self_claimed` for remote owners) or ended with `parent`.
    fn reconcile_host_items(
        &self,
        ctx: &Context,
        host: &str,
        items: &[TaskItem],
        trigger: &str,
        mark_host_up: bool,
    ) {
        let is_local = host == self.local_host;
        let mut by_agent: BTreeMap<&str, Vec<&TaskItem>> = BTreeMap::new();
        for item in items {
            by_agent
                .entry(item.claim_agent.as_str())
                .or_default()
                .push(item);
        }

        // One `list` for `host`, yielding present agents and their listed status.
        let listed: HashMap<String, (Status, String)> = if is_local {
            let agents = match self.svc.list() {
                Ok(a) => a,
                Err(e) => {
                    (self.log)(&format!(
                        "agent bus: claim watcher listing local agents for reconcile ({trigger}): {e:#}"
                    ));
                    self.record_reconcile_list_failed(host);
                    return;
                }
            };
            let mut map = HashMap::with_capacity(agents.len());
            for a in agents {
                // Only resolve local status for agents that hold a claim on this host.
                let (status, end_reason) = if by_agent.contains_key(a.name.as_str()) {
                    match self.svc.status_info(&a.name) {
                        Ok(info) => (
                            Status::from_name(&info.status.to_string()),
                            info.end_reason.as_str().to_string(),
                        ),
                        Err(_) => (Status::Unknown, String::new()),
                    }
                } else {
                    (Status::Unknown, String::new())
                };
                map.insert(a.name, (status, end_reason));
            }
            map
        } else {
            // Bounded by `self.rpc_timeout` (default `agent_bus::DEFAULT_RPC_TIMEOUT`,
            // the existing bus RPC deadline) and canceled on `stop()`.
            let agents = match self.rpc.list(ctx, host) {
                Ok(a) => a,
                Err(e) => {
                    if !is_canceled(&e) {
                        (self.log)(&format!(
                            "agent bus: claim watcher listing host {host} for reconcile ({trigger}): {e:#}"
                        ));
                        self.record_reconcile_list_failed(host);
                    }
                    return;
                }
            };
            let mut map = HashMap::with_capacity(agents.len());
            for a in agents {
                map.insert(a.name, (Status::from_name(&a.status), a.end_reason));
            }
            map
        };

        self.record_reconcile_list_succeeded(host, mark_host_up);

        for (agent, owner_items) in by_agent {
            if ctx.is_done() {
                break;
            }
            let provenance_ok: Vec<bool> = owner_items
                .iter()
                .map(|it| self.absent_owner_provenance_allows_release(it, is_local))
                .collect();

            let needs_confirm = match listed.get(agent) {
                Some((status, end_reason)) => claim_on_reconcile(
                    TaskState::InProgress,
                    true,
                    ConfirmedOwnerStatus::Present {
                        status: *status,
                        end_reason: end_reason.as_str(),
                    },
                ),
                None => provenance_ok.iter().any(|&ok| {
                    claim_on_reconcile(TaskState::InProgress, ok, ConfirmedOwnerStatus::Absent)
                }),
            };

            if !needs_confirm {
                continue;
            }

            let confirmed = match self.confirm_owner(ctx, host, agent) {
                Ok(c) => c,
                Err(e) => {
                    if !is_canceled(&e) {
                        (self.log)(&format!(
                            "agent bus: claim watcher could not confirm {agent}@{host} during reconcile ({trigger}): {e:#}"
                        ));
                    }
                    continue;
                }
            };

            let note = format!(
                "auto-released claim for {agent}@{host}: reconcile ({trigger}); confirmed {} via status",
                confirmed.describe()
            );
            for (item, ok) in owner_items.iter().zip(provenance_ok) {
                if ctx.is_done() {
                    return;
                }
                if claim_on_reconcile(item.state, ok, confirmed.as_ref()) {
                    self.release_item(ctx, item, &note);
                }
            }
        }
    }

    fn record_reconcile_list_succeeded(&self, host: &str, mark_host_up: bool) {
        let mut st = self.liveness.lock().unwrap();
        st.retry_reconcile.remove(host);
        if mark_host_up && host != self.local_host {
            st.host_up.insert(host.to_string(), true);
        }
    }

    fn record_reconcile_list_failed(&self, host: &str) {
        let mut st = self.liveness.lock().unwrap();
        if host != self.local_host {
            st.host_up.remove(host);
        }
        st.retry_reconcile.insert(host.to_string());
    }

    /// Confirms `agent@host`'s current status once via local `status_info` (this host)
    /// or `OP_STATUS` (another host, bounded by [`DEFAULT_RPC_TIMEOUT`]).
    fn confirm_owner(
        &self,
        ctx: &Context,
        host: &str,
        agent: &str,
    ) -> anyhow::Result<ConfirmedStatus> {
        self.note_confirmation_entered();
        let _held = self.confirming.lock().unwrap();
        self.note_confirmation();
        if self.is_local_host(host) {
            match self.svc.status_info(agent) {
                Ok(info) => Ok(ConfirmedStatus::Present {
                    status: Status::from_name(&info.status.to_string()),
                    end_reason: info.end_reason.as_str().to_string(),
                }),
                Err(e) if is_local_agent_not_found(&e, agent) => Ok(ConfirmedStatus::Absent),
                Err(e) => Err(e),
            }
        } else {
            let ref_ = AgentRef {
                name: agent.to_string(),
                host: host.to_string(),
            };
            // Bounded by `self.rpc_timeout` (default `agent_bus::DEFAULT_RPC_TIMEOUT`,
            // the existing bus RPC deadline) so an unresponsive peer never wedges the
            // watcher, and canceled immediately on `ClaimWatcher::stop`.
            match self.rpc.status(ctx, &ref_) {
                Ok(resp) => Ok(ConfirmedStatus::Present {
                    status: Status::from_name(&resp.status),
                    end_reason: resp.end_reason,
                }),
                Err(e) if is_remote_agent_not_found(&e, agent) => Ok(ConfirmedStatus::Absent),
                Err(e) => Err(e),
            }
        }
    }

    /// Releases `item` via `AgentService::tasks` (`TaskAction::Update` with
    /// `release: true`), guarded by `ctx.is_done()`, `expected_version` CAS, and
    /// `claimed_at`/`claim_run_id` verification on conflict retry so a concurrent
    /// move to `review` or re-claim by the same name is never clobbered.
    fn release_item(&self, ctx: &Context, item: &TaskItem, note: &str) {
        if ctx.is_done() {
            return;
        }
        let caller = TaskCaller::local(&self.local_host, WATCHER_CALLER, None);
        let mut version = item.version;
        for attempt in 0..2 {
            if ctx.is_done() {
                return;
            }
            let req = TaskRequest::new(TaskAction::Update(Box::new(TaskUpdateRequest {
                id: item.id.clone(),
                release: true,
                note: note.to_string(),
                expected_version: Some(version),
                ..Default::default()
            })));
            match self.svc.tasks(&caller, req) {
                Ok(_) => {
                    (self.log)(&format!(
                        "agent bus: released task {} ({}): {note}",
                        item.id, item.owner
                    ));
                    return;
                }
                Err(e) if attempt == 0 && e.downcast_ref::<TaskUpdateConflictError>().is_some() => {
                    // Re-read once: if the item moved out of `in_progress`,
                    // changed owner, or was re-claimed (`claimed_at` /
                    // `claim_run_id` changed), the earlier confirmation is
                    // stale — leave it alone.
                    let current = match self.svc.tasks(
                        &caller,
                        TaskRequest::new(TaskAction::Show {
                            id: item.id.clone(),
                        }),
                    ) {
                        Ok(TaskReply::Detail(d)) => d.item,
                        _ => return,
                    };
                    if current.state != TaskState::InProgress
                        || current.owner != item.owner
                        || current.claimed_at != item.claimed_at
                        || current.claim_run_id != item.claim_run_id
                    {
                        return;
                    }
                    version = current.version;
                }
                Err(e) => {
                    (self.log)(&format!(
                        "agent bus: releasing task {} ({}): {e:#}",
                        item.id, item.owner
                    ));
                    return;
                }
            }
        }
    }

    /// Lists `in_progress` items whose `claim_agent == agent` and whose
    /// `claim_host` resolves (case-insensitively and across host renames/`aka`)
    /// to `canon_host`.
    fn in_progress_for_owner(
        &self,
        canon_host: &str,
        agent: &str,
    ) -> anyhow::Result<Vec<TaskItem>> {
        let items = self.all_in_progress()?;
        Ok(items
            .into_iter()
            .filter(|it| {
                it.claim_agent == agent
                    && !it.claim_host.is_empty()
                    && self.canonical_host(&it.claim_host) == canon_host
            })
            .collect())
    }

    /// Lists every `in_progress` item in the local task store.
    fn all_in_progress(&self) -> anyhow::Result<Vec<TaskItem>> {
        self.note_store_read();
        let caller = TaskCaller::local(&self.local_host, WATCHER_CALLER, None);
        let reply = self.svc.tasks(
            &caller,
            TaskRequest::new(TaskAction::List(TaskListRequest {
                state: Some(TaskState::InProgress),
                ..Default::default()
            })),
        )?;
        match reply {
            TaskReply::Items(items) => Ok(items),
            other => anyhow::bail!("unexpected task list reply: {other:?}"),
        }
    }

    /// Exact provenance check for releasing an absent owner during reconciliation:
    /// - local owner (store host): `claim_run_id != 0` and that run is closed
    ///   in `runs` (read by id, zero wall-clock comparisons);
    /// - remote owner: `self_claimed` (claimed directly by the agent, no `--as`/`--owner`).
    ///
    /// Everything else holds (unresolvable pre-assigned owners, remote `--as`
    /// owners, human `person@host` claims, or local claims whose run is open).
    fn absent_owner_provenance_allows_release(&self, item: &TaskItem, is_local: bool) -> bool {
        if is_local {
            self.local_claim_run_closed(item.claim_run_id)
        } else {
            item.self_claimed
        }
    }

    /// Reports whether `run_id` (`> 0`) exists in the store host's `runs` table
    /// and is closed (`!ended_at.is_zero()`).
    fn local_claim_run_closed(&self, run_id: i64) -> bool {
        if run_id <= 0 {
            return false;
        }
        match self.svc.storage().get_run(run_id) {
            Ok(Some(run)) => !run.ended_at.is_zero(),
            _ => false,
        }
    }
}

/// Reports whether a local `status_info` error is [`AgentNotFoundError`] for
/// the exact `agent` being confirmed (not another agent or a store/backend error).
fn is_local_agent_not_found(err: &anyhow::Error, agent: &str) -> bool {
    err.downcast_ref::<AgentNotFoundError>()
        .is_some_and(|nf| nf.name == agent)
}

/// Reports whether a remote `OP_STATUS` error is [`AgentNotFoundError`] from the
/// serving host (rather than unreachable, timed out, or a store/backend error).
///
/// [`AgentNotFoundError`]'s `Display` (`crates/agent-service/src/service/errors.rs`)
/// is the sole producer of `agent "<name>" not found...` on the `OP_STATUS` path
/// (pinned by `remote_not_found_pins_agent_not_found_display`).
fn is_remote_agent_not_found(err: &anyhow::Error, agent: &str) -> bool {
    let prefix = format!("agent {} not found", quote(agent));
    err.chain().any(|e| {
        e.downcast_ref::<RemoteError>()
            .is_some_and(|re| re.msg.starts_with(&prefix))
    })
}

#[cfg(test)]
#[path = "bus_claims_test.rs"]
mod tests;
