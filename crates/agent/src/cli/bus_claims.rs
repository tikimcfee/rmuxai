//! `agent bus run`'s event-driven claim liveness watcher (`docs/TASKS.md`, section 6).
//!
//! Runs inside `serve_bus` only while this host serves the fleet task store
//! (`serve_tasks` is true). Zero timers, zero TTLs, zero polling intervals, zero sleeps:
//!
//! - Subscribes to the exact single-chunk wildcard keys `subject_status("*", "*")`,
//!   `subject_lifecycle("*", "*")`, and `subject_alive("*")` (single-chunk wildcards
//!   cross Zenoh links; `**` does not).
//! - On each status or lifecycle event, looks up `in_progress` items owned by that
//!   `agent@host`; if there are none, does nothing.
//! - Delegates every hold/release decision to `agent_service::task_claims`
//!   (`claim_on_event`, `claim_after_confirm`, `claim_on_reconcile`).
//! - Before releasing, always confirms once via local `AgentService::status_info`
//!   (for this host) or `OP_STATUS` (for another host, bounded by
//!   [`agent_bus::DEFAULT_RPC_TIMEOUT`]).
//! - Releases through `AgentService::tasks` (`TaskAction::Update` with `release: true`)
//!   as `TaskCaller::local(<store_host>, "claim-watcher", None)`, leaving a release note
//!   naming both the triggering event and the confirmation result.
//! - Reconciles strictly by events — one `list` per claim-holding host at watcher start,
//!   on `Connected(reconnected|dropped)`, and on `Alive(up: true)` for a host that holds
//!   `in_progress` claims.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::{Arc, Condvar, Mutex, mpsc};
use std::time::Duration;

use agent_base::gostd::strconv::quote;
use agent_base::types::Status;
use agent_bus::{
    AGENT_CHANGE_REMOVED, AGENT_CHANGE_SPAWNED, AgentChangeEvent, AgentRef, CancelFn, Conn,
    Context, DEFAULT_RPC_TIMEOUT, Msg, RemoteError, RpcClient, StatusEvent, SubscribeKey,
    TaskAction, TaskItem, TaskListRequest, TaskNoteKind, TaskReply, TaskRequest, TaskState,
    TaskUpdateRequest, decode_agent_change, decode_status_event, host_of_key, is_canceled,
    subject_alive, subject_lifecycle, subject_status,
};
use agent_service::{
    AgentNotFoundError, AgentService, ClaimDecision, ConfirmedOwnerStatus, OwnerEvent, TaskCaller,
    claim_after_confirm, claim_on_event, claim_on_reconcile,
};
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
    /// Hosts currently known up from `Alive` tokens or a successful startup reconcile,
    /// and whether this host's own alive token was seen down (so its return is
    /// `Connected(reconnected)`).
    liveness: Mutex<LivenessState>,
    /// `(host, agent)` pairs observed live via `list`, `StatusEvent`, or `spawned`
    /// lifecycle events in this watcher's lifetime.
    seen_live: Mutex<HashSet<(String, String)>>,
    /// Event-driven progress counters for deterministic synchronization in tests
    /// (zero polling/sleeps).
    progress: (Mutex<Progress>, Condvar),
    /// Held around each confirmation + release step (tests may lock to order events).
    confirming: Mutex<()>,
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
}

#[derive(Default)]
struct Progress {
    events_handled: usize,
    reconciles_completed: usize,
    confirmations: usize,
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

    /// [`ClaimWatcher::start`] with configurable RPC deadline and subscription queue
    /// capacity (for tests: short peer timeout, small queue to exercise `dropped`).
    pub fn start_with(
        nc: Conn,
        svc: Arc<AgentService>,
        log: Log,
        rpc_timeout: Duration,
        queue_capacity: Option<usize>,
    ) -> anyhow::Result<Self> {
        let local_host = svc.config().host.clone();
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
            seen_live: Mutex::new(HashSet::new()),
            progress: (Mutex::new(Progress::default()), Condvar::new()),
            confirming: Mutex::new(()),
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

    /// Holds back confirmation checks until the guard drops (tests).
    #[cfg(test)]
    pub fn hold_confirmations(&self) -> std::sync::MutexGuard<'_, ()> {
        self.inner.confirming.lock().unwrap()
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
                self.reconcile_all(ctx, "connected (dropped)", false);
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
                self.reconcile_all(ctx, "connected (dropped)", false);
            }
            self.handle_msg(ctx, &msg);
            self.note_event_handled();
        }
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

    fn note_confirmation(&self) {
        let (lock, cvar) = &self.progress;
        let mut p = lock.lock().unwrap();
        p.confirmations += 1;
        cvar.notify_all();
    }

    fn handle_msg(&self, ctx: &Context, msg: &Msg) {
        let alive_host = host_of_key(&msg.subject, "alive");
        if !alive_host.is_empty() {
            self.handle_alive(ctx, alive_host, !msg.is_delete());
            return;
        }
        if msg.subject.ends_with("/status") {
            match decode_status_event(msg) {
                Ok(ev) => self.handle_status(ctx, &ev),
                Err(e) => (self.log)(&format!("agent bus: claim watcher: {e:#}")),
            }
            return;
        }
        if msg.subject.ends_with("/lifecycle") {
            match decode_agent_change(msg) {
                Ok(ev) => self.handle_lifecycle(ctx, &ev),
                Err(e) => (self.log)(&format!("agent bus: claim watcher: {e:#}")),
            }
        }
    }

    fn handle_alive(&self, ctx: &Context, host: &str, up: bool) {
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
                st.host_up.insert(host.to_string(), up);
                reconnected
            };
            if reconnected {
                self.reconcile_all(ctx, "connected (reconnected)", false);
            }
            return;
        }

        let became_up = {
            let mut st = self.liveness.lock().unwrap();
            let prev = st.host_up.insert(host.to_string(), up);
            up && prev != Some(true)
        };
        if !up {
            // `OwnerEvent::HostAlive { up: false }` always holds: host link
            // dropped means agent state is unknown, not ended.
            return;
        }
        if became_up {
            self.reconcile_host(ctx, host, "alive (up)");
        }
    }

    fn handle_status(&self, ctx: &Context, ev: &StatusEvent) {
        self.mark_seen_live(&ev.host, &ev.agent);
        let items = match self.in_progress_for_owner(&ev.host, &ev.agent) {
            Ok(v) if !v.is_empty() => v,
            Ok(_) => return,
            Err(e) => {
                (self.log)(&format!(
                    "agent bus: claim watcher reading claims for {}@{}: {e:#}",
                    ev.agent, ev.host
                ));
                return;
            }
        };

        let status = Status::from_name(&ev.status);
        let owner_ev = OwnerEvent::Status {
            status,
            end_reason: ev.end_reason.as_str(),
        };
        if claim_on_event(TaskState::InProgress, owner_ev) != ClaimDecision::ConfirmThenRelease {
            return;
        }

        let confirmed = match self.confirm_owner(ctx, &ev.host, &ev.agent) {
            Ok(c) => c,
            Err(e) => {
                if !is_canceled(&e) {
                    (self.log)(&format!(
                        "agent bus: claim watcher could not confirm {}@{} (holding claim): {e:#}",
                        ev.agent, ev.host
                    ));
                }
                return;
            }
        };

        if matches!(confirmed, ConfirmedStatus::Present { .. }) {
            self.mark_seen_live(&ev.host, &ev.agent);
        }
        let event_desc = if ev.end_reason.is_empty() {
            format!("status {}", status.as_str())
        } else {
            format!("status {} ({})", status.as_str(), ev.end_reason)
        };
        let note = format!(
            "auto-released claim for {}@{}: observed {event_desc}; confirmed {} via status",
            ev.agent,
            ev.host,
            confirmed.describe()
        );
        for item in &items {
            if claim_after_confirm(item.state, owner_ev, confirmed.as_ref()) {
                self.release_item(item, &note);
            }
        }
        if confirmed == ConfirmedStatus::Absent {
            self.clear_seen_live(&ev.host, &ev.agent);
        }
    }

    fn handle_lifecycle(&self, ctx: &Context, ev: &AgentChangeEvent) {
        if ev.change == AGENT_CHANGE_SPAWNED {
            self.mark_seen_live(&ev.host, &ev.agent);
        }
        let items = match self.in_progress_for_owner(&ev.host, &ev.agent) {
            Ok(v) if !v.is_empty() => v,
            Ok(_) => {
                if ev.change == AGENT_CHANGE_REMOVED
                    && matches!(
                        ev.reason.as_str(),
                        agent_bus::AGENT_CHANGE_REASON_CLEANUP
                            | agent_bus::AGENT_CHANGE_REASON_FAILED_SPAWN
                    )
                {
                    self.clear_seen_live(&ev.host, &ev.agent);
                }
                return;
            }
            Err(e) => {
                (self.log)(&format!(
                    "agent bus: claim watcher reading claims for {}@{}: {e:#}",
                    ev.agent, ev.host
                ));
                return;
            }
        };

        let owner_ev = OwnerEvent::AgentChange {
            change: ev.change.as_str(),
            reason: ev.reason.as_str(),
        };
        if claim_on_event(TaskState::InProgress, owner_ev) != ClaimDecision::ConfirmThenRelease {
            return;
        }

        let confirmed = match self.confirm_owner(ctx, &ev.host, &ev.agent) {
            Ok(c) => c,
            Err(e) => {
                if !is_canceled(&e) {
                    (self.log)(&format!(
                        "agent bus: claim watcher could not confirm {}@{} (holding claim): {e:#}",
                        ev.agent, ev.host
                    ));
                }
                return;
            }
        };

        if matches!(confirmed, ConfirmedStatus::Present { .. }) {
            self.mark_seen_live(&ev.host, &ev.agent);
        }
        let event_desc = if ev.reason.is_empty() {
            format!("lifecycle {} (no reason; legacy host)", ev.change)
        } else {
            format!("lifecycle {} ({})", ev.change, ev.reason)
        };
        let note = format!(
            "auto-released claim for {}@{}: observed {event_desc}; confirmed {} via status",
            ev.agent,
            ev.host,
            confirmed.describe()
        );
        for item in &items {
            if claim_after_confirm(item.state, owner_ev, confirmed.as_ref()) {
                self.release_item(item, &note);
            }
        }
        if confirmed == ConfirmedStatus::Absent {
            self.clear_seen_live(&ev.host, &ev.agent);
        }
    }

    /// Reconciles every host currently holding `in_progress` claims (one `list` per host).
    fn reconcile_all(&self, ctx: &Context, trigger: &str, record_host_up: bool) {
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
            by_host
                .entry(item.claim_host.clone())
                .or_default()
                .push(item);
        }
        for (host, host_items) in by_host {
            if ctx.is_done() {
                break;
            }
            let listed = self.reconcile_host_items(ctx, &host, &host_items, trigger);
            if listed && record_host_up && host != self.local_host {
                self.liveness.lock().unwrap().host_up.insert(host, true);
            }
        }
        self.note_reconcile_completed();
    }

    /// Reconciles one host if it currently holds any `in_progress` claims.
    fn reconcile_host(&self, ctx: &Context, host: &str, trigger: &str) {
        let items = match self.all_in_progress() {
            Ok(v) => v
                .into_iter()
                .filter(|it| it.claim_host == host && !it.claim_agent.is_empty())
                .collect::<Vec<_>>(),
            Err(e) => {
                (self.log)(&format!(
                    "agent bus: claim watcher listing claims for {host} ({trigger}): {e:#}"
                ));
                return;
            }
        };
        if items.is_empty() {
            return;
        }
        let _ = self.reconcile_host_items(ctx, host, &items, trigger);
        self.note_reconcile_completed();
    }

    /// Runs one `list` for `host` and confirms/releases any owner that is gone
    /// from the record (and was seen live) or ended with a releasing reason.
    /// Returns `true` if `host`'s `list` succeeded.
    fn reconcile_host_items(
        &self,
        ctx: &Context,
        host: &str,
        items: &[TaskItem],
        trigger: &str,
    ) -> bool {
        let mut by_agent: BTreeMap<&str, Vec<&TaskItem>> = BTreeMap::new();
        for item in items {
            by_agent
                .entry(item.claim_agent.as_str())
                .or_default()
                .push(item);
        }

        // One `list` for `host`, yielding present agents and their listed status.
        let listed: HashMap<String, (Status, String)> = if host == self.local_host {
            let agents = match self.svc.list() {
                Ok(a) => a,
                Err(e) => {
                    (self.log)(&format!(
                        "agent bus: claim watcher listing local agents for reconcile ({trigger}): {e:#}"
                    ));
                    return false;
                }
            };
            let mut map = HashMap::with_capacity(agents.len());
            for a in agents {
                self.mark_seen_live(host, &a.name);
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
                    }
                    return false;
                }
            };
            let mut map = HashMap::with_capacity(agents.len());
            for a in agents {
                self.mark_seen_live(host, &a.name);
                map.insert(a.name, (Status::from_name(&a.status), a.end_reason));
            }
            map
        };

        for (agent, owner_items) in by_agent {
            if ctx.is_done() {
                break;
            }
            let was_seen: Vec<bool> = owner_items
                .iter()
                .map(|it| self.owner_was_seen_live(it))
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
                None => was_seen.iter().any(|&seen| {
                    claim_on_reconcile(TaskState::InProgress, seen, ConfirmedOwnerStatus::Absent)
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

            if matches!(confirmed, ConfirmedStatus::Present { .. }) {
                self.mark_seen_live(host, agent);
            }
            let note = format!(
                "auto-released claim for {agent}@{host}: reconcile ({trigger}); confirmed {} via status",
                confirmed.describe()
            );
            for (item, seen) in owner_items.iter().zip(was_seen) {
                if claim_on_reconcile(item.state, seen, confirmed.as_ref()) {
                    self.release_item(item, &note);
                }
            }
            if confirmed == ConfirmedStatus::Absent {
                self.clear_seen_live(host, agent);
            }
        }
        true
    }

    /// Confirms `agent@host`'s current status once via local `status_info` (this host)
    /// or `OP_STATUS` (another host, bounded by [`DEFAULT_RPC_TIMEOUT`]).
    fn confirm_owner(
        &self,
        ctx: &Context,
        host: &str,
        agent: &str,
    ) -> anyhow::Result<ConfirmedStatus> {
        let _held = self.confirming.lock().unwrap();
        self.note_confirmation();
        if host == self.local_host {
            match self.svc.status_info(agent) {
                Ok(info) => Ok(ConfirmedStatus::Present {
                    status: Status::from_name(&info.status.to_string()),
                    end_reason: info.end_reason.as_str().to_string(),
                }),
                Err(e) if e.downcast_ref::<AgentNotFoundError>().is_some() => {
                    Ok(ConfirmedStatus::Absent)
                }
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
    /// `release: true`), guarded by `expected_version` so a concurrent move to
    /// `review`/`green`/`landed` or reassignment is never clobbered.
    fn release_item(&self, item: &TaskItem, note: &str) {
        let caller = TaskCaller::local(&self.local_host, WATCHER_CALLER, None);
        let mut version = item.version;
        for attempt in 0..2 {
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
                Err(e) if attempt == 0 && format!("{e:#}").contains("update conflict") => {
                    // Re-read once: if the item concurrently moved out of
                    // `in_progress` or changed owner, leave it alone.
                    let current = match self.svc.tasks(
                        &caller,
                        TaskRequest::new(TaskAction::Show {
                            id: item.id.clone(),
                        }),
                    ) {
                        Ok(TaskReply::Detail(d)) => d.item,
                        _ => return,
                    };
                    if current.state != TaskState::InProgress || current.owner != item.owner {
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

    /// Lists `in_progress` items owned by `agent@host`.
    fn in_progress_for_owner(&self, host: &str, agent: &str) -> anyhow::Result<Vec<TaskItem>> {
        let caller = TaskCaller::local(&self.local_host, WATCHER_CALLER, None);
        let reply = self.svc.tasks(
            &caller,
            TaskRequest::new(TaskAction::List(TaskListRequest {
                state: Some(TaskState::InProgress),
                owner: format!("{agent}@{host}"),
                ..Default::default()
            })),
        )?;
        match reply {
            TaskReply::Items(items) => Ok(items),
            other => anyhow::bail!("unexpected task list reply: {other:?}"),
        }
    }

    /// Lists every `in_progress` item in the local task store.
    fn all_in_progress(&self) -> anyhow::Result<Vec<TaskItem>> {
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

    fn mark_seen_live(&self, host: &str, agent: &str) {
        self.seen_live
            .lock()
            .unwrap()
            .insert((host.to_string(), agent.to_string()));
    }

    fn clear_seen_live(&self, host: &str, agent: &str) {
        self.seen_live
            .lock()
            .unwrap()
            .remove(&(host.to_string(), agent.to_string()));
    }

    /// Determines `was_seen_live` for [`claim_on_reconcile`] when an owner is
    /// absent from `host`'s current `list`:
    ///
    /// 1. Previously observed live in this watcher's lifetime (`seen_live`).
    /// 2. On the store host itself, `runs` records every agent that ran and was
    ///    cleaned up (`has_closed_run_since(agent, claimed_at)`), distinguishing a
    ///    cleaned-up owner (even one assigned via `--as`) from an unresolvable
    ///    pre-assigned name or a human `person@host` caller.
    /// 3. On a remote host (whose `runs` table is not local), a self-claimed agent
    ///    (`claim_agent != "person"` and either `assigned_by` is empty or the latest
    ///    `claim` note was authored by `owner` itself at `claimed_at`) is treated as
    ///    previously live, whereas an owner assigned via `--owner`/`--as` that has
    ///    never been observed live holds as unresolvable.
    fn owner_was_seen_live(&self, item: &TaskItem) -> bool {
        if self
            .seen_live
            .lock()
            .unwrap()
            .contains(&(item.claim_host.clone(), item.claim_agent.clone()))
        {
            return true;
        }
        if item.claim_host == self.local_host {
            let since = agent_store::Time(item.claimed_at.0);
            return self
                .svc
                .storage()
                .has_closed_run_since(&item.claim_agent, &since)
                .unwrap_or(false);
        }
        if item.claim_agent != "person" {
            if item.assigned_by.is_empty() {
                return true;
            }
            if self.was_self_claimed_by_owner(item) {
                return true;
            }
        }
        false
    }

    /// Reports whether `item`'s most recent `claim` note was authored by
    /// `item.owner` itself at `item.claimed_at` (covers `create --owner a@h`
    /// followed by `a@h` self-claiming, where `claim_task_item` preserves
    /// `assigned_by`).
    fn was_self_claimed_by_owner(&self, item: &TaskItem) -> bool {
        let caller = TaskCaller::local(&self.local_host, WATCHER_CALLER, None);
        let Ok(TaskReply::Detail(detail)) = self.svc.tasks(
            &caller,
            TaskRequest::new(TaskAction::Show {
                id: item.id.clone(),
            }),
        ) else {
            return false;
        };
        detail
            .notes
            .iter()
            .rev()
            .find(|n| n.kind == TaskNoteKind::Claim)
            .is_some_and(|n| n.author == item.owner && n.created_at == item.claimed_at)
    }
}

/// Reports whether a remote `OP_STATUS` error is [`AgentNotFoundError`] from the
/// serving host (rather than unreachable, timed out, or a store/backend error).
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
