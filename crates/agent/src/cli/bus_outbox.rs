//! Event-driven local task outbox delivery watcher (`OutboxWatcher`, schema v3,
//! design S0 §5 + OK amendment).
//!
//! State-model guarantees (zero timers, zero polling, zero sleeps):
//! - **Single writer of acks:** only this host's `serve_bus` `OutboxWatcher`
//!   appends to `task_outbox_acks`.
//! - **Wake sources:**
//!   1. `rmux/*/serves/tasks` liveliness put (hub came up or link reconnected);
//!   2. its own start (with a liveliness get on leaves, or local drain on the
//!      hub **before** `serves/tasks` is declared);
//!   3. the local `control.sock` `outbox_appended` kick from the CLI.
//! - **Ordering & failure semantics:**
//!   - Drains pending entries in ascending `seq` order via `TaskAction::OutboxApply`.
//!   - On a leaf, a transport error stops the drain with **no acks** so entries
//!     wait for the next event. A domain refusal (`OutboxOutcome::Refused`) is
//!     acked `refused` with its text and never blocks later entries.
//!   - On the hub's local drain, **any** error is logged and acked `refused`
//!     with its text so the drain never holds `serves/tasks` back.

use std::collections::BTreeSet;
use std::sync::{Arc, Condvar, Mutex, mpsc};
use std::time::Duration;

use agent_bus::{
    CancelFn, Conn, Context, DEFAULT_RPC_TIMEOUT, Msg, OP_TASKS, OutboxAction, OutboxApplyRequest,
    OutboxEntry, OutboxOutcome, RpcClient, SubscribeKey, TaskAction, TaskReply, TaskRequest,
    Time as BusTime, host_of_key, is_canceled, subject_serves, task_store_hosts,
    task_store_hosts_ctx,
};
use agent_service::{AgentService, TaskCaller};
use agent_store::{OUTBOX_ACK_APPLIED, OUTBOX_ACK_REFUSED, Store, TaskOutboxRow, Time};
use anyhow::Context as _;

use super::bus_gone::Log;

/// How long [`OutboxWatcher::stop`] waits for worker threads after canceling.
const STOP_WAIT: Duration = Duration::from_secs(2);

/// Bounds the initial liveliness subscription flush before returning from `start`.
const SUBSCRIBE_FLUSH_TIMEOUT: Duration = Duration::from_secs(2);

/// Event-driven task outbox watcher running inside `agent bus run` on every host.
pub struct OutboxWatcher {
    inner: Arc<Inner>,
}

enum DeliveryMode {
    /// Leaf host: delivers pending entries over `OP_TASKS` to the remote hub
    /// advertising `serves/tasks`.
    Remote { rpc: RpcClient },
    /// Hub host: applies pending local entries directly against `AgentService`.
    Local { service: Arc<AgentService> },
}

struct Inner {
    own_host: String,
    store: Arc<Store>,
    mode: DeliveryMode,
    log: Log,
    cancel: CancelFn,
    wake: (Mutex<WakeState>, Condvar),
    threads: Mutex<ThreadState>,
    progress: (Mutex<Progress>, Condvar),
}

struct WakeState {
    wake_gen: u64,
    stopped: bool,
    serves_hosts: BTreeSet<String>,
}

struct ThreadState {
    stopped: bool,
    worker_done: Option<mpsc::Receiver<()>>,
    sub_done: Option<mpsc::Receiver<()>>,
}

#[derive(Default, Clone, Debug)]
struct Progress {
    drain_passes: usize,
    applied: usize,
    refused: usize,
    transport_errors: usize,
}

impl OutboxWatcher {
    /// Hub startup drain: drains all pending rows of this host's local
    /// `task_outbox` directly through `service` **before** `serves/tasks` is
    /// declared.
    ///
    /// Per the S0 OK amendment, any error (decode, domain, or store) is logged
    /// and acked `refused` with its text so this never holds `serves/tasks`
    /// back.
    pub fn drain_local_at_start(own_host: &str, service: &Arc<AgentService>, log: &Log) {
        let store = service.storage();
        drain_local_once(own_host, store, service, log, None);
    }

    /// Starts the watcher on a leaf host (subscribing `rmux/*/serves/tasks`).
    pub fn start_leaf(
        nc: Conn,
        own_host: String,
        store: Arc<Store>,
        log: Log,
    ) -> anyhow::Result<Self> {
        Self::start_leaf_with(nc, own_host, store, log, DEFAULT_RPC_TIMEOUT, None)
    }

    /// Starts the watcher on a leaf host, logging startup failures instead of
    /// aborting `serve_bus`.
    pub fn start_leaf_or_log(
        nc: Conn,
        own_host: String,
        store: Arc<Store>,
        log: Log,
    ) -> Option<Self> {
        match Self::start_leaf(nc, own_host, store, Arc::clone(&log)) {
            Ok(w) => Some(w),
            Err(e) => {
                log(&format!(
                    "agent bus: outbox watcher failed to start (continuing without it): {e:#}"
                ));
                None
            }
        }
    }

    /// Starts the watcher on the hub host (drains locally on `outbox_appended`
    /// kicks; initial drain runs synchronously via [`Self::drain_local_at_start`]
    /// before `serves/tasks` is declared).
    pub fn start_hub(
        own_host: String,
        service: Arc<AgentService>,
        log: Log,
    ) -> anyhow::Result<Self> {
        let store = Arc::clone(service.storage());
        let (ctx, cancel) = Context::with_cancel(&Context::background());
        let (worker_tx, worker_rx) = mpsc::channel();
        let inner = Arc::new(Inner {
            own_host,
            store,
            mode: DeliveryMode::Local { service },
            log,
            cancel,
            wake: (
                Mutex::new(WakeState {
                    wake_gen: 1,
                    stopped: false,
                    serves_hosts: BTreeSet::new(),
                }),
                Condvar::new(),
            ),
            threads: Mutex::new(ThreadState {
                stopped: false,
                worker_done: Some(worker_rx),
                sub_done: None,
            }),
            progress: (Mutex::new(Progress::default()), Condvar::new()),
        });
        let me = Arc::clone(&inner);
        let thread = std::thread::Builder::new()
            .name("agent-bus-outbox-hub".to_string())
            .spawn(move || {
                me.run_worker(&ctx);
                let _ = worker_tx.send(());
            });
        if let Err(e) = thread {
            inner.cancel.cancel();
            inner.threads.lock().unwrap().worker_done = None;
            return Err(anyhow::anyhow!("starting hub outbox watcher thread: {e}"));
        }
        Ok(Self { inner })
    }

    /// Starts the hub watcher, logging startup failures instead of aborting.
    pub fn start_hub_or_log(
        own_host: String,
        service: Arc<AgentService>,
        log: Log,
    ) -> Option<Self> {
        match Self::start_hub(own_host, service, Arc::clone(&log)) {
            Ok(w) => Some(w),
            Err(e) => {
                log(&format!(
                    "agent bus: hub outbox watcher failed to start (continuing without it): {e:#}"
                ));
                None
            }
        }
    }

    /// [`Self::start_leaf`] with configurable RPC timeout and subscription
    /// queue capacity (for deterministic tests).
    pub fn start_leaf_with(
        nc: Conn,
        own_host: String,
        store: Arc<Store>,
        log: Log,
        rpc_timeout: Duration,
        queue_capacity: Option<usize>,
    ) -> anyhow::Result<Self> {
        let keys = [SubscribeKey::Alive(subject_serves("*", OP_TASKS))];
        let mut sub = match queue_capacity {
            Some(cap) => nc
                .subscribe_keys_with(&keys, cap)
                .context("subscribing outbox watcher to serves/tasks")?,
            None => nc
                .subscribe_keys(&keys)
                .context("subscribing outbox watcher to serves/tasks")?,
        };
        nc.flush_timeout(SUBSCRIBE_FLUSH_TIMEOUT)
            .context("flushing outbox watcher subscriptions")?;

        let mut initial_serves = BTreeSet::new();
        if let Ok(hosts) = task_store_hosts(&nc) {
            for h in hosts {
                if !h.eq_ignore_ascii_case(&own_host) {
                    initial_serves.insert(h);
                }
            }
        }

        let (ctx, cancel) = Context::with_cancel(&Context::background());
        let (worker_tx, worker_rx) = mpsc::channel();
        let (sub_tx, sub_rx) = mpsc::channel();
        let rpc = RpcClient::new(nc, rpc_timeout);
        let inner = Arc::new(Inner {
            own_host,
            store,
            mode: DeliveryMode::Remote { rpc },
            log,
            cancel,
            wake: (
                Mutex::new(WakeState {
                    wake_gen: 1, // drain at start
                    stopped: false,
                    serves_hosts: initial_serves,
                }),
                Condvar::new(),
            ),
            threads: Mutex::new(ThreadState {
                stopped: false,
                worker_done: Some(worker_rx),
                sub_done: Some(sub_rx),
            }),
            progress: (Mutex::new(Progress::default()), Condvar::new()),
        });

        let me_worker = Arc::clone(&inner);
        let ctx_worker = ctx.clone();
        let worker_thread = std::thread::Builder::new()
            .name("agent-bus-outbox".to_string())
            .spawn(move || {
                me_worker.run_worker(&ctx_worker);
                let _ = worker_tx.send(());
            });
        if let Err(e) = worker_thread {
            inner.cancel.cancel();
            let _ = sub.unsubscribe();
            inner.threads.lock().unwrap().worker_done = None;
            inner.threads.lock().unwrap().sub_done = None;
            return Err(anyhow::anyhow!("starting outbox worker thread: {e}"));
        }

        let me_sub = Arc::clone(&inner);
        let sub_thread = std::thread::Builder::new()
            .name("agent-bus-outbox-sub".to_string())
            .spawn(move || {
                me_sub.run_sub(&ctx, &mut sub);
                let _ = sub.unsubscribe();
                let _ = sub_tx.send(());
            });
        if let Err(e) = sub_thread {
            inner.stop_inner();
            return Err(anyhow::anyhow!("starting outbox liveliness thread: {e}"));
        }

        Ok(Self { inner })
    }

    /// Returns a thread-safe kick callback wired into `control.sock`'s
    /// `outbox_appended` op so CLI appends wake the watcher immediately.
    pub fn kick_handle(&self) -> Arc<dyn Fn() + Send + Sync> {
        let inner = Arc::clone(&self.inner);
        Arc::new(move || inner.kick())
    }

    /// Wakes the watcher directly (equivalent to receiving `outbox_appended`).
    pub fn kick(&self) {
        self.inner.kick();
    }

    /// Stops the watcher and waits briefly for its background threads to exit.
    pub fn stop(&self) {
        self.inner.stop_inner();
    }

    #[cfg(test)]
    pub fn wait_applied(&self, target: usize, timeout: Duration) -> bool {
        self.wait_progress(|p| p.applied >= target, timeout)
    }

    #[cfg(test)]
    pub fn wait_refused(&self, target: usize, timeout: Duration) -> bool {
        self.wait_progress(|p| p.refused >= target, timeout)
    }

    #[cfg(test)]
    pub fn wait_transport_errors(&self, target: usize, timeout: Duration) -> bool {
        self.wait_progress(|p| p.transport_errors >= target, timeout)
    }

    #[cfg(test)]
    pub fn wait_drain_passes(&self, target: usize, timeout: Duration) -> bool {
        self.wait_progress(|p| p.drain_passes >= target, timeout)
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

impl Drop for OutboxWatcher {
    fn drop(&mut self) {
        self.stop();
    }
}

impl Inner {
    fn kick(&self) {
        let (lock, cvar) = &self.wake;
        let mut st = lock.lock().unwrap();
        if !st.stopped {
            st.wake_gen = st.wake_gen.wrapping_add(1);
            cvar.notify_all();
        }
    }

    fn stop_inner(&self) {
        let (worker_done, sub_done) = {
            let mut ts = self.threads.lock().unwrap();
            if ts.stopped {
                return;
            }
            ts.stopped = true;
            (ts.worker_done.take(), ts.sub_done.take())
        };
        {
            let (lock, cvar) = &self.wake;
            let mut ws = lock.lock().unwrap();
            ws.stopped = true;
            cvar.notify_all();
        }
        self.cancel.cancel();
        if let Some(rx) = sub_done {
            let _ = rx.recv_timeout(STOP_WAIT);
        }
        if let Some(rx) = worker_done {
            let _ = rx.recv_timeout(STOP_WAIT);
        }
    }

    fn run_sub(self: &Arc<Self>, ctx: &Context, sub: &mut agent_bus::Subscription) {
        loop {
            if ctx.is_done() {
                break;
            }
            if sub.take_dropped() {
                self.reconcile_after_drop(ctx, sub);
                continue;
            }
            let msg = match sub.next_msg_ctx(ctx) {
                Ok(m) => m,
                Err(e) if is_canceled(&e) => break,
                Err(e) => {
                    (self.log)(&format!(
                        "agent bus: outbox watcher liveliness subscription ended: {e:#}"
                    ));
                    break;
                }
            };
            if sub.take_dropped() {
                self.reconcile_after_drop(ctx, sub);
                continue;
            }
            self.handle_liveliness(&msg);
        }
    }

    fn reconcile_after_drop(&self, ctx: &Context, sub: &mut agent_bus::Subscription) {
        const MAX_DROP_DRAIN: usize = 65_536;
        let mut drained = 0usize;
        while drained < MAX_DROP_DRAIN && sub.try_next().is_some() {
            drained += 1;
        }
        let _ = sub.take_dropped();
        let DeliveryMode::Remote { rpc } = &self.mode else {
            return;
        };
        let Ok(hosts) = task_store_hosts_ctx(rpc.conn(), ctx) else {
            return;
        };
        let remote: BTreeSet<String> = hosts
            .into_iter()
            .filter(|h| !h.eq_ignore_ascii_case(&self.own_host))
            .collect();
        let (lock, cvar) = &self.wake;
        let mut st = lock.lock().unwrap();
        st.serves_hosts = remote;
        if !st.stopped && !st.serves_hosts.is_empty() {
            st.wake_gen = st.wake_gen.wrapping_add(1);
            cvar.notify_all();
        }
    }

    fn handle_liveliness(&self, msg: &Msg) {
        let serves_what = format!("serves/{OP_TASKS}");
        let host = host_of_key(&msg.subject, &serves_what);
        if host.is_empty() || host.eq_ignore_ascii_case(&self.own_host) {
            return;
        }
        let (lock, cvar) = &self.wake;
        let mut st = lock.lock().unwrap();
        if msg.is_delete() {
            st.serves_hosts.remove(host);
        } else {
            st.serves_hosts.insert(host.to_string());
            if !st.stopped {
                st.wake_gen = st.wake_gen.wrapping_add(1);
                cvar.notify_all();
            }
        }
    }

    fn run_worker(self: &Arc<Self>, ctx: &Context) {
        let mut seen_gen = 0u64;
        loop {
            let (cur_gen, stopped) = {
                let (lock, cvar) = &self.wake;
                let mut st = lock.lock().unwrap();
                while !st.stopped && st.wake_gen == seen_gen {
                    st = cvar.wait(st).unwrap();
                }
                (st.wake_gen, st.stopped)
            };
            if stopped || ctx.is_done() {
                break;
            }
            seen_gen = cur_gen;
            self.drain_once(ctx);
            self.bump_progress(|p| p.drain_passes += 1);
        }
    }

    fn drain_once(&self, ctx: &Context) {
        match &self.mode {
            DeliveryMode::Local { service } => {
                drain_local_once(&self.own_host, &self.store, service, &self.log, Some(self));
            }
            DeliveryMode::Remote { rpc } => {
                self.drain_remote_once(ctx, rpc);
            }
        }
    }

    fn drain_remote_once(&self, ctx: &Context, rpc: &RpcClient) {
        loop {
            if ctx.is_done() {
                return;
            }
            let pending = match self.store.list_pending_task_outbox() {
                Ok(rows) => rows,
                Err(e) => {
                    (self.log)(&format!(
                        "agent bus: outbox watcher failed reading pending entries: {e:#}"
                    ));
                    return;
                }
            };
            if pending.is_empty() {
                return;
            }

            let target = match self.pick_remote_target(ctx, rpc) {
                Some(h) => h,
                None => return,
            };

            let (valid_rows, entries, bad_acks) = decode_pending_rows(pending, &self.log);
            if !bad_acks.is_empty() {
                let n_refused = bad_acks.len();
                if let Err(e) = self.store.ack_task_outbox_batch(&bad_acks) {
                    (self.log)(&format!(
                        "agent bus: outbox watcher failed recording corrupt-entry ack: {e:#}"
                    ));
                    return;
                }
                self.bump_progress(|p| p.refused += n_refused);
            }
            if entries.is_empty() {
                continue;
            }

            let req = TaskRequest::new(TaskAction::OutboxApply(OutboxApplyRequest { entries }));
            let reply = match rpc.tasks(ctx, &target, &req) {
                Ok(r) => r,
                Err(e) => {
                    // Transport / unanswered / hub-not-upgraded error: stop
                    // drain with NO acks so entries stay pending until the
                    // next serves/tasks event or kick.
                    if !is_canceled(&e) {
                        (self.log)(&format!(
                            "agent bus: outbox delivery to {target} deferred (entries remain pending): {e:#}"
                        ));
                    }
                    self.bump_progress(|p| p.transport_errors += 1);
                    return;
                }
            };

            let TaskReply::OutboxApplied(results) = reply else {
                (self.log)(&format!(
                    "agent bus: unexpected outbox reply from {target} (entries remain pending)"
                ));
                self.bump_progress(|p| p.transport_errors += 1);
                return;
            };

            let (acks, n_applied, n_refused) =
                build_acks_from_results(&valid_rows, &results, &self.log);
            if let Err(e) = self.store.ack_task_outbox_batch(&acks) {
                (self.log)(&format!(
                    "agent bus: outbox watcher failed recording acks: {e:#}"
                ));
                return;
            }
            if n_applied > 0 || n_refused > 0 {
                self.bump_progress(|p| {
                    p.applied += n_applied;
                    p.refused += n_refused;
                });
            }
            if acks.is_empty() {
                // Defensive guard against infinite loop if a misbehaving peer
                // returned zero matching results.
                return;
            }
        }
    }

    fn pick_remote_target(&self, ctx: &Context, rpc: &RpcClient) -> Option<String> {
        let mut hosts = {
            let (lock, _) = &self.wake;
            lock.lock().unwrap().serves_hosts.clone()
        };
        if hosts.is_empty()
            && let Ok(fetched) = task_store_hosts_ctx(rpc.conn(), ctx)
        {
            hosts = fetched
                .into_iter()
                .filter(|h| !h.eq_ignore_ascii_case(&self.own_host))
                .collect();
            let (lock, _) = &self.wake;
            lock.lock().unwrap().serves_hosts = hosts.clone();
        }
        match hosts.len() {
            0 => None,
            1 => hosts.into_iter().next(),
            _ => {
                let list: Vec<String> = hosts.into_iter().collect();
                (self.log)(&format!(
                    "agent bus: multiple hosts advertise serves/{OP_TASKS} ({}); deferring outbox drain",
                    list.join(", ")
                ));
                None
            }
        }
    }

    fn bump_progress(&self, f: impl FnOnce(&mut Progress)) {
        let (lock, cvar) = &self.progress;
        let mut g = lock.lock().unwrap();
        f(&mut g);
        cvar.notify_all();
    }
}

/// Decodes pending outbox rows into valid `OutboxEntry`s plus immediate
/// `refused` acks for any locally corrupt JSON row.
#[allow(clippy::type_complexity)]
fn decode_pending_rows(
    pending: Vec<TaskOutboxRow>,
    log: &Log,
) -> (
    Vec<TaskOutboxRow>,
    Vec<OutboxEntry>,
    Vec<(i64, String, String, String, Time)>,
) {
    let mut valid_rows = Vec::with_capacity(pending.len());
    let mut entries = Vec::with_capacity(pending.len());
    let mut bad_acks = Vec::new();
    let now = Time::now();
    for row in pending {
        match serde_json::from_str::<OutboxAction>(&row.action) {
            Ok(action) => {
                entries.push(OutboxEntry {
                    idem_key: row.idem_key.clone(),
                    created_by: row.created_by.clone(),
                    created_at: BusTime(row.created_at.0),
                    action,
                });
                valid_rows.push(row);
            }
            Err(e) => {
                let detail = format!("malformed outbox action JSON: {e}");
                log(&format!(
                    "agent bus: outbox #{} ({}) refused locally: {detail}",
                    row.seq, row.idem_key
                ));
                bad_acks.push((
                    row.seq,
                    OUTBOX_ACK_REFUSED.to_string(),
                    String::new(),
                    detail,
                    now,
                ));
            }
        }
    }
    (valid_rows, entries, bad_acks)
}

#[allow(clippy::type_complexity)]
fn build_acks_from_results(
    rows: &[TaskOutboxRow],
    results: &[agent_bus::OutboxEntryResult],
    log: &Log,
) -> (Vec<(i64, String, String, String, Time)>, usize, usize) {
    let now = Time::now();
    let mut acks = Vec::with_capacity(results.len());
    let mut n_applied = 0usize;
    let mut n_refused = 0usize;
    for (row, res) in rows.iter().zip(results.iter()) {
        if res.idem_key != row.idem_key {
            log(&format!(
                "agent bus: outbox reply key mismatch at #{} (expected {}, got {}); stopping batch",
                row.seq, row.idem_key, res.idem_key
            ));
            break;
        }
        match res.outcome {
            OutboxOutcome::Applied => {
                acks.push((
                    row.seq,
                    OUTBOX_ACK_APPLIED.to_string(),
                    res.item_id.clone(),
                    res.detail.clone(),
                    now,
                ));
                n_applied += 1;
            }
            OutboxOutcome::AlreadyApplied => {
                let detail = if res.detail.is_empty() {
                    "already applied".to_string()
                } else {
                    res.detail.clone()
                };
                acks.push((
                    row.seq,
                    OUTBOX_ACK_APPLIED.to_string(),
                    res.item_id.clone(),
                    detail,
                    now,
                ));
                n_applied += 1;
            }
            OutboxOutcome::Refused => {
                log(&format!(
                    "agent bus: outbox #{} ({}) refused by hub: {}",
                    row.seq, row.idem_key, res.detail
                ));
                acks.push((
                    row.seq,
                    OUTBOX_ACK_REFUSED.to_string(),
                    String::new(),
                    res.detail.clone(),
                    now,
                ));
                n_refused += 1;
            }
        }
    }
    (acks, n_applied, n_refused)
}

/// Drains local pending outbox entries directly against `service` (hub mode).
/// Any error is logged and acked `refused` with its text so it never blocks
/// later entries or `serves/tasks`.
fn drain_local_once(
    own_host: &str,
    store: &Store,
    service: &Arc<AgentService>,
    log: &Log,
    progress: Option<&Inner>,
) {
    loop {
        let pending = match store.list_pending_task_outbox() {
            Ok(rows) => rows,
            Err(e) => {
                log(&format!(
                    "agent bus: hub local outbox read failed (continuing): {e:#}"
                ));
                return;
            }
        };
        if pending.is_empty() {
            return;
        }
        let (valid_rows, entries, bad_acks) = decode_pending_rows(pending, log);
        if !bad_acks.is_empty() {
            let n_refused = bad_acks.len();
            if let Err(e) = store.ack_task_outbox_batch(&bad_acks) {
                log(&format!(
                    "agent bus: hub local outbox failed recording corrupt ack: {e:#}"
                ));
                return;
            }
            if let Some(p) = progress {
                p.bump_progress(|st| st.refused += n_refused);
            }
        }
        if entries.is_empty() {
            continue;
        }

        let caller = TaskCaller::local(own_host, "outbox-watcher", None);
        let req = TaskRequest::new(TaskAction::OutboxApply(OutboxApplyRequest {
            entries: entries.clone(),
        }));
        match service.tasks(&caller, req) {
            Ok(TaskReply::OutboxApplied(results)) => {
                let (acks, n_applied, n_refused) =
                    build_acks_from_results(&valid_rows, &results, log);
                if let Err(e) = store.ack_task_outbox_batch(&acks) {
                    log(&format!(
                        "agent bus: hub local outbox failed recording acks: {e:#}"
                    ));
                    return;
                }
                if let Some(p) = progress
                    && (n_applied > 0 || n_refused > 0)
                {
                    p.bump_progress(|st| {
                        st.applied += n_applied;
                        st.refused += n_refused;
                    });
                }
                if acks.is_empty() {
                    return;
                }
            }
            Ok(other) => {
                let detail = format!("unexpected local outbox reply: {other:?}");
                log(&format!(
                    "agent bus: hub local outbox drain error (acking refused): {detail}"
                ));
                ack_all_refused(store, &valid_rows, &detail, log, progress);
                return;
            }
            Err(e) => {
                // Per S0 OK amendment: on the hub's local drain, any error is
                // logged, acked `refused` with its text, and the watcher goes
                // on (never holding `serves/tasks` back). Try entries one by
                // one so a single failing entry never refuses healthy siblings.
                log(&format!(
                    "agent bus: hub local outbox batch error ({e:#}); draining entries individually"
                ));
                let mut n_applied = 0usize;
                let mut n_refused = 0usize;
                let mut acks = Vec::with_capacity(valid_rows.len());
                let now = Time::now();
                for (row, entry) in valid_rows.iter().zip(entries) {
                    let single_req =
                        TaskRequest::new(TaskAction::OutboxApply(OutboxApplyRequest {
                            entries: vec![entry],
                        }));
                    match service.tasks(&caller, single_req) {
                        Ok(TaskReply::OutboxApplied(mut res)) if res.len() == 1 => {
                            let r = res.remove(0);
                            match r.outcome {
                                OutboxOutcome::Applied | OutboxOutcome::AlreadyApplied => {
                                    acks.push((
                                        row.seq,
                                        OUTBOX_ACK_APPLIED.to_string(),
                                        r.item_id,
                                        r.detail,
                                        now,
                                    ));
                                    n_applied += 1;
                                }
                                OutboxOutcome::Refused => {
                                    log(&format!(
                                        "agent bus: hub local outbox #{} refused: {}",
                                        row.seq, r.detail
                                    ));
                                    acks.push((
                                        row.seq,
                                        OUTBOX_ACK_REFUSED.to_string(),
                                        String::new(),
                                        r.detail,
                                        now,
                                    ));
                                    n_refused += 1;
                                }
                            }
                        }
                        Ok(other) => {
                            let detail = format!("unexpected local outbox reply: {other:?}");
                            log(&format!(
                                "agent bus: hub local outbox #{} refused: {detail}",
                                row.seq
                            ));
                            acks.push((
                                row.seq,
                                OUTBOX_ACK_REFUSED.to_string(),
                                String::new(),
                                detail,
                                now,
                            ));
                            n_refused += 1;
                        }
                        Err(err) => {
                            let detail = format!("{err:#}");
                            log(&format!(
                                "agent bus: hub local outbox #{} refused: {detail}",
                                row.seq
                            ));
                            acks.push((
                                row.seq,
                                OUTBOX_ACK_REFUSED.to_string(),
                                String::new(),
                                detail,
                                now,
                            ));
                            n_refused += 1;
                        }
                    }
                }
                if let Err(err) = store.ack_task_outbox_batch(&acks) {
                    log(&format!(
                        "agent bus: hub local outbox failed recording per-entry acks: {err:#}"
                    ));
                    return;
                }
                if let Some(p) = progress
                    && (n_applied > 0 || n_refused > 0)
                {
                    p.bump_progress(|st| {
                        st.applied += n_applied;
                        st.refused += n_refused;
                    });
                }
            }
        }
    }
}

fn ack_all_refused(
    store: &Store,
    rows: &[TaskOutboxRow],
    detail: &str,
    log: &Log,
    progress: Option<&Inner>,
) {
    let now = Time::now();
    let acks: Vec<_> = rows
        .iter()
        .map(|r| {
            (
                r.seq,
                OUTBOX_ACK_REFUSED.to_string(),
                String::new(),
                detail.to_string(),
                now,
            )
        })
        .collect();
    if let Err(e) = store.ack_task_outbox_batch(&acks) {
        log(&format!(
            "agent bus: hub local outbox failed recording refused acks: {e:#}"
        ));
        return;
    }
    if let Some(p) = progress {
        let n = acks.len();
        p.bump_progress(|st| st.refused += n);
    }
}
