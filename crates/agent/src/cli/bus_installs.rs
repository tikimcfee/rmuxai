//! `agent bus run`'s event-driven install watcher (`docs/TASKS.md`, section 8.3)
//! and on-demand `agent task install-check` logic.
//!
//! Runs inside `serve_bus` only while this host serves the fleet task store
//! (`serve_tasks` is true). Zero timers, zero polling intervals, zero sleeps:
//!
//! - Subscribes to the single-chunk wildcards `subject_alive("*")` (crosses
//!   Zenoh hub<->leaf links) and `subject_changed(<local_host>)` (filtering for
//!   `CHANGED_TASKS`).
//! - Reacts to:
//!   - `Alive(up: true)` for each host — including its own host once at start;
//!   - a task transitioning to `landed` or changing `target_hosts`;
//!   - `task config sources` changes on this store host.
//! - Reads each host's running build (`OP_FLEET` for peers; local `buildinfo`
//!   for this host), skips builds with local changes or missing full
//!   `build_revision`, and checks revision containment against
//!   `item.green_revision` through `agent-source` on the store host's
//!   registered checkout for `rmuxai`.
//! - Records each verified install through `AgentService::tasks`
//!   (`TaskAction::RecordInstall` with `source = fleet_build`) as
//!   `TaskCaller::local(<store_host>, "install-watcher", None)`.
//! - Records deduplicated skip notes on failed fleet RPCs, older peers, local
//!   changes, or uncontained revisions so `agent task show` explains why each
//!   target is waiting.
//! - Records watcher health (`"running"` / `"stopped: <reason>"`) in
//!   `task_meta` and in memory so `agent bus status` and `agent task config show`
//!   surface unexpected subscription closures.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::path::Path;
use std::sync::{Arc, Condvar, Mutex, mpsc};
use std::time::Duration;

use agent_base::gostd::strconv::quote;
use agent_buildinfo as buildinfo;
use agent_bus::{
    CHANGED_TASKS, CancelFn, Conn, Context, DEFAULT_RPC_TIMEOUT, FleetRequest, Msg, RpcClient,
    SubscribeKey, TaskAction, TaskDetail, TaskInstallSource, TaskItem, TaskListRequest,
    TaskRecordInstallRequest, TaskReply, TaskRequest, TaskState, canonical_host,
    decode_changed_event, host_of_key, is_canceled, subject_alive, subject_changed,
};
use agent_service::{AgentService, TaskCaller};
use agent_source::{Source as _, check_revision_id};
use anyhow::Context as _;
use serde::Serialize;

use super::bus_gone::Log;

/// Caller agent name used when the watcher records installs or skip notes.
pub const WATCHER_CALLER: &str = "install-watcher";

/// Source name checked automatically from running bus builds.
pub const WATCHED_SOURCE: &str = "rmuxai";

/// How long [`InstallWatcher::stop`] waits for the watcher thread after
/// canceling its context.
const STOP_WAIT: Duration = Duration::from_secs(2);

/// Bounds the initial subscription flush so the router has the subscriptions
/// before [`InstallWatcher::start`] returns.
const SUBSCRIBE_FLUSH_TIMEOUT: Duration = Duration::from_secs(2);

/// Snapshot of a host's running build inspected by [`InstallWatcher`] and
/// `agent task install-check`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct HostBuild {
    /// Short build label (e.g. `"c7253f9"`, `"c7253f9-dirty"`, `"0.2.0"`).
    pub build: String,
    /// Full canonical 40-hex build revision, or `""` for older peers / builds
    /// without VCS info.
    pub build_revision: String,
    /// True when the running binary was built from a tree with local changes.
    pub local_changes: bool,
}

impl HostBuild {
    /// Reads this running binary's own build metadata from [`buildinfo`].
    pub fn current() -> Self {
        Self {
            build: buildinfo::id(),
            build_revision: buildinfo::full_revision(),
            local_changes: buildinfo::local_changes(),
        }
    }
}

/// Provider for the store host's own build metadata (overridden in tests for
/// deterministic containment checks without recompiling).
pub type LocalBuildFn = Arc<dyn Fn() -> HostBuild + Send + Sync>;

/// Structured result for `agent task install-check`.
#[derive(Debug, Clone, Default, Serialize)]
pub struct InstallCheckSummary {
    pub checked_tasks: usize,
    pub installed: Vec<InstallCheckRecorded>,
    pub skipped: Vec<InstallCheckSkipped>,
}

#[derive(Debug, Clone, Serialize)]
pub struct InstallCheckRecorded {
    pub item_id: String,
    pub host: String,
    pub build_revision: String,
    pub state: String,
}

#[derive(Debug, Clone, Serialize)]
pub struct InstallCheckSkipped {
    pub item_id: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub host: String,
    pub reason: String,
}

/// Event-driven install watcher running beside [`super::bus_claims::ClaimWatcher`]
/// on hosts serving the fleet task store (`serve_tasks`).
pub struct InstallWatcher {
    inner: Arc<Inner>,
}

struct Inner {
    local_host: String,
    svc: Arc<AgentService>,
    rpc: RpcClient,
    local_build: LocalBuildFn,
    log: Log,
    cancel: CancelFn,
    state: Mutex<WatcherState>,
    liveness: Mutex<LivenessState>,
    /// Tracks observed `(state, target_hosts, green_revision)` per task and
    /// `config.sources` so `CHANGED_TASKS` triggers re-checks on transitions
    /// to `landed`, `target_hosts` edits, and `config sources` changes without
    /// looping on our own skip/install notes.
    seen: Mutex<SeenState>,
    /// Event-driven progress counters for deterministic test synchronization
    /// (zero sleeps / zero polling).
    progress: (Mutex<Progress>, Condvar),
}

struct WatcherState {
    done: Option<mpsc::Receiver<()>>,
    stopped: bool,
    /// Non-empty when the watcher stopped unexpectedly (e.g. closed subscription).
    stopped_reason: Option<String>,
}

#[derive(Default)]
struct LivenessState {
    own_started: bool,
    own_up: Option<bool>,
    host_up: HashMap<String, bool>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct TaskCheckSignature {
    state: TaskState,
    target_hosts: Vec<String>,
    green_revision: String,
}

#[derive(Default)]
struct SeenState {
    tasks: HashMap<String, TaskCheckSignature>,
    sources: BTreeMap<String, String>,
    sources_initialized: bool,
}

#[derive(Default)]
struct Progress {
    events_handled: usize,
    checks_completed: usize,
    fleet_calls: usize,
    installs_recorded: usize,
    skips_recorded: usize,
}

impl InstallWatcher {
    /// Starts watching `Alive(up)` tokens and local `CHANGED_TASKS` events on
    /// `nc`, checking landed `rmuxai` tasks against each host's running build
    /// (including this host at start).
    pub fn start(nc: Conn, svc: Arc<AgentService>, log: Log) -> anyhow::Result<Self> {
        Self::start_with(
            nc,
            svc,
            log,
            DEFAULT_RPC_TIMEOUT,
            None,
            Arc::new(HostBuild::current),
        )
    }

    /// Starts the watcher for `serve_bus`, logging any startup failure instead
    /// of aborting the bus and recording the stopped status in `task_meta`.
    /// Returns `(Option<Self>, Option<String>)` where the second element holds
    /// any startup error message for `BusInfo`.
    pub fn start_or_log(
        nc: Conn,
        svc: Arc<AgentService>,
        log: Log,
    ) -> (Option<Self>, Option<String>) {
        match Self::start(nc, Arc::clone(&svc), Arc::clone(&log)) {
            Ok(w) => (Some(w), None),
            Err(e) => {
                let err_msg = format!("failed to start: {e:#}");
                log(&format!(
                    "agent bus: install watcher failed to start (continuing without it): {e:#}"
                ));
                let _ = svc.set_install_watcher_status(&format!("stopped: {err_msg}"));
                (None, Some(err_msg))
            }
        }
    }

    /// [`InstallWatcher::start`] with configurable RPC timeout, subscription
    /// queue capacity, and local-build provider (for deterministic tests).
    pub fn start_with(
        nc: Conn,
        svc: Arc<AgentService>,
        log: Log,
        rpc_timeout: Duration,
        queue_capacity: Option<usize>,
        local_build: LocalBuildFn,
    ) -> anyhow::Result<Self> {
        let local_host = agent_bus::identity_host(svc.config().bus_dir())
            .unwrap_or_else(|| svc.config().host.clone());
        let keys = [
            SubscribeKey::Alive(subject_alive("*")),
            SubscribeKey::Put(subject_changed(&local_host)),
        ];
        let mut sub = match queue_capacity {
            Some(cap) => nc
                .subscribe_keys_with(&keys, cap)
                .context("subscribing install watcher to bus events")?,
            None => nc
                .subscribe_keys(&keys)
                .context("subscribing install watcher to bus events")?,
        };
        nc.flush_timeout(SUBSCRIBE_FLUSH_TIMEOUT)
            .context("flushing install watcher subscriptions")?;

        let _ = svc.set_install_watcher_status("running");

        let (ctx, cancel) = Context::with_cancel(&Context::background());
        let (done_tx, done_rx) = mpsc::channel();
        let rpc = RpcClient::new(nc, rpc_timeout);
        let inner = Arc::new(Inner {
            local_host,
            svc,
            rpc,
            local_build,
            log,
            cancel,
            state: Mutex::new(WatcherState {
                done: Some(done_rx),
                stopped: false,
                stopped_reason: None,
            }),
            liveness: Mutex::new(LivenessState::default()),
            seen: Mutex::new(SeenState::default()),
            progress: (Mutex::new(Progress::default()), Condvar::new()),
        });
        let me = Arc::clone(&inner);
        let thread = std::thread::Builder::new()
            .name("agent-bus-installs".to_string())
            .spawn(move || {
                me.run(&ctx, &mut sub);
                let _ = sub.unsubscribe();
                let _ = done_tx.send(());
            });
        if let Err(e) = thread {
            inner.cancel.cancel();
            inner.state.lock().unwrap().done = None;
            return Err(anyhow::anyhow!("starting install watcher thread: {e}"));
        }
        Ok(Self { inner })
    }

    /// Returns the live status label for `BusInfo` / `agent bus status`:
    /// `"running"` or `"stopped: <reason>"`.
    pub fn status_label(&self) -> String {
        let st = self.inner.state.lock().unwrap();
        match &st.stopped_reason {
            Some(reason) => format!("stopped: {reason}"),
            None => "running".to_string(),
        }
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

    #[cfg(test)]
    pub fn events_handled(&self) -> usize {
        self.inner.progress.0.lock().unwrap().events_handled
    }

    #[cfg(test)]
    pub fn checks_completed(&self) -> usize {
        self.inner.progress.0.lock().unwrap().checks_completed
    }

    #[cfg(test)]
    pub fn fleet_calls(&self) -> usize {
        self.inner.progress.0.lock().unwrap().fleet_calls
    }

    #[cfg(test)]
    pub fn installs_recorded(&self) -> usize {
        self.inner.progress.0.lock().unwrap().installs_recorded
    }

    #[cfg(test)]
    pub fn skips_recorded(&self) -> usize {
        self.inner.progress.0.lock().unwrap().skips_recorded
    }

    /// Blocks on a condition variable (zero sleeps) until at least `target`
    /// host checks have completed, or `timeout` elapses.
    #[cfg(test)]
    pub fn wait_checks(&self, target: usize, timeout: Duration) -> bool {
        self.wait_progress(|p| p.checks_completed >= target, timeout)
    }

    /// Blocks on a condition variable (zero sleeps) until at least `target`
    /// bus events have been handled, or `timeout` elapses.
    #[cfg(test)]
    pub fn wait_events(&self, target: usize, timeout: Duration) -> bool {
        self.wait_progress(|p| p.events_handled >= target, timeout)
    }

    /// Blocks until the watcher records an unexpected stop reason (tests).
    #[cfg(test)]
    pub fn wait_stopped(&self, timeout: Duration) -> Option<String> {
        let deadline = std::time::Instant::now() + timeout;
        let (lock, cvar) = &self.inner.progress;
        let mut guard = lock.lock().unwrap();
        loop {
            if let Some(reason) = self.inner.state.lock().unwrap().stopped_reason.clone() {
                return Some(reason);
            }
            let Some(rem) = deadline.checked_duration_since(std::time::Instant::now()) else {
                return self.inner.state.lock().unwrap().stopped_reason.clone();
            };
            let (g, res) = cvar.wait_timeout(guard, rem).unwrap();
            guard = g;
            if res.timed_out() {
                return self.inner.state.lock().unwrap().stopped_reason.clone();
            }
        }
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

impl Drop for InstallWatcher {
    fn drop(&mut self) {
        self.stop();
    }
}

struct CheckDoneGuard<'a>(&'a Inner);

impl Drop for CheckDoneGuard<'_> {
    fn drop(&mut self) {
        self.0.note_check_completed();
    }
}

impl Inner {
    fn run(self: &Arc<Self>, ctx: &Context, sub: &mut agent_bus::Subscription) {
        // Seed observed sources & landed task signatures before startup check.
        self.seed_seen_state();

        // Check this store host's own running build once at watcher start.
        {
            let mut st = self.liveness.lock().unwrap();
            st.own_started = true;
            st.own_up = Some(true);
        }
        let local_host = self.local_host.clone();
        self.check_host(ctx, &local_host, "start");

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
                    let reason = single_line(&format!("subscription closed: {e:#}"));
                    (self.log)(&format!(
                        "agent bus: install watcher stopped unexpectedly ({reason})"
                    ));
                    {
                        let mut st = self.state.lock().unwrap();
                        st.stopped_reason = Some(reason.clone());
                    }
                    let _ = self
                        .svc
                        .set_install_watcher_status(&format!("stopped: {reason}"));
                    self.inner_notify_progress();
                    break;
                }
            };
            if sub.take_dropped() {
                self.drain_and_handle_dropped(ctx, sub, Some(msg));
                continue;
            }
            self.handle_msg(ctx, &msg);
            self.note_event_handled();
        }
    }

    fn seed_seen_state(&self) {
        let caller = self.watcher_caller();
        let mut seen = self.seen.lock().unwrap();
        if let Ok(TaskReply::Config(cfg)) = self
            .svc
            .tasks(&caller, TaskRequest::new(TaskAction::ConfigShow))
        {
            seen.sources = cfg.sources;
            seen.sources_initialized = true;
        }
        if let Ok(TaskReply::Items(items)) = self.svc.tasks(
            &caller,
            TaskRequest::new(TaskAction::List(TaskListRequest {
                state: Some(TaskState::Landed),
                ..Default::default()
            })),
        ) {
            for item in items {
                if item.source.eq_ignore_ascii_case(WATCHED_SOURCE) {
                    seen.tasks.insert(item.id.clone(), task_sig(&item));
                }
            }
        }
    }

    fn drain_and_handle_dropped(
        &self,
        ctx: &Context,
        sub: &mut agent_bus::Subscription,
        first: Option<Msg>,
    ) {
        const MAX_DROP_DRAIN: usize = 65_536;
        let mut count = usize::from(first.is_some());
        while count < MAX_DROP_DRAIN && sub.try_next().is_some() {
            count += 1;
        }
        let _ = sub.take_dropped();
        self.liveness.lock().unwrap().host_up.clear();
        self.recheck_all_targets(ctx, "connected (dropped)");
        for _ in 0..count {
            self.note_event_handled();
        }
    }

    fn recheck_all_targets(&self, ctx: &Context, trigger: &str) {
        let mut hosts: BTreeSet<String> = BTreeSet::new();
        hosts.insert(self.local_host.clone());
        let caller = self.watcher_caller();
        if let Ok(TaskReply::Items(items)) = self.svc.tasks(
            &caller,
            TaskRequest::new(TaskAction::List(TaskListRequest {
                state: Some(TaskState::Landed),
                ..Default::default()
            })),
        ) {
            let mut seen = self.seen.lock().unwrap();
            for item in items {
                if !item.source.eq_ignore_ascii_case(WATCHED_SOURCE) {
                    continue;
                }
                seen.tasks.insert(item.id.clone(), task_sig(&item));
                for h in &item.target_hosts {
                    let canon = self.canonical_host(h);
                    if !canon.is_empty() {
                        hosts.insert(canon);
                    }
                }
            }
        }
        for host in hosts {
            if ctx.is_done() {
                break;
            }
            self.check_host(ctx, &host, trigger);
        }
    }

    fn watcher_caller(&self) -> TaskCaller {
        TaskCaller::local(&self.local_host, WATCHER_CALLER, None)
    }

    fn canonical_host(&self, host: &str) -> String {
        canonical_host(self.svc.config().bus_dir(), &self.local_host, host)
    }

    fn handle_msg(&self, ctx: &Context, msg: &Msg) {
        let alive_host = host_of_key(&msg.subject, "alive");
        if !alive_host.is_empty() {
            self.handle_alive(ctx, alive_host, !msg.is_delete());
            return;
        }
        if !msg.is_delete() && !host_of_key(&msg.subject, "changed").is_empty() {
            match decode_changed_event(msg) {
                Ok(ev) if ev.what == CHANGED_TASKS => {
                    self.handle_task_changed(ctx, ev.id.trim());
                }
                Ok(_) => {}
                Err(e) => {
                    (self.log)(&format!(
                        "agent bus: install watcher decoding changed event: {e:#}"
                    ));
                }
            }
        }
    }

    fn handle_task_changed(&self, ctx: &Context, item_id: &str) {
        let caller = self.watcher_caller();
        if item_id.is_empty() {
            // Bulk task change or `config sources` change.
            let sources_changed = match self
                .svc
                .tasks(&caller, TaskRequest::new(TaskAction::ConfigShow))
            {
                Ok(TaskReply::Config(cfg)) => {
                    let mut seen = self.seen.lock().unwrap();
                    let changed = !seen.sources_initialized || seen.sources != cfg.sources;
                    seen.sources = cfg.sources;
                    seen.sources_initialized = true;
                    changed
                }
                Ok(_) => false,
                Err(e) => {
                    (self.log)(&format!(
                        "agent bus: install watcher reading store config after change event: {e:#}"
                    ));
                    return;
                }
            };
            if sources_changed {
                self.recheck_all_targets(ctx, "config sources changed");
            }
            return;
        }

        // Single-task change: only re-check when a `rmuxai` task transitions
        // into `landed`, changes `target_hosts`, or changes `green_revision`.
        let detail = match self.svc.tasks(
            &caller,
            TaskRequest::new(TaskAction::Show {
                id: item_id.to_string(),
            }),
        ) {
            Ok(TaskReply::Detail(d)) => d,
            Ok(_) => return,
            Err(e) => {
                (self.log)(&format!(
                    "agent bus: install watcher loading changed task {item_id}: {e:#}"
                ));
                return;
            }
        };

        let sig = task_sig(&detail.item);
        let should_check = {
            let mut seen = self.seen.lock().unwrap();
            let prev = seen.tasks.insert(detail.item.id.clone(), sig.clone());
            if detail.item.state != TaskState::Landed
                || !detail.item.source.eq_ignore_ascii_case(WATCHED_SOURCE)
            {
                false
            } else {
                prev.as_ref() != Some(&sig)
            }
        };
        if !should_check {
            return;
        }

        let waiting_hosts: Vec<String> = detail
            .item
            .target_hosts
            .iter()
            .filter(|t| {
                !detail
                    .installs
                    .iter()
                    .any(|ins| self.canonical_host(&ins.host) == self.canonical_host(t))
            })
            .map(|t| self.canonical_host(t))
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect();

        for host in waiting_hosts {
            if ctx.is_done() {
                break;
            }
            self.check_host_for_items(ctx, &host, "task changed", Some(detail.item.id.as_str()));
        }
    }

    fn handle_alive(&self, ctx: &Context, raw_host: &str, up: bool) {
        let host = self.canonical_host(raw_host);
        if host.is_empty() {
            return;
        }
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
                st.host_up.insert(host.clone(), up);
                reconnected
            };
            if reconnected {
                self.check_host(ctx, &host, "alive (reconnected)");
            }
            return;
        }

        if !up {
            self.liveness.lock().unwrap().host_up.insert(host, false);
            return;
        }

        let already_up = self.liveness.lock().unwrap().host_up.get(&host) == Some(&true);
        if already_up {
            return;
        }
        if self.check_host(ctx, &host, "alive (up)") {
            self.liveness.lock().unwrap().host_up.insert(host, true);
        }
    }

    /// Checks all `landed` `rmuxai` tasks targeting `canon_host` against its
    /// running build. Returns `false` on store-list, config-show, or fleet RPC
    /// errors so `host_up` is NOT marked true and the next event retries.
    fn check_host(&self, ctx: &Context, canon_host: &str, trigger: &str) -> bool {
        self.check_host_for_items(ctx, canon_host, trigger, None)
    }

    fn check_host_for_items(
        &self,
        ctx: &Context,
        canon_host: &str,
        trigger: &str,
        only_item_id: Option<&str>,
    ) -> bool {
        let _done = CheckDoneGuard(self);
        if ctx.is_done() {
            return false;
        }
        let caller = self.watcher_caller();
        let items = match only_item_id {
            Some(id) => match self.svc.tasks(
                &caller,
                TaskRequest::new(TaskAction::Show { id: id.to_string() }),
            ) {
                Ok(TaskReply::Detail(d)) => vec![d.item],
                Ok(_) => return false,
                Err(e) => {
                    (self.log)(&format!(
                        "agent bus: install watcher reading task {id} ({trigger} for {canon_host}): {e:#}"
                    ));
                    return false;
                }
            },
            None => match self.svc.tasks(
                &caller,
                TaskRequest::new(TaskAction::List(TaskListRequest {
                    state: Some(TaskState::Landed),
                    ..Default::default()
                })),
            ) {
                Ok(TaskReply::Items(items)) => items,
                Ok(_) => return false,
                Err(e) => {
                    (self.log)(&format!(
                        "agent bus: install watcher listing landed tasks ({trigger} for {canon_host}): {e:#}"
                    ));
                    return false;
                }
            },
        };

        let mut waiting: Vec<(TaskDetail, String)> = Vec::new();
        for item in items {
            if item.state != TaskState::Landed || !item.source.eq_ignore_ascii_case(WATCHED_SOURCE)
            {
                continue;
            }
            let Some(target_host) = item
                .target_hosts
                .iter()
                .find(|h| self.canonical_host(h) == canon_host)
                .cloned()
            else {
                continue;
            };
            if item
                .installed_hosts
                .iter()
                .any(|h| self.canonical_host(h) == canon_host)
            {
                continue;
            }
            match self.svc.tasks(
                &caller,
                TaskRequest::new(TaskAction::Show {
                    id: item.id.clone(),
                }),
            ) {
                Ok(TaskReply::Detail(detail)) => {
                    if detail.item.state == TaskState::Landed
                        && !detail
                            .installs
                            .iter()
                            .any(|ins| self.canonical_host(&ins.host) == canon_host)
                    {
                        waiting.push((detail, target_host));
                    }
                }
                Ok(_) => return false,
                Err(e) => {
                    (self.log)(&format!(
                        "agent bus: install watcher loading task {} ({trigger}): {e:#}",
                        item.id
                    ));
                    return false;
                }
            }
        }
        if waiting.is_empty() {
            return true;
        }

        // Look up the store host's registered checkout for `rmuxai`. Without
        // one, automatic install checks are disabled (`task show` prints how
        // to register one).
        let checkout_dir = match self
            .svc
            .tasks(&caller, TaskRequest::new(TaskAction::ConfigShow))
        {
            Ok(TaskReply::Config(cfg)) => cfg
                .sources
                .iter()
                .find(|(k, _)| k.eq_ignore_ascii_case(WATCHED_SOURCE))
                .map(|(_, v)| v.trim().to_string())
                .filter(|v| !v.is_empty()),
            Ok(_) => return false,
            Err(e) => {
                (self.log)(&format!(
                    "agent bus: install watcher reading store config ({trigger}): {e:#}"
                ));
                return false;
            }
        };
        let Some(checkout_dir) = checkout_dir else {
            (self.log)(&format!(
                "agent bus: install watcher: no checkout registered for source {WATCHED_SOURCE:?}; skipping automatic install check for {canon_host} (register with `agent task config sources set {WATCHED_SOURCE} <dir>`)"
            ));
            return true;
        };

        let host_build = if canon_host == self.local_host {
            (self.local_build)()
        } else {
            self.note_fleet_call();
            match self
                .rpc
                .fleet(ctx, canon_host, FleetRequest { report: false })
            {
                Ok(fh) => HostBuild {
                    build: fh.build,
                    build_revision: fh.build_revision,
                    local_changes: fh.local_changes,
                },
                Err(e) => {
                    if !is_canceled(&e) {
                        let reason = single_line(&format!("could not reach {canon_host}: {e:#}"));
                        (self.log)(&format!(
                            "agent bus: install watcher reading fleet build from {canon_host} ({trigger}): {e:#}"
                        ));
                        for (detail, target_host) in &waiting {
                            if ctx.is_done() {
                                return false;
                            }
                            self.record_skip(&detail.item.id, target_host, &reason);
                        }
                    }
                    return false;
                }
            }
        };

        let build_rev = match validate_host_build(canon_host, &host_build) {
            Ok(rev) => rev,
            Err(reason) => {
                for (detail, target_host) in &waiting {
                    if ctx.is_done() {
                        return false;
                    }
                    self.record_skip(&detail.item.id, target_host, &reason);
                }
                return true;
            }
        };

        let src = match agent_source::open(Path::new(&checkout_dir)) {
            Ok(src) => src,
            Err(e) => {
                let reason = single_line(&format!(
                    "registered checkout {} for {WATCHED_SOURCE} could not be opened: {e:#}",
                    quote(&checkout_dir)
                ));
                for (detail, target_host) in &waiting {
                    if ctx.is_done() {
                        return false;
                    }
                    self.record_skip(&detail.item.id, target_host, &reason);
                }
                return true;
            }
        };

        for (detail, target_host) in waiting {
            if ctx.is_done() {
                return false;
            }
            // Install checks always use `item.green_revision`, never the head ref.
            let green_rev_raw = detail.item.green_revision.trim();
            if green_rev_raw.is_empty() {
                self.record_skip(
                    &detail.item.id,
                    &target_host,
                    "task has no green_revision recorded",
                );
                continue;
            }
            let green_rev = match check_revision_id(green_rev_raw, "green_revision") {
                Ok(r) => r,
                Err(e) => {
                    self.record_skip(
                        &detail.item.id,
                        &target_host,
                        &single_line(&format!("{e:#}")),
                    );
                    continue;
                }
            };
            match src.contains(&green_rev, &build_rev) {
                Ok(true) => {
                    if ctx.is_done() {
                        return false;
                    }
                    match self.svc.tasks(
                        &caller,
                        TaskRequest::new(TaskAction::RecordInstall(TaskRecordInstallRequest {
                            item_id: detail.item.id.clone(),
                            host: target_host.clone(),
                            build_revision: build_rev.clone(),
                            source: TaskInstallSource::FleetBuild,
                        })),
                    ) {
                        Ok(_) => self.note_install_recorded(),
                        Err(e) => (self.log)(&format!(
                            "agent bus: install watcher recording install for {} on {target_host}: {e:#}",
                            detail.item.id
                        )),
                    }
                }
                Ok(false) => {
                    let reason = format!(
                        "running build {} on {canon_host} does not contain revision {}",
                        short_hex(&build_rev),
                        short_hex(&green_rev),
                    );
                    self.record_skip(&detail.item.id, &target_host, &reason);
                }
                Err(e) => {
                    let reason = single_line(&format!(
                        "could not verify whether running build {} on {canon_host} contains revision {}: {e:#}",
                        short_hex(&build_rev),
                        short_hex(&green_rev),
                    ));
                    self.record_skip(&detail.item.id, &target_host, &reason);
                }
            }
        }
        true
    }

    fn record_skip(&self, item_id: &str, target_host: &str, reason: &str) {
        let caller = self.watcher_caller();
        match self
            .svc
            .record_task_install_skip(&caller, item_id, target_host, &single_line(reason))
        {
            Ok(true) => self.note_skip_recorded(),
            Ok(false) => {}
            Err(e) => (self.log)(&format!(
                "agent bus: install watcher recording skip for {item_id} on {target_host}: {e:#}"
            )),
        }
    }

    fn inner_notify_progress(&self) {
        let (lock, cvar) = &self.progress;
        let _guard = lock.lock().unwrap();
        cvar.notify_all();
    }

    fn note_event_handled(&self) {
        let (lock, cvar) = &self.progress;
        let mut p = lock.lock().unwrap();
        p.events_handled += 1;
        cvar.notify_all();
    }

    fn note_check_completed(&self) {
        let (lock, cvar) = &self.progress;
        let mut p = lock.lock().unwrap();
        p.checks_completed += 1;
        cvar.notify_all();
    }

    fn note_fleet_call(&self) {
        let (lock, cvar) = &self.progress;
        let mut p = lock.lock().unwrap();
        p.fleet_calls += 1;
        cvar.notify_all();
    }

    fn note_install_recorded(&self) {
        let (lock, cvar) = &self.progress;
        let mut p = lock.lock().unwrap();
        p.installs_recorded += 1;
        cvar.notify_all();
    }

    fn note_skip_recorded(&self) {
        let (lock, cvar) = &self.progress;
        let mut p = lock.lock().unwrap();
        p.skips_recorded += 1;
        cvar.notify_all();
    }
}

/// On-demand install check run by `agent task install-check [<id>] [--host H]`
/// on the store host (e.g. after fetching the store host's checkout).
///
/// Reads each waiting target's running build (`local_build` for this store
/// host; `OP_FLEET` via `rpc` for remote hosts), checks containment against
/// `item.green_revision` on the store host's registered checkout, and records
/// verified installs (or skip notes).
pub(crate) fn run_install_check_once(
    svc: &AgentService,
    store_host: &str,
    caller_agent: &str,
    rpc: Option<&RpcClient>,
    item_id: Option<&str>,
    host_filter: Option<&str>,
    local_build: &LocalBuildFn,
) -> anyhow::Result<InstallCheckSummary> {
    let caller = TaskCaller::local(store_host, caller_agent, None);
    let bus_dir = svc.config().bus_dir();
    let canon = |h: &str| canonical_host(bus_dir.clone(), store_host, h);
    let canon_filter = host_filter
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(&canon);

    let tasks: Vec<TaskDetail> = match item_id.map(str::trim).filter(|s| !s.is_empty()) {
        Some(id) => {
            let TaskReply::Detail(d) = svc.tasks(
                &caller,
                TaskRequest::new(TaskAction::Show { id: id.to_string() }),
            )?
            else {
                anyhow::bail!("unexpected task show reply for {id}");
            };
            if d.item.state != TaskState::Landed {
                anyhow::bail!(
                    "task {} is {}, not landed",
                    d.item.id,
                    d.item.state.as_str()
                );
            }
            vec![d]
        }
        None => {
            let TaskReply::Items(items) = svc.tasks(
                &caller,
                TaskRequest::new(TaskAction::List(TaskListRequest {
                    state: Some(TaskState::Landed),
                    ..Default::default()
                })),
            )?
            else {
                anyhow::bail!("unexpected task list reply");
            };
            let mut out = Vec::new();
            for it in items {
                if !it.source.eq_ignore_ascii_case(WATCHED_SOURCE) || it.target_hosts.is_empty() {
                    continue;
                }
                let TaskReply::Detail(d) =
                    svc.tasks(&caller, TaskRequest::new(TaskAction::Show { id: it.id }))?
                else {
                    continue;
                };
                if d.item.state == TaskState::Landed {
                    out.push(d);
                }
            }
            out
        }
    };

    let TaskReply::Config(cfg) = svc.tasks(&caller, TaskRequest::new(TaskAction::ConfigShow))?
    else {
        anyhow::bail!("unexpected task config reply");
    };

    let mut summary = InstallCheckSummary {
        checked_tasks: tasks.len(),
        ..Default::default()
    };
    let mut host_builds: HashMap<String, Result<HostBuild, String>> = HashMap::new();
    let bg_ctx = Context::background();

    for detail in tasks {
        if !detail.item.source.eq_ignore_ascii_case(WATCHED_SOURCE) {
            summary.skipped.push(InstallCheckSkipped {
                item_id: detail.item.id,
                host: String::new(),
                reason: format!(
                    "automatic fleet build install-check applies to source {WATCHED_SOURCE:?} (source is {:?}; use `agent task record-install`)",
                    detail.item.source
                ),
            });
            continue;
        }
        let Some(checkout_dir) = cfg
            .sources
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case(&detail.item.source))
            .map(|(_, v)| v.trim().to_string())
            .filter(|v| !v.is_empty())
        else {
            summary.skipped.push(InstallCheckSkipped {
                item_id: detail.item.id,
                host: String::new(),
                reason: format!(
                    "no checkout registered for {} (run `agent task config sources set {} <dir>` on the store host)",
                    detail.item.source, detail.item.source
                ),
            });
            continue;
        };

        let green_raw = detail.item.green_revision.trim();
        if green_raw.is_empty() {
            summary.skipped.push(InstallCheckSkipped {
                item_id: detail.item.id,
                host: String::new(),
                reason: "task has no green_revision recorded".to_string(),
            });
            continue;
        }
        let green_rev = match check_revision_id(green_raw, "green_revision") {
            Ok(r) => r,
            Err(e) => {
                summary.skipped.push(InstallCheckSkipped {
                    item_id: detail.item.id,
                    host: String::new(),
                    reason: single_line(&format!("{e:#}")),
                });
                continue;
            }
        };

        let src = match agent_source::open(Path::new(&checkout_dir)) {
            Ok(s) => s,
            Err(e) => {
                summary.skipped.push(InstallCheckSkipped {
                    item_id: detail.item.id,
                    host: String::new(),
                    reason: single_line(&format!(
                        "registered checkout {} could not be opened: {e:#}",
                        quote(&checkout_dir)
                    )),
                });
                continue;
            }
        };

        for target_host in &detail.item.target_hosts {
            let canon_target = canon(target_host);
            if let Some(ref f) = canon_filter
                && &canon_target != f
            {
                continue;
            }
            if detail
                .installs
                .iter()
                .any(|ins| canon(&ins.host) == canon_target)
            {
                continue;
            }

            let hb_res = host_builds
                .entry(canon_target.clone())
                .or_insert_with(|| {
                    if canon_target == store_host {
                        Ok(local_build())
                    } else if let Some(client) = rpc {
                        client
                            .fleet(&bg_ctx, &canon_target, FleetRequest { report: false })
                            .map(|fh| HostBuild {
                                build: fh.build,
                                build_revision: fh.build_revision,
                                local_changes: fh.local_changes,
                            })
                            .map_err(|e| {
                                single_line(&format!("could not reach {canon_target}: {e:#}"))
                            })
                    } else {
                        Err(format!(
                            "could not reach {canon_target}: local agent bus is not running"
                        ))
                    }
                })
                .clone();

            let host_build = match hb_res {
                Ok(hb) => hb,
                Err(reason) => {
                    let _ = svc.record_task_install_skip(
                        &caller,
                        &detail.item.id,
                        target_host,
                        &reason,
                    );
                    summary.skipped.push(InstallCheckSkipped {
                        item_id: detail.item.id.clone(),
                        host: target_host.clone(),
                        reason,
                    });
                    continue;
                }
            };

            let build_rev = match validate_host_build(&canon_target, &host_build) {
                Ok(r) => r,
                Err(reason) => {
                    let _ = svc.record_task_install_skip(
                        &caller,
                        &detail.item.id,
                        target_host,
                        &reason,
                    );
                    summary.skipped.push(InstallCheckSkipped {
                        item_id: detail.item.id.clone(),
                        host: target_host.clone(),
                        reason,
                    });
                    continue;
                }
            };

            match src.contains(&green_rev, &build_rev) {
                Ok(true) => match svc.tasks(
                    &caller,
                    TaskRequest::new(TaskAction::RecordInstall(TaskRecordInstallRequest {
                        item_id: detail.item.id.clone(),
                        host: target_host.clone(),
                        build_revision: build_rev.clone(),
                        source: TaskInstallSource::Manual,
                    })),
                ) {
                    Ok(TaskReply::Item(updated)) => {
                        summary.installed.push(InstallCheckRecorded {
                            item_id: updated.id,
                            host: target_host.clone(),
                            build_revision: build_rev,
                            state: updated.state.as_str().to_string(),
                        });
                    }
                    Ok(other) => {
                        let reason = format!("unexpected record-install reply: {other:?}");
                        summary.skipped.push(InstallCheckSkipped {
                            item_id: detail.item.id.clone(),
                            host: target_host.clone(),
                            reason,
                        });
                    }
                    Err(e) => {
                        let reason = single_line(&format!("{e:#}"));
                        summary.skipped.push(InstallCheckSkipped {
                            item_id: detail.item.id.clone(),
                            host: target_host.clone(),
                            reason,
                        });
                    }
                },
                Ok(false) => {
                    let reason = format!(
                        "running build {} on {canon_target} does not contain revision {}",
                        short_hex(&build_rev),
                        short_hex(&green_rev),
                    );
                    let _ = svc.record_task_install_skip(
                        &caller,
                        &detail.item.id,
                        target_host,
                        &reason,
                    );
                    summary.skipped.push(InstallCheckSkipped {
                        item_id: detail.item.id.clone(),
                        host: target_host.clone(),
                        reason,
                    });
                }
                Err(e) => {
                    let reason = single_line(&format!(
                        "could not verify whether running build {} on {canon_target} contains revision {}: {e:#}",
                        short_hex(&build_rev),
                        short_hex(&green_rev),
                    ));
                    let _ = svc.record_task_install_skip(
                        &caller,
                        &detail.item.id,
                        target_host,
                        &reason,
                    );
                    summary.skipped.push(InstallCheckSkipped {
                        item_id: detail.item.id.clone(),
                        host: target_host.clone(),
                        reason,
                    });
                }
            }
        }
    }

    Ok(summary)
}

fn task_sig(item: &TaskItem) -> TaskCheckSignature {
    TaskCheckSignature {
        state: item.state,
        target_hosts: item.target_hosts.clone(),
        green_revision: item.green_revision.clone(),
    }
}

fn validate_host_build(canon_host: &str, hb: &HostBuild) -> Result<String, String> {
    let raw_rev = hb.build_revision.trim();
    let short_build = hb.build.trim();
    if raw_rev.is_empty() {
        if !short_build.is_empty() {
            return Err(format!(
                "host {canon_host} runs an older build ({short_build}) without full build_revision; upgrade agent on {canon_host}"
            ));
        }
        return Err(format!(
            "host {canon_host} reported no build_revision; upgrade agent on {canon_host}"
        ));
    }
    if hb.local_changes || short_build.ends_with("-dirty") || raw_rev.ends_with("-dirty") {
        let label = if !raw_rev.is_empty() {
            short_hex(raw_rev)
        } else {
            short_build.to_string()
        };
        return Err(format!(
            "running build {label} on {canon_host} has local changes (a build with local changes never counts as installed)"
        ));
    }
    check_revision_id(raw_rev, "build_revision").map_err(|_| {
        format!(
            "host {canon_host} reported invalid build_revision {}",
            quote(raw_rev)
        )
    })
}

fn short_hex(rev: &str) -> String {
    rev.chars().take(12).collect()
}

fn single_line(s: &str) -> String {
    s.chars()
        .map(|c| if c.is_control() { ' ' } else { c })
        .collect::<String>()
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
}

#[cfg(test)]
#[path = "bus_installs_test.rs"]
mod tests;
