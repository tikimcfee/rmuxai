//! `agent bus run`'s event-driven install watcher (`docs/TASKS.md`, section 8.3).
//!
//! Runs inside `serve_bus` only while this host serves the fleet task store
//! (`serve_tasks` is true). Zero timers, zero polling intervals, zero sleeps:
//!
//! - Subscribes to the single-chunk wildcard `subject_alive("*")` (crosses
//!   Zenoh hub<->leaf links).
//! - Reacts to `Alive(up: true)` for each host — including its own host once at
//!   watcher start — which is when a host's bus comes back after installing a
//!   new binary and restarting.
//! - Reads that host's running build (`OP_FLEET` for peers; local `buildinfo`
//!   for this host), skips builds with local changes or missing full
//!   `build_revision`, and checks revision containment through `agent-source`
//!   against the store host's registered checkout for `rmuxai`
//!   (`agent task config sources set rmuxai <dir>`).
//! - Records each verified install through `AgentService::tasks`
//!   (`TaskAction::RecordInstall` with `source = fleet_build`) as
//!   `TaskCaller::local(<store_host>, "install-watcher", None)`. When every
//!   host in `target_hosts` has an install row, the store moves
//!   `landed -> installed`.
//! - When a host's build is skipped (older peer without full `build_revision`,
//!   local changes, or uncontained revision), records a deduplicated skip note
//!   so `agent task show` explains why the target is still waiting.

use std::collections::{BTreeSet, HashMap};
use std::sync::{Arc, Condvar, Mutex, mpsc};
use std::time::Duration;

use agent_base::buildinfo;
use agent_base::gostd::strconv::quote;
use agent_bus::{
    CancelFn, Conn, Context, DEFAULT_RPC_TIMEOUT, FleetRequest, Msg, RpcClient, SubscribeKey,
    TaskAction, TaskDetail, TaskInstallSource, TaskListRequest, TaskRecordInstallRequest,
    TaskReply, TaskRequest, TaskState, canonical_host, host_of_key, is_canceled, subject_alive,
};
use agent_service::{AgentService, TaskCaller};
use agent_source::{Source as _, check_revision_id};
use anyhow::Context as _;

use super::bus_gone::Log;

/// Caller agent name used when the watcher records installs or skip notes.
pub const WATCHER_CALLER: &str = "install-watcher";

/// Source name checked automatically from running bus builds.
pub const WATCHED_SOURCE: &str = "rmuxai";

/// How long [`InstallWatcher::stop`] waits for the watcher thread after
/// canceling its context.
const STOP_WAIT: Duration = Duration::from_secs(2);

/// Bounds the initial subscription flush so the router has the `alive`
/// subscription before [`InstallWatcher::start`] returns.
const SUBSCRIBE_FLUSH_TIMEOUT: Duration = Duration::from_secs(2);

/// Snapshot of a host's running build inspected by [`InstallWatcher`].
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
    /// Event-driven progress counters for deterministic test synchronization
    /// (zero sleeps / zero polling).
    progress: (Mutex<Progress>, Condvar),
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
    checks_completed: usize,
    fleet_calls: usize,
    installs_recorded: usize,
    skips_recorded: usize,
}

impl InstallWatcher {
    /// Starts watching `Alive(up)` tokens on `nc` and checking landed `rmuxai`
    /// tasks against each host's running build (including this host at start).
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
    /// of aborting the bus.
    pub fn start_or_log(nc: Conn, svc: Arc<AgentService>, log: Log) -> Option<Self> {
        match Self::start(nc, svc, Arc::clone(&log)) {
            Ok(w) => Some(w),
            Err(e) => {
                log(&format!(
                    "agent bus: install watcher failed to start (continuing without it): {e:#}"
                ));
                None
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
        let keys = [SubscribeKey::Alive(subject_alive("*"))];
        let mut sub = match queue_capacity {
            Some(cap) => nc
                .subscribe_keys_with(&keys, cap)
                .context("subscribing install watcher to alive tokens")?,
            None => nc
                .subscribe_keys(&keys)
                .context("subscribing install watcher to alive tokens")?,
        };
        nc.flush_timeout(SUBSCRIBE_FLUSH_TIMEOUT)
            .context("flushing install watcher subscriptions")?;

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
            }),
            liveness: Mutex::new(LivenessState::default()),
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
                    (self.log)(&format!(
                        "agent bus: install watcher subscription closed: {e:#}"
                    ));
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
            for item in items {
                if !item.source.eq_ignore_ascii_case(WATCHED_SOURCE) {
                    continue;
                }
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
        if alive_host.is_empty() {
            return;
        }
        self.handle_alive(ctx, alive_host, !msg.is_delete());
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
    /// running build. Returns `true` unless the remote `OP_FLEET` query failed
    /// (in which case the caller leaves `host_up` unset so the next `Alive(up)`
    /// retries).
    fn check_host(&self, ctx: &Context, canon_host: &str, trigger: &str) -> bool {
        let _done = CheckDoneGuard(self);
        if ctx.is_done() {
            return false;
        }
        let caller = self.watcher_caller();
        let items = match self.svc.tasks(
            &caller,
            TaskRequest::new(TaskAction::List(TaskListRequest {
                state: Some(TaskState::Landed),
                ..Default::default()
            })),
        ) {
            Ok(TaskReply::Items(items)) => items,
            Ok(_) => return true,
            Err(e) => {
                (self.log)(&format!(
                    "agent bus: install watcher listing landed tasks ({trigger} for {canon_host}): {e:#}"
                ));
                return true;
            }
        };

        let mut waiting: Vec<(TaskDetail, String)> = Vec::new();
        for item in items {
            if !item.source.eq_ignore_ascii_case(WATCHED_SOURCE) {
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
                Ok(_) => {}
                Err(e) => {
                    (self.log)(&format!(
                        "agent bus: install watcher loading task {} ({trigger}): {e:#}",
                        item.id
                    ));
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
            Ok(_) => None,
            Err(e) => {
                (self.log)(&format!(
                    "agent bus: install watcher reading store config ({trigger}): {e:#}"
                ));
                return true;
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
                        (self.log)(&format!(
                            "agent bus: install watcher reading fleet build from {canon_host} ({trigger}): {e:#}"
                        ));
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

        let src = match agent_source::open(std::path::Path::new(&checkout_dir)) {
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
            let Some(task_rev_raw) = task_revision_for_install(&detail) else {
                self.record_skip(
                    &detail.item.id,
                    &target_host,
                    &format!("task has no head revision for source {WATCHED_SOURCE:?}"),
                );
                continue;
            };
            let task_rev = match check_revision_id(&task_rev_raw, "task revision") {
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
            match src.contains(&task_rev, &build_rev) {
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
                        short_hex(&task_rev),
                    );
                    self.record_skip(&detail.item.id, &target_host, &reason);
                }
                Err(e) => {
                    let reason = single_line(&format!(
                        "could not verify whether running build {} on {canon_host} contains revision {}: {e:#}",
                        short_hex(&build_rev),
                        short_hex(&task_rev),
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

fn task_revision_for_install(detail: &TaskDetail) -> Option<String> {
    let item_source = detail.item.source.trim();
    if let Some(r) = detail.refs.iter().find(|r| {
        r.is_head && !item_source.is_empty() && r.source.eq_ignore_ascii_case(item_source)
    }) {
        return Some(r.revision.clone());
    }
    if !detail.item.green_revision.trim().is_empty() {
        return Some(detail.item.green_revision.trim().to_string());
    }
    detail
        .refs
        .iter()
        .find(|r| r.is_head)
        .map(|r| r.revision.clone())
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
