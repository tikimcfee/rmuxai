//! Event-driven fleet Practice Store sync (`OP_PRACTICE`, `serves/practice`,
//! `CHANGED_PRACTICE`) and shared one-shot sync logic for `agent practice sync`.
//!
//! State-model guarantees (zero timers, zero polling, zero sleeps):
//! - **Single authority:** only the host advertising `rmux/<host>/serves/practice`
//!   serves published immutable snapshots over `OP_PRACTICE`.
//! - **Single writer per leaf:** `PracticeWatcher` runs inside `agent bus run`
//!   on leaf hosts (hosts with no local practice `source`), serialized with
//!   explicit `agent practice sync` via `<data_dir>/practice/.lock`.
//! - **Event-driven wakeups:** subscribes to `SubscribeKey::Alive(serves/practice)`
//!   and `SubscribeKey::Put(changed/*)` on one multiplexed Zenoh subscription.
//!   Reacts to store appearance/reconnect and `CHANGED_PRACTICE` events.
//! - **Read-only downstream validation:** every incoming bundle is verified for
//!   monotonic `practice_ver`, SHA-256 integrity, size cap, and full
//!   `PracticeStore::validate()` before swapping `<data_dir>/practice/current`.
//!   Errors leave the existing local snapshot untouched.

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Condvar, Mutex, mpsc};
use std::time::Duration;

use agent_bus::{
    CHANGED_PRACTICE, CancelFn, ChangedEvent, Conn, Context, DEFAULT_RPC_TIMEOUT, Msg, OP_PRACTICE,
    PracticeReply, PracticeRequest, RpcClient, SubscribeKey, decode_changed_event, host_of_key,
    is_canceled, practice_store_hosts, publish_changed, subject_changed, subject_serves,
};
use agent_practice::snapshot::{
    SnapshotMeta, install_bundle_with_options, load_active_meta, load_host_config,
};
use agent_service::snapshot_bundle_from_wire;
use anyhow::Context as _;
use serde::Serialize;

use super::bus_gone::Log;

/// How long [`PracticeWatcher::stop`] waits for the watcher thread after
/// canceling its context.
const STOP_WAIT: Duration = Duration::from_secs(2);

/// Bounds the initial subscription flush so the router has both subscriptions
/// registered before [`PracticeWatcher::start`] returns.
const SUBSCRIBE_FLUSH_TIMEOUT: Duration = Duration::from_secs(2);

/// Structured outcome of a single sync attempt (`agent practice sync` or
/// `PracticeWatcher`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct PracticeSyncOutcome {
    pub from_host: String,
    pub store_id: String,
    pub practice_ver: u64,
    pub content_sha256: String,
    pub changed: bool,
    pub snapshot_dir: String,
}

/// Publishes a best-effort `CHANGED_PRACTICE` bus event for `host` (`ver` is
/// recorded in `id` as `"v<N>"`).
pub fn publish_practice_changed(nc: &Conn, host: &str, practice_ver: u64) {
    publish_practice_changed_id(nc, host, &format!("v{practice_ver}"));
}

/// Publishes a best-effort `CHANGED_PRACTICE` bus event for `host` with an
/// explicit `id` (`""` for store edits/commits, proposal id string for proposals).
pub fn publish_practice_changed_id(nc: &Conn, host: &str, id: &str) {
    let ev = ChangedEvent {
        host: host.to_string(),
        what: CHANGED_PRACTICE.to_string(),
        id: id.to_string(),
        at: agent_bus::time_now(),
    };
    if publish_changed(nc, &ev).is_ok() {
        let _ = nc.flush();
    }
}

/// Pulls the latest practice snapshot from `from_host` (or discovers the sole
/// host advertising `serves/practice` when `from_host` is `None`), validates
/// and installs it locally if newer, and publishes a local `CHANGED_PRACTICE`
/// event when the active snapshot changes.
pub fn sync_practice_once(
    nc: &Conn,
    own_host: &str,
    data_dir: &Path,
    from_host: Option<&str>,
    allow_store_switch: bool,
    rpc_timeout: Duration,
) -> anyhow::Result<Option<PracticeSyncOutcome>> {
    let ctx = Context::background();
    let rpc = RpcClient::new(nc.clone(), rpc_timeout);
    let target = match from_host.map(str::trim).filter(|s| !s.is_empty()) {
        Some(h) => h.to_string(),
        None => {
            let hosts: Vec<String> = rpc
                .practice_store_hosts()?
                .into_iter()
                .filter(|h| !h.eq_ignore_ascii_case(own_host))
                .collect();
            match hosts.as_slice() {
                [] => anyhow::bail!(
                    "no remote host currently advertises serves/{OP_PRACTICE}: configure a store host (`agent practice set-source <dir>`) and ensure its bus serves {OP_PRACTICE}"
                ),
                [only] => only.clone(),
                many => anyhow::bail!(
                    "more than one host advertises serves/{OP_PRACTICE} ({}): pass --from <host> to pick one",
                    many.join(", ")
                ),
            }
        }
    };
    sync_from_host(&rpc, &ctx, own_host, data_dir, &target, allow_store_switch)
}

fn short_sha_str(sha: &str) -> &str {
    &sha[..sha.len().min(12)]
}

fn sync_from_host(
    rpc: &RpcClient,
    ctx: &Context,
    own_host: &str,
    data_dir: &Path,
    remote_host: &str,
    allow_store_switch: bool,
) -> anyhow::Result<Option<PracticeSyncOutcome>> {
    let Some(remote_meta) = rpc.practice_meta(ctx, remote_host)? else {
        // Store host is up, but nothing has been published yet -> leave leaf untouched.
        return Ok(None);
    };
    if let Some(local) = load_active_meta(data_dir) {
        if local.store_id != remote_meta.store_id {
            if !allow_store_switch {
                anyhow::bail!(
                    "refusing practice store switch from {:?} (v{}) to {:?} (v{}) from {remote_host}: pass --switch-store to switch explicitly",
                    local.store_id,
                    local.practice_ver,
                    remote_meta.store_id,
                    remote_meta.practice_ver
                );
            }
        } else if remote_meta.practice_ver == local.practice_ver
            && remote_meta.content_sha256 == local.content_sha256
        {
            return Ok(Some(PracticeSyncOutcome {
                from_host: remote_host.to_string(),
                store_id: local.store_id,
                practice_ver: local.practice_ver,
                content_sha256: local.content_sha256,
                changed: false,
                snapshot_dir: String::new(),
            }));
        } else if remote_meta.practice_ver < local.practice_ver {
            anyhow::bail!(
                "refusing non-monotonic practice downgrade from {remote_host}: local {} is v{}, remote is v{}",
                local.store_id,
                local.practice_ver,
                remote_meta.practice_ver
            );
        } else if remote_meta.practice_ver == local.practice_ver {
            anyhow::bail!(
                "practice divergence with {remote_host} at {} v{}: local sha {}, remote sha {}",
                local.store_id,
                local.practice_ver,
                short_sha_str(&local.content_sha256),
                short_sha_str(&remote_meta.content_sha256)
            );
        }
    }

    let reply = rpc.practice(
        ctx,
        remote_host,
        &PracticeRequest::bundle(remote_meta.practice_ver),
    )?;
    let wire_bundle = match reply {
        PracticeReply::Bundle(b) => b,
        other => anyhow::bail!(
            "unexpected {OP_PRACTICE} bundle reply from {}: {other:?}",
            remote_host
        ),
    };
    let snap_bundle = snapshot_bundle_from_wire(&wire_bundle)?;
    let meta: SnapshotMeta = snap_bundle.meta.clone();
    let installed = install_bundle_with_options(data_dir, &snap_bundle, allow_store_switch)?;
    if installed.changed {
        publish_practice_changed(rpc.conn(), own_host, meta.practice_ver);
    }

    Ok(Some(PracticeSyncOutcome {
        from_host: remote_host.to_string(),
        store_id: meta.store_id,
        practice_ver: meta.practice_ver,
        content_sha256: meta.content_sha256,
        changed: installed.changed,
        snapshot_dir: installed.snapshot_dir.display().to_string(),
    }))
}

/// Event-driven leaf Practice Store cache watcher running inside `agent bus run`.
pub struct PracticeWatcher {
    inner: Arc<Inner>,
}

struct Inner {
    own_host: String,
    data_dir: PathBuf,
    rpc: RpcClient,
    log: Log,
    cancel: CancelFn,
    state: Mutex<WatcherState>,
    progress: (Mutex<Progress>, Condvar),
}

struct WatcherState {
    done: Option<mpsc::Receiver<()>>,
    stopped: bool,
    serves_hosts: BTreeSet<String>,
}

#[derive(Default)]
struct Progress {
    events_handled: usize,
    sync_attempts: usize,
    syncs_installed: usize,
    last_installed_ver: u64,
    sync_errors: usize,
}

impl PracticeWatcher {
    /// Starts watching `rmux/*/serves/practice` and `rmux/*/changed` on `nc`.
    pub fn start(nc: Conn, own_host: String, data_dir: PathBuf, log: Log) -> anyhow::Result<Self> {
        Self::start_with(nc, own_host, data_dir, log, DEFAULT_RPC_TIMEOUT, None)
    }

    /// Starts the watcher for `serve_bus`, logging any startup failure instead
    /// of aborting the bus.
    pub fn start_or_log(nc: Conn, own_host: String, data_dir: PathBuf, log: Log) -> Option<Self> {
        match Self::start(nc, own_host, data_dir, Arc::clone(&log)) {
            Ok(w) => Some(w),
            Err(e) => {
                log(&format!(
                    "agent bus: practice watcher failed to start (continuing without it): {e:#}"
                ));
                None
            }
        }
    }

    /// [`PracticeWatcher::start`] with configurable RPC timeout and subscription
    /// queue capacity (for deterministic tests).
    pub fn start_with(
        nc: Conn,
        own_host: String,
        data_dir: PathBuf,
        log: Log,
        rpc_timeout: Duration,
        queue_capacity: Option<usize>,
    ) -> anyhow::Result<Self> {
        let keys = [
            SubscribeKey::Alive(subject_serves("*", OP_PRACTICE)),
            SubscribeKey::Put(subject_changed("*")),
        ];
        let mut sub = match queue_capacity {
            Some(cap) => nc
                .subscribe_keys_with(&keys, cap)
                .context("subscribing practice watcher to bus events")?,
            None => nc
                .subscribe_keys(&keys)
                .context("subscribing practice watcher to bus events")?,
        };
        nc.flush_timeout(SUBSCRIBE_FLUSH_TIMEOUT)
            .context("flushing practice watcher subscriptions")?;

        // Seed `serves_hosts` with all currently-live store hosts before the
        // worker loop processes historical liveliness puts one-by-one, so two
        // pre-existing stores never look like a single store on the first put.
        let mut initial_serves = BTreeSet::new();
        if let Ok(hosts) = practice_store_hosts(&nc) {
            for h in hosts {
                if !h.eq_ignore_ascii_case(&own_host) {
                    initial_serves.insert(h);
                }
            }
        }

        let (ctx, cancel) = Context::with_cancel(&Context::background());
        let (done_tx, done_rx) = mpsc::channel();
        let rpc = RpcClient::new(nc, rpc_timeout);
        let inner = Arc::new(Inner {
            own_host,
            data_dir,
            rpc,
            log,
            cancel,
            state: Mutex::new(WatcherState {
                done: Some(done_rx),
                stopped: false,
                serves_hosts: initial_serves,
            }),
            progress: (Mutex::new(Progress::default()), Condvar::new()),
        });
        let me = Arc::clone(&inner);
        let thread = std::thread::Builder::new()
            .name("agent-bus-practice".to_string())
            .spawn(move || {
                me.run(&ctx, &mut sub);
                let _ = sub.unsubscribe();
                let _ = done_tx.send(());
            });
        if let Err(e) = thread {
            inner.cancel.cancel();
            inner.state.lock().unwrap().done = None;
            return Err(anyhow::anyhow!("starting practice watcher thread: {e}"));
        }
        Ok(Self { inner })
    }

    /// Stops the watcher and waits briefly for its worker thread to exit.
    pub fn stop(&self) {
        let done = {
            let mut st = self.inner.state.lock().unwrap();
            if st.stopped {
                return;
            }
            st.stopped = true;
            st.done.take()
        };
        self.inner.cancel.cancel();
        if let Some(rx) = done {
            let _ = rx.recv_timeout(STOP_WAIT);
        }
    }

    /// Blocks on a condition variable (zero sleeps) until the watcher has
    /// installed at least `target_ver`, or `timeout` elapses (tests).
    #[cfg(test)]
    pub fn wait_installed_ver(&self, target_ver: u64, timeout: Duration) -> bool {
        self.wait_progress(|p| p.last_installed_ver >= target_ver, timeout)
    }

    /// Blocks on a condition variable until `sync_errors >= target` (tests).
    #[cfg(test)]
    pub fn wait_sync_errors(&self, target: usize, timeout: Duration) -> bool {
        self.wait_progress(|p| p.sync_errors >= target, timeout)
    }

    #[cfg(test)]
    pub fn wait_sync_attempts(&self, target: usize, timeout: Duration) -> bool {
        self.wait_progress(|p| p.sync_attempts >= target, timeout)
    }

    #[cfg(test)]
    pub fn wait_events_handled(&self, target: usize, timeout: Duration) -> bool {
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

impl Drop for PracticeWatcher {
    fn drop(&mut self) {
        self.stop();
    }
}

impl Inner {
    fn run(self: &Arc<Self>, ctx: &Context, sub: &mut agent_bus::Subscription) {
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
                        "agent bus: practice watcher stopped unexpectedly: {e:#}"
                    ));
                    break;
                }
            };
            if sub.take_dropped() {
                self.reconcile_after_drop(ctx, sub);
                continue;
            }
            self.handle_msg(ctx, &msg);
            self.bump_progress(|p| p.events_handled += 1);
        }
    }

    fn reconcile_after_drop(&self, ctx: &Context, sub: &mut agent_bus::Subscription) {
        const MAX_DROP_DRAIN: usize = 65_536;
        let mut drained = 0usize;
        while drained < MAX_DROP_DRAIN && sub.try_next().is_some() {
            drained += 1;
        }
        let _ = sub.take_dropped();
        let Ok(hosts) = practice_store_hosts(self.rpc.conn()) else {
            return;
        };
        let remote: BTreeSet<String> = hosts
            .into_iter()
            .filter(|h| !h.eq_ignore_ascii_case(&self.own_host))
            .collect();
        {
            let mut st = self.state.lock().unwrap();
            st.serves_hosts = remote.clone();
        }
        if remote.len() == 1
            && let Some(only) = remote.iter().next()
        {
            self.try_sync(ctx, only);
        } else if remote.len() > 1 {
            let list: Vec<&str> = remote.iter().map(String::as_str).collect();
            (self.log)(&format!(
                "agent bus: multiple hosts advertise serves/{OP_PRACTICE} ({}); skipping automatic sync",
                list.join(", ")
            ));
        }
    }

    fn handle_msg(&self, ctx: &Context, msg: &Msg) {
        let serves_what = format!("serves/{OP_PRACTICE}");
        let serves_host = host_of_key(&msg.subject, &serves_what);
        if !serves_host.is_empty() {
            if serves_host.eq_ignore_ascii_case(&self.own_host) {
                return;
            }
            let (sole_store, multi_warning) = {
                let mut st = self.state.lock().unwrap();
                if msg.is_delete() {
                    st.serves_hosts.remove(serves_host);
                    (None, None)
                } else {
                    st.serves_hosts.insert(serves_host.to_string());
                    if st.serves_hosts.len() == 1 {
                        (Some(serves_host.to_string()), None)
                    } else {
                        let list: Vec<String> = st.serves_hosts.iter().cloned().collect();
                        (None, Some(list.join(", ")))
                    }
                }
            };
            if let Some(list) = multi_warning {
                (self.log)(&format!(
                    "agent bus: multiple hosts advertise serves/{OP_PRACTICE} ({list}); skipping automatic sync"
                ));
            }
            if let Some(host) = sole_store {
                self.try_sync(ctx, &host);
            }
            return;
        }

        if let Ok(ev) = decode_changed_event(msg)
            && ev.what == CHANGED_PRACTICE
            && !ev.host.is_empty()
            && !ev.host.eq_ignore_ascii_case(&self.own_host)
        {
            // Never hold `self.state` across the network liveliness query so
            // `stop()` cannot stall behind `FLEET_TIMEOUT`.
            let need_query = self.state.lock().unwrap().serves_hosts.is_empty();
            let fetched = if need_query {
                practice_store_hosts(self.rpc.conn()).ok()
            } else {
                None
            };
            let should_sync = {
                let mut st = self.state.lock().unwrap();
                if let Some(hosts) = fetched {
                    for h in hosts {
                        if !h.eq_ignore_ascii_case(&self.own_host) {
                            st.serves_hosts.insert(h);
                        }
                    }
                }
                st.serves_hosts.len() == 1 && st.serves_hosts.contains(&ev.host)
            };
            if should_sync {
                self.try_sync(ctx, &ev.host);
            }
        }
    }

    fn try_sync(&self, ctx: &Context, remote_host: &str) {
        // Never overwrite a host that has since been configured with a local
        // authoritative practice source, and fail closed on corrupt config.json.
        match load_host_config(&self.data_dir) {
            Ok(c) if !c.source.trim().is_empty() => return,
            Ok(_) => {}
            Err(e) => {
                (self.log)(&format!(
                    "agent bus: refusing practice sync (unreadable practice/config.json): {e:#}"
                ));
                self.bump_progress(|p| p.sync_errors += 1);
                return;
            }
        }
        self.bump_progress(|p| p.sync_attempts += 1);
        match sync_from_host(
            &self.rpc,
            ctx,
            &self.own_host,
            &self.data_dir,
            remote_host,
            false,
        ) {
            Ok(Some(outcome)) if outcome.changed => {
                (self.log)(&format!(
                    "agent bus: synced practice {} v{} ({}) from {remote_host}",
                    outcome.store_id,
                    outcome.practice_ver,
                    &outcome.content_sha256[..outcome.content_sha256.len().min(12)]
                ));
                self.bump_progress(|p| {
                    p.syncs_installed += 1;
                    p.last_installed_ver = outcome.practice_ver;
                });
            }
            Ok(_) => {}
            Err(e) => {
                (self.log)(&format!(
                    "agent bus: practice sync from {remote_host} failed (keeping local snapshot): {e:#}"
                ));
                self.bump_progress(|p| p.sync_errors += 1);
            }
        }
    }

    fn bump_progress(&self, f: impl FnOnce(&mut Progress)) {
        let (lock, cvar) = &self.progress;
        let mut guard = lock.lock().unwrap();
        f(&mut guard);
        cvar.notify_all();
    }
}
