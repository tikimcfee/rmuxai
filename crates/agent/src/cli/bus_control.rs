//! Local `<bus_dir>/control.sock` server hosted inside `agent bus run`.
//!
//! Serves multiplexed NDJSON control operations over a mode-0600, UID-checked
//! Unix socket (zero Zenoh dependency for local UI/CLI clients):
//! - `hello`: returns local host identity, `(bus_instance, host_ver)`,
//!   `stream_socket`, and server capabilities.
//! - `rpc`: dispatches bus RPC ops locally in-process (`RpcServer::dispatch_local`
//!   as `Caller::verified(own_host)`, zero `bus.sock` reconnects), remotely over
//!   `serve_bus`'s live `nc` (`RpcClient::call_raw` with `clean_json`), to the
//!   discovered task store (`target: "tasks"`), or across all hosts in parallel
//!   (`target: "all"`). Rejects `OP_STREAM` (which uses `stream.sock`).
//! - `events_subscribe`: streams own-host events exclusively from
//!   `HostVersionFunnel::fanout()` strictly after `host_ver` bumps (M3), and
//!   remote-host + liveliness events from one shared subscription on `nc` that
//!   excludes own-host `Put` keys.
//! - `focus_set` / `focus_clear`: writes `host_state["focus/<client>"]`,
//!   publishes `rmux/<host>/focus/<client>`, and auto-clears any client still
//!   owned by a connection immediately on EOF/disconnect without clobbering a
//!   newer connection that reclaimed the same client name.
//!
//! Every connection enforces a bounded outbound queue; a slow subscriber (or
//! one that stops reading) is immediately unsubscribed, keeps only the
//! unwritten tail of any partially-written frame plus a terminal
//! `{"ev":"closing","reason":"slow_subscriber",...}` frame, and flushes it on
//! `POLLOUT` (bounded memory, zero timers, immediately wakeable on server
//! shutdown) so a client that resumes reading sees whole NDJSON lines followed
//! by the closing event. Active connections are capped at [`MAX_CONTROL_CONNS`]
//! (`64`).

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};
use std::io;
use std::os::fd::{AsRawFd, OwnedFd};
use std::os::unix::net::{UnixListener, UnixStream};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::thread::JoinHandle;
use std::time::Duration;

use agent_base::gostd::strconv::quote;
use agent_base::util::sanitize_terminal;
use agent_bus::{
    CONNECTED_DROPPED, CONNECTED_START, CancelFn, ClientFocus, Conn, Context, DEFAULT_RPC_TIMEOUT,
    FLEET_TIMEOUT, FunnelEvent, FunnelFanout, FunnelGuard, HostVersionState, LocalSlotGuard,
    OP_CAPTURE, OP_FLEET, OP_INDEX, OP_LIST, OP_LOGS, OP_MANAGE, OP_ROSTER, OP_STATE, OP_STATUS,
    OP_STREAM, OP_TASKS, RpcClient, RpcServer, SubscribeKey, canonical_host, decode_kinded_event,
    host_of_key, kinded_event_host, load_peers, publish_client_focus, subject_alive,
    subject_all_status, subject_changed, subject_client_focus, subject_focus, subject_lifecycle,
    subject_message, subject_session, task_store_hosts_ctx, validate_bot, validate_client,
    validate_host, validate_terminal,
};
use agent_service::AgentService;
use agent_store::Store;
use agent_wire::{
    CAP_PRACTICE, CAP_ROSTER, CONTROL_CLOSE_SLOW_SUBSCRIBER, CONTROL_CLOSE_TOO_MANY_CONNECTIONS,
    CONTROL_EV_BUS, CONTROL_EV_CLOSING, ControlClosingEvent, ControlEvent, ControlHelloData,
    ControlHostResult, ControlOp, ControlRequest, ControlResponse, DEFAULT_VIEW_SESSIONS,
    DEFAULT_VIEW_USAGE_BUDGET_MS, FrictionResolveRequest, KindedEvent, ManageBackupRequest,
    ManagePruneRequest, ManageTrackRequest, ManageUntrackRequest, ManageViewRequest,
    OP_FRICTION_RESOLVE, OP_MANAGE_BACKUP, OP_MANAGE_PRUNE, OP_MANAGE_TRACK, OP_MANAGE_UNTRACK,
    OP_OUTBOX_APPENDED, OP_PRACTICE_EDIT, OP_PRACTICE_PROPOSAL_ANSWER, OP_PRACTICE_PROPOSE,
    OP_SPAWN, OP_VIEW,
    PracticeEditRequest, PracticeProposalAnswerRequest, PracticeProposeRequest, SpawnRequest,
    SpawnResponse,
};

#[cfg(target_os = "macos")]
use super::bus_sock::wait_write_or_wake_macos;
use super::bus_sock::{
    AcceptLoopConfig, AcceptLoopHooks, ActiveConns, LockAttempt, bind_socket_labeled,
    bus_dir_file_path, check_socket_dir_labeled, configure_control_sock, configure_nosigpipe,
    drain_fd, is_peer_write_closed, open_lock_file, run_accept_loop, send_nosigpipe,
    try_flock_nonblocking, wait_for_contended_lock, wake_fd,
};
use super::root::CtxShare;
use super::watch::nonblocking_pipe;

/// Socket filename inside `<data dir>/bus/` served by `agent bus run`.
pub(crate) const BUS_CONTROL_SOCKET_FILE: &str = "control.sock";

/// Advisory flock guarding `control.sock` across overlapping `agent bus run`
/// restarts so a successor waits on a kernel lock event for the predecessor to
/// unlink `control.sock` before binding.
pub(crate) const BUS_CONTROL_LOCK_FILE: &str = "control.lock";

/// Maximum length of a single incoming NDJSON request line on `control.sock`.
pub(crate) const MAX_CONTROL_REQ_LINE: usize = 64 * 1024;

/// Maximum incoming bytes processed per outer `recv` iteration on a single
/// connection so a flood (e.g. bare newlines) cannot starve shutdown checks or
/// outbound flushing.
const MAX_CONTROL_RECV_BYTES_PER_ITER: usize = 64 * 1024;

/// Maximum length of a single outgoing NDJSON response line on `control.sock`.
pub(crate) const MAX_CONTROL_RESP_LINE: usize = 16 * 1024 * 1024;

/// Default maximum buffered outbound event bytes per `control.sock` subscriber
/// before transitioning it to slow-subscriber close.
///
/// Also acts as the implicit per-event frame ceiling: a single encoded event
/// line larger than `max_event_out_bytes` cannot fit inside the subscriber's
/// outbound event queue and triggers the same `slow_subscriber` closing notice.
/// Normal bus events carry compact metadata (status, lifecycle, focus, message
/// preview, session, changed), well under a few KiB.
pub(crate) const DEFAULT_MAX_CONTROL_EVENT_OUT_BYTES: usize = 256 * 1024;

/// Hard ceiling on total queued outbound bytes (RPC replies + events) per
/// connection so a client that never reads cannot exhaust memory.
const MAX_CONTROL_TOTAL_OUT_BYTES: usize = 32 * 1024 * 1024;

/// Maximum concurrent client connections accepted on `control.sock`.
/// Connections beyond this cap receive a `ControlClosingEvent` with
/// `reason: "too_many_connections"` and are closed immediately.
pub(crate) const MAX_CONTROL_CONNS: usize = 64;

/// Bounds concurrent in-flight RPC workers spawned for a single `control.sock`
/// connection.
const MAX_CONTROL_RPC_IN_FLIGHT_PER_CONN: usize = 16;

/// Bounds remote peer fan-out worker threads per `target: "all"` RPC request.
const MAX_ALL_FANOUT_PARALLELISM: usize = 8;

/// Read-only bus RPC ops allowed with `target: "all"` fan-out.
pub(crate) const CONTROL_ALL_TARGET_OPS: &[&str] = &[
    OP_MANAGE, OP_FLEET, OP_LIST, OP_STATUS, OP_ROSTER, OP_STATE, OP_LOGS, OP_CAPTURE, OP_INDEX,
];

/// Local-only `control.sock` RPC ops that execute strictly in-process on this
/// host and are NEVER registered in `agent_bus::ALL_OPS`, `RpcServer`
/// queryables, or Zenoh peer ACLs.
pub(crate) const LOCAL_ONLY_OPS: &[&str] = &[
    OP_VIEW,
    OP_MANAGE_BACKUP,
    OP_MANAGE_PRUNE,
    OP_MANAGE_TRACK,
    OP_MANAGE_UNTRACK,
    OP_FRICTION_RESOLVE,
    OP_OUTBOX_APPENDED,
    OP_PRACTICE_EDIT,
    OP_PRACTICE_PROPOSE,
    OP_PRACTICE_PROPOSAL_ANSWER,
];

/// Bounds initial remote-event subscription flush.
const SUBSCRIBE_FLUSH_TIMEOUT: Duration = Duration::from_secs(2);

/// Bounds focus publish flushes on `nc`.
const FOCUS_FLUSH_TIMEOUT: Duration = Duration::from_secs(1);

/// Capabilities advertised in `Hello` replies.
const CONTROL_CAPABILITIES: &[&str] = &[
    "rpc",
    "events",
    "focus",
    "transcript",
    "view",
    "manage_ops",
    "events_unsubscribe",
    "transcript_tail",
    "transcript_session",
    CAP_PRACTICE,
    CAP_ROSTER,
];

/// Maximum concurrent off-slot `OP_SPAWN` workers bus-wide (independent of
/// `RpcServer` and per-connection `rpc_workers`). Full -> immediate error.
const MAX_IN_FLIGHT_SPAWNS: usize = 8;

/// Test-only hook replacing `exec_control_spawn` on a scratch `ControlServer`
/// so barrier/channel tests can exercise concurrency, off-slot non-blocking,
/// disconnect mid-spawn, and shutdown cancellation with zero sleeps.
#[cfg(test)]
pub(crate) type ControlSpawnHook =
    Arc<dyn Fn(&Context, &SpawnRequest, &str) -> Result<SpawnResponse, String> + Send + Sync>;

/// Optional test-only hooks for [`ControlServer::start_with_test_hooks`].
#[cfg(test)]
#[derive(Default)]
pub(crate) struct ControlTestHooks {
    pub peer_caller: Option<super::practice::PeerCaller>,
    pub spawn_hook: Option<ControlSpawnHook>,
}

/// Maximum total `bus-control-spawn` worker threads (including short workers
/// running off-thread auth/validation before slot reservation).
const MAX_SPAWN_WORKERS: usize = MAX_IN_FLIGHT_SPAWNS * 4;

struct SpawnTrackerState {
    /// `(host_lower, name_lower) -> original_name` currently holding a spawn slot.
    in_flight: HashMap<(String, String), String>,
    /// Number of reserved spawn slots (capped at [`MAX_IN_FLIGHT_SPAWNS`]).
    active: usize,
    /// Number of live `bus-control-spawn` worker threads (drops strictly last,
    /// after `Arc<ControlShared>` is released).
    workers: usize,
    stopping: bool,
}

struct SpawnTracker {
    mu: Mutex<SpawnTrackerState>,
    cv: Condvar,
}

enum SpawnReserveError {
    Stopping,
    Busy,
    Duplicate(String),
}

enum SpawnWorkerEnterError {
    Stopping,
    Busy,
}

struct SpawnWorkerTrackerGuard {
    tracker: Arc<SpawnTracker>,
}

impl Drop for SpawnWorkerTrackerGuard {
    fn drop(&mut self) {
        let mut st = self.tracker.mu.lock().unwrap_or_else(|e| e.into_inner());
        st.workers = st.workers.saturating_sub(1);
        if st.workers == 0 && st.active == 0 {
            self.tracker.cv.notify_all();
        }
    }
}

struct SpawnSlotGuard {
    tracker: Arc<SpawnTracker>,
    key: (String, String),
}

impl Drop for SpawnSlotGuard {
    fn drop(&mut self) {
        let mut st = self.tracker.mu.lock().unwrap_or_else(|e| e.into_inner());
        st.in_flight.remove(&self.key);
        st.active = st.active.saturating_sub(1);
        if st.workers == 0 && st.active == 0 {
            self.tracker.cv.notify_all();
        }
    }
}

impl SpawnTracker {
    fn new() -> Self {
        Self {
            mu: Mutex::new(SpawnTrackerState {
                in_flight: HashMap::new(),
                active: 0,
                workers: 0,
                stopping: false,
            }),
            cv: Condvar::new(),
        }
    }

    fn try_enter_worker(
        self: &Arc<Self>,
    ) -> Result<SpawnWorkerTrackerGuard, SpawnWorkerEnterError> {
        let mut st = self.mu.lock().unwrap_or_else(|e| e.into_inner());
        if st.stopping {
            return Err(SpawnWorkerEnterError::Stopping);
        }
        if st.workers >= MAX_SPAWN_WORKERS {
            return Err(SpawnWorkerEnterError::Busy);
        }
        st.workers += 1;
        Ok(SpawnWorkerTrackerGuard {
            tracker: Arc::clone(self),
        })
    }

    fn try_reserve(
        self: &Arc<Self>,
        host: &str,
        name: &str,
    ) -> Result<SpawnSlotGuard, SpawnReserveError> {
        let key = (host.to_ascii_lowercase(), name.to_ascii_lowercase());
        let mut st = self.mu.lock().unwrap_or_else(|e| e.into_inner());
        if st.stopping {
            return Err(SpawnReserveError::Stopping);
        }
        if let Some(existing) = st.in_flight.get(&key) {
            return Err(SpawnReserveError::Duplicate(existing.clone()));
        }
        if st.active >= MAX_IN_FLIGHT_SPAWNS {
            return Err(SpawnReserveError::Busy);
        }
        st.in_flight.insert(key.clone(), name.to_string());
        st.active += 1;
        Ok(SpawnSlotGuard {
            tracker: Arc::clone(self),
            key,
        })
    }

    fn begin_stop_and_wait(&self) {
        let mut st = self.mu.lock().unwrap_or_else(|e| e.into_inner());
        st.stopping = true;
        while st.workers > 0 || st.active > 0 {
            st = self.cv.wait(st).unwrap_or_else(|e| e.into_inner());
        }
    }
}

/// Terminal frame written via the `/dev/null` reserve FD under `EMFILE`.
const CONTROL_EMFILE_REPLY: &[u8] =
    br#"{"ev":"closing","reason":"too_many_open_files","message":"too many open files on bus control server"}"#;

/// Returns the absolute path `<bus_dir>/control.sock`.
pub(crate) fn control_socket_path(bus_dir: &Path) -> PathBuf {
    bus_dir_file_path(bus_dir, BUS_CONTROL_SOCKET_FILE)
}

/// Returns the absolute path `<bus_dir>/control.lock`.
pub(crate) fn control_lock_path(bus_dir: &Path) -> PathBuf {
    bus_dir_file_path(bus_dir, BUS_CONTROL_LOCK_FILE)
}

/// Configuration for [`ControlServer`].
pub(crate) struct ControlServerConfig {
    pub own_host: String,
    pub bus_dir: PathBuf,
    pub default_termd_namespace: String,
    pub stream_socket: String,
    pub nc: Conn,
    pub rpc: Arc<RpcServer>,
    pub host_ver: Arc<HostVersionState>,
    pub funnel_fanout: FunnelFanout,
    pub store: Arc<Store>,
    pub service: Option<Arc<AgentService>>,
    pub ctx_share: Option<CtxShare>,
    pub serves_tasks: bool,
    pub max_event_out_bytes: usize,
    #[cfg(test)]
    pub sock_sndbuf: Option<libc::c_int>,
}

/// Shared handle allowing `agent bus status` to query whether `control.sock`
/// is actively serving and healthy without holding [`ControlServer`].
#[derive(Clone)]
pub(crate) struct ControlStatusHandle {
    serving: Arc<AtomicBool>,
    remote_events_err: Arc<(Mutex<Option<String>>, Condvar)>,
    #[cfg(test)]
    serving_notify: Arc<(Mutex<bool>, Condvar)>,
    #[cfg(test)]
    conn_state: Arc<(Mutex<usize>, Condvar)>,
    #[cfg(test)]
    slow_closing: Arc<(Mutex<usize>, Condvar)>,
    #[cfg(test)]
    rpc_workers_active: Arc<AtomicUsize>,
}

impl ControlStatusHandle {
    fn new(
        serving: Arc<AtomicBool>,
        #[allow(unused_variables)] conn_state: Arc<(Mutex<usize>, Condvar)>,
    ) -> Self {
        #[cfg(test)]
        let initial = serving.load(Ordering::SeqCst);
        Self {
            serving,
            remote_events_err: Arc::new((Mutex::new(None), Condvar::new())),
            #[cfg(test)]
            serving_notify: Arc::new((Mutex::new(initial), Condvar::new())),
            #[cfg(test)]
            conn_state,
            #[cfg(test)]
            slow_closing: Arc::new((Mutex::new(0usize), Condvar::new())),
            #[cfg(test)]
            rpc_workers_active: Arc::new(AtomicUsize::new(0)),
        }
    }

    pub(crate) fn is_serving(&self) -> bool {
        self.serving.load(Ordering::SeqCst) && self.remote_events_error().is_none()
    }

    /// `"serving"` while healthy, `"stopped"` while not serving, or
    /// `"degraded: remote events stopped: <reason>"` if the remote event hub
    /// subscription failed unexpectedly.
    pub(crate) fn status_label(&self) -> String {
        if !self.serving.load(Ordering::SeqCst) {
            return "stopped".to_string();
        }
        match self.remote_events_error() {
            None => "serving".to_string(),
            Some(reason) => format!("degraded: remote events stopped: {reason}"),
        }
    }

    fn remote_events_error(&self) -> Option<String> {
        self.remote_events_err
            .0
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    fn set_remote_events_err(&self, reason: String) {
        let (lock, cv) = &*self.remote_events_err;
        *lock.lock().unwrap_or_else(|e| e.into_inner()) = Some(reason);
        cv.notify_all();
    }

    fn set_serving(&self, val: bool) {
        self.serving.store(val, Ordering::SeqCst);
        #[cfg(test)]
        {
            let (lock, cv) = &*self.serving_notify;
            *lock.lock().unwrap_or_else(|e| e.into_inner()) = val;
            cv.notify_all();
        }
    }

    #[cfg(test)]
    fn note_slow_closing(&self) {
        let (lock, cv) = &*self.slow_closing;
        let mut g = lock.lock().unwrap_or_else(|e| e.into_inner());
        *g += 1;
        cv.notify_all();
    }

    #[cfg(test)]
    fn slow_closing_count(&self) -> usize {
        *self
            .slow_closing
            .0
            .lock()
            .unwrap_or_else(|e| e.into_inner())
    }

    #[cfg(test)]
    fn wait_degraded(&self, timeout: Duration) -> Option<String> {
        let (lock, cv) = &*self.remote_events_err;
        let deadline = std::time::Instant::now() + timeout;
        let mut g = lock.lock().unwrap_or_else(|e| e.into_inner());
        while g.is_none() {
            let Some(rem) = deadline.checked_duration_since(std::time::Instant::now()) else {
                break;
            };
            let (next, res) = cv.wait_timeout(g, rem).unwrap_or_else(|e| e.into_inner());
            g = next;
            if res.timed_out() {
                break;
            }
        }
        g.clone()
    }

    #[cfg(test)]
    fn wait_serving(&self, want: bool, timeout: Duration) -> bool {
        let (lock, cv) = &*self.serving_notify;
        let deadline = std::time::Instant::now() + timeout;
        let mut g = lock.lock().unwrap_or_else(|e| e.into_inner());
        while *g != want {
            let Some(rem) = deadline.checked_duration_since(std::time::Instant::now()) else {
                break;
            };
            let (next, res) = cv.wait_timeout(g, rem).unwrap_or_else(|e| e.into_inner());
            g = next;
            if res.timed_out() {
                break;
            }
        }
        *g == want
    }

    #[cfg(test)]
    pub(crate) fn wait_active_conns(&self, want: usize, timeout: Duration) -> usize {
        let (lock, cv) = &*self.conn_state;
        let deadline = std::time::Instant::now() + timeout;
        let mut g = lock.lock().unwrap_or_else(|e| e.into_inner());
        while *g != want {
            let Some(rem) = deadline.checked_duration_since(std::time::Instant::now()) else {
                break;
            };
            let (next, res) = cv.wait_timeout(g, rem).unwrap_or_else(|e| e.into_inner());
            g = next;
            if res.timed_out() {
                break;
            }
        }
        *g
    }

    #[cfg(test)]
    pub(crate) fn active_rpc_workers(&self) -> usize {
        self.rpc_workers_active.load(Ordering::Acquire)
    }
}

/// Callback registered by `serve_bus` so `OP_OUTBOX_APPENDED` wakes
/// `OutboxWatcher` immediately without timers or polling.
pub(crate) type OutboxKickFn = Arc<dyn Fn() + Send + Sync>;

/// Background `<bus_dir>/control.sock` server hosted by `agent bus run`.
pub(crate) struct ControlServer {
    status: ControlStatusHandle,
    outbox_kick: Arc<std::sync::OnceLock<OutboxKickFn>>,
    stop: Arc<AtomicBool>,
    stop_cancel: CancelFn,
    accept_wake_wr: Arc<OwnedFd>,
    thread: Option<JoinHandle<()>>,
}

impl ControlServer {
    pub(crate) fn start_with_lock(
        sock_path: &Path,
        lock_path: Option<&Path>,
        cfg: ControlServerConfig,
    ) -> anyhow::Result<Self> {
        #[cfg(test)]
        {
            Self::start_with_test_hooks(sock_path, lock_path, cfg, ControlTestHooks::default())
        }
        #[cfg(not(test))]
        {
            Self::start_with_lock_inner(sock_path, lock_path, cfg)
        }
    }

    #[cfg(test)]
    pub(crate) fn start_with_test_hooks(
        sock_path: &Path,
        lock_path: Option<&Path>,
        cfg: ControlServerConfig,
        test_hooks: ControlTestHooks,
    ) -> anyhow::Result<Self> {
        Self::start_with_lock_inner(sock_path, lock_path, cfg, test_hooks)
    }

    fn start_with_lock_inner(
        sock_path: &Path,
        lock_path: Option<&Path>,
        cfg: ControlServerConfig,
        #[cfg(test)] test_hooks: ControlTestHooks,
    ) -> anyhow::Result<Self> {
        check_socket_dir_labeled(sock_path, "bus control")?;

        let (accept_wake_rd, accept_wake_wr) = nonblocking_pipe()?;
        let accept_wake_wr = Arc::new(accept_wake_wr);
        let outbox_kick: Arc<std::sync::OnceLock<OutboxKickFn>> =
            Arc::new(std::sync::OnceLock::new());
        let stop = Arc::new(AtomicBool::new(false));
        let (stop_ctx, stop_cancel) = Context::with_cancel(&Context::background());

        let lock_state = match lock_path {
            Some(lp) => Some((
                lp.to_path_buf(),
                try_flock_nonblocking(open_lock_file(lp)?)?,
            )),
            None => None,
        };

        match lock_state {
            None | Some((_, LockAttempt::Acquired(_))) => {
                let lock_file = lock_state.map(|(_, att)| match att {
                    LockAttempt::Acquired(f) => f,
                    LockAttempt::Contended(_) => unreachable!(),
                });
                let (listener, socket_file) = bind_socket_labeled(sock_path, "bus control")?;
                let serving = Arc::new(AtomicBool::new(true));
                let conn_state = Arc::new((Mutex::new(0usize), Condvar::new()));
                let status =
                    ControlStatusHandle::new(Arc::clone(&serving), Arc::clone(&conn_state));
                let remote_hub = Arc::new(RemoteEventsHub::start(
                    &cfg.nc,
                    &cfg.own_host,
                    stop_ctx.clone(),
                    status.clone(),
                )?);

                let stop_cl = Arc::clone(&stop);
                let status_cl = status.clone();
                let outbox_kick_cl = Arc::clone(&outbox_kick);
                let accept_wake_wr_cl = Arc::clone(&accept_wake_wr);
                let stop_ctx_cl = stop_ctx.clone();
                let thread = std::thread::Builder::new()
                    .name("bus-control-srv".into())
                    .spawn(move || {
                        run_control_server(
                            listener,
                            cfg,
                            remote_hub,
                            status_cl.clone(),
                            outbox_kick_cl,
                            accept_wake_rd,
                            accept_wake_wr_cl,
                            conn_state,
                            stop_cl,
                            stop_ctx_cl,
                            #[cfg(test)]
                            test_hooks,
                        );
                        status_cl.set_serving(false);
                        // Unlink control.sock BEFORE releasing control.lock so a
                        // waiting successor never observes a stale socket path.
                        drop(socket_file);
                        drop(lock_file);
                    })
                    .map_err(|e| {
                        stop_cancel.cancel();
                        anyhow::anyhow!("spawning bus control server thread: {e}")
                    })?;
                Ok(Self {
                    status,
                    outbox_kick,
                    stop,
                    stop_cancel,
                    accept_wake_wr,
                    thread: Some(thread),
                })
            }
            Some((lp, LockAttempt::Contended(lock_file))) => {
                eprintln!(
                    "agent bus: waiting for previous control server on {} to release {}",
                    sock_path.display(),
                    lp.display()
                );
                let serving = Arc::new(AtomicBool::new(false));
                let conn_state = Arc::new((Mutex::new(0usize), Condvar::new()));
                let status =
                    ControlStatusHandle::new(Arc::clone(&serving), Arc::clone(&conn_state));
                let stop_main = Arc::clone(&stop);
                let status_cl = status.clone();
                let outbox_kick_cl = Arc::clone(&outbox_kick);
                let sock_owned = sock_path.to_path_buf();
                let accept_wake_wr_cl = Arc::clone(&accept_wake_wr);

                let thread = std::thread::Builder::new()
                    .name("bus-control-srv".into())
                    .spawn(move || {
                        let lock_file = match wait_for_contended_lock(
                            lock_file,
                            "bus-control-lock",
                            accept_wake_rd.as_raw_fd(),
                            &stop_main,
                        ) {
                            Ok(Some(f)) => f,
                            Ok(None) => {
                                drop(accept_wake_rd);
                                return;
                            }
                            Err(e) => {
                                eprintln!(
                                    "agent bus: control lock wait failed on {}: {e:#}",
                                    sock_owned.display()
                                );
                                drop(accept_wake_rd);
                                return;
                            }
                        };
                        let (listener, socket_file) =
                            match bind_socket_labeled(&sock_owned, "bus control") {
                                Ok(pair) => pair,
                                Err(e) => {
                                    eprintln!(
                                        "agent bus: control server not started on {}: {e:#}",
                                        sock_owned.display()
                                    );
                                    drop(lock_file);
                                    return;
                                }
                            };
                        let remote_hub = match RemoteEventsHub::start(
                            &cfg.nc,
                            &cfg.own_host,
                            stop_ctx.clone(),
                            status_cl.clone(),
                        ) {
                            Ok(hub) => Arc::new(hub),
                            Err(e) => {
                                eprintln!(
                                    "agent bus: control event hub not started on {}: {e:#}",
                                    sock_owned.display()
                                );
                                drop(socket_file);
                                drop(lock_file);
                                return;
                            }
                        };
                        status_cl.set_serving(true);
                        run_control_server(
                            listener,
                            cfg,
                            remote_hub,
                            status_cl.clone(),
                            outbox_kick_cl,
                            accept_wake_rd,
                            accept_wake_wr_cl,
                            conn_state,
                            stop_main,
                            stop_ctx,
                            #[cfg(test)]
                            test_hooks,
                        );
                        status_cl.set_serving(false);
                        drop(socket_file);
                        drop(lock_file);
                    })
                    .map_err(|e| anyhow::anyhow!("spawning bus control server thread: {e}"))?;

                Ok(Self {
                    status,
                    outbox_kick,
                    stop,
                    stop_cancel,
                    accept_wake_wr,
                    thread: Some(thread),
                })
            }
        }
    }

    pub(crate) fn status_handle(&self) -> ControlStatusHandle {
        self.status.clone()
    }

    pub(crate) fn set_outbox_kick(&self, kick: OutboxKickFn) {
        let _ = self.outbox_kick.set(kick);
    }

    /// Stops `control.sock`, cancels active RPCs, tears down client connections
    /// (auto-clearing owned client focus while `nc` is still up), joins all
    /// threads, unlinks `control.sock`, and releases `control.lock`.
    pub(crate) fn stop(&mut self) {
        self.stop.store(true, Ordering::SeqCst);
        self.stop_cancel.cancel();
        wake_fd(self.accept_wake_wr.as_raw_fd());
        if let Some(t) = self.thread.take() {
            let _ = t.join();
        }
    }
}

impl Drop for ControlServer {
    fn drop(&mut self) {
        self.stop();
    }
}

type LocalEventListener = Arc<dyn Fn(&Arc<[u8]>) + Send + Sync>;

struct LocalEventsInner {
    next_id: AtomicU64,
    listeners: Mutex<HashMap<u64, LocalEventListener>>,
}

struct LocalEventGuard {
    inner: Arc<LocalEventsInner>,
    id: u64,
}

impl Drop for LocalEventGuard {
    fn drop(&mut self) {
        self.inner
            .listeners
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&self.id);
    }
}

/// Single shared listener on [`FunnelFanout`] that encodes each post-bump
/// own-host [`ControlEvent`] once (and skips encoding completely when zero
/// control subscribers are attached) before sharing the `Arc<[u8]>` line across
/// every registered subscriber.
struct LocalEventsHub {
    inner: Arc<LocalEventsInner>,
    _funnel_guard: FunnelGuard,
}

impl LocalEventsHub {
    fn new(funnel_fanout: &FunnelFanout) -> Self {
        let inner = Arc::new(LocalEventsInner {
            next_id: AtomicU64::new(1),
            listeners: Mutex::new(HashMap::new()),
        });
        let inner_bg = Arc::clone(&inner);
        let guard = funnel_fanout.register(Arc::new(move |ev: &FunnelEvent| {
            let snapshot: Vec<LocalEventListener> = inner_bg
                .listeners
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .values()
                .cloned()
                .collect();
            if snapshot.is_empty() {
                return;
            }
            let ce = ControlEvent {
                ev: CONTROL_EV_BUS.to_string(),
                bus_instance: ev.bus_instance.clone(),
                host_ver: ev.host_ver,
                event: ev.event.clone(),
            };
            let Some(line) = encode_event_line(&ce) else {
                return;
            };
            let line: Arc<[u8]> = Arc::from(line);
            for cb in snapshot {
                cb(&line);
            }
        }));
        Self {
            inner,
            _funnel_guard: guard,
        }
    }

    fn register(&self, listener: LocalEventListener) -> LocalEventGuard {
        let id = self.inner.next_id.fetch_add(1, Ordering::Relaxed);
        self.inner
            .listeners
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(id, listener);
        LocalEventGuard {
            inner: Arc::clone(&self.inner),
            id,
        }
    }
}

type RemoteEventListener = Arc<dyn Fn(Option<&str>, &Arc<[u8]>) + Send + Sync>;

struct RemoteEventsInner {
    next_id: AtomicU64,
    listeners: Mutex<HashMap<u64, RemoteEventListener>>,
    alive_hosts: Mutex<BTreeSet<String>>,
}

struct RemoteEventGuard {
    inner: Arc<RemoteEventsInner>,
    id: u64,
}

impl Drop for RemoteEventGuard {
    fn drop(&mut self) {
        self.inner
            .listeners
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&self.id);
    }
}

/// Single shared Zenoh subscription for remote-host events and fleet
/// liveliness (`rmux/*/alive`). Own-host `Put` messages are explicitly
/// excluded so own-host events originate exclusively from `HostVersionFunnel`
/// strictly after `host_ver` bumps.
/// Extracts initial alive host names from [`Conn::alive_now`], keeping any
/// hosts already received in [`agent_bus::AliveTimeoutError::partial_keys`]
/// when a slow route causes the liveliness query to time out.
fn initial_alive_hosts_from_check(res: anyhow::Result<Vec<String>>) -> BTreeSet<String> {
    let alive_keys = match res {
        Ok(keys) => keys,
        Err(e) => e
            .downcast_ref::<agent_bus::AliveTimeoutError>()
            .map(|t| t.partial_keys.clone())
            .unwrap_or_default(),
    };
    let mut initial_alive = BTreeSet::new();
    for k in alive_keys {
        let h = host_of_key(&k, "alive");
        if !h.is_empty() {
            initial_alive.insert(h.to_string());
        }
    }
    initial_alive
}

struct RemoteEventsHub {
    inner: Arc<RemoteEventsInner>,
    thread: Mutex<Option<JoinHandle<()>>>,
}

impl RemoteEventsHub {
    fn start(
        nc: &Conn,
        own_host: &str,
        stop_ctx: Context,
        status: ControlStatusHandle,
    ) -> anyhow::Result<Self> {
        let keys = vec![
            SubscribeKey::Put(subject_all_status("*")),
            SubscribeKey::Put(subject_lifecycle("*", "*")),
            SubscribeKey::Put(subject_focus("*")),
            SubscribeKey::Put(subject_client_focus("*", "*")),
            SubscribeKey::Put(subject_message("*")),
            SubscribeKey::Put(subject_session("*")),
            SubscribeKey::Put(subject_changed("*")),
            SubscribeKey::Alive(subject_alive("*")),
        ];
        let mut sub = nc.subscribe_keys(&keys)?;
        nc.flush_timeout(SUBSCRIBE_FLUSH_TIMEOUT)?;

        let initial_alive = initial_alive_hosts_from_check(
            nc.alive_now(&subject_alive("*"), SUBSCRIBE_FLUSH_TIMEOUT),
        );

        let inner = Arc::new(RemoteEventsInner {
            next_id: AtomicU64::new(1),
            listeners: Mutex::new(HashMap::new()),
            alive_hosts: Mutex::new(initial_alive),
        });
        let inner_bg = Arc::clone(&inner);
        let own_prefix = format!("rmux/{own_host}/");
        let own_alive = subject_alive(own_host);
        let thread = std::thread::Builder::new()
            .name("bus-control-events".into())
            .spawn(move || {
                loop {
                    match sub.next_msg_ctx(&stop_ctx) {
                        Ok(msg) => {
                            if sub.take_dropped() {
                                emit_remote(
                                    &inner_bg,
                                    &ControlEvent {
                                        ev: CONTROL_EV_BUS.to_string(),
                                        bus_instance: String::new(),
                                        host_ver: 0,
                                        event: KindedEvent::Connected {
                                            reason: CONNECTED_DROPPED.to_string(),
                                            at: agent_bus::time_now(),
                                        },
                                    },
                                );
                            }
                            // Exclude all own-host Put subjects; only own-host
                            // liveliness (`rmux/<own>/alive`) and remote hosts
                            // pass through this subscription.
                            if msg.subject != own_alive && msg.subject.starts_with(&own_prefix) {
                                continue;
                            }
                            let Some(Ok(event)) = decode_kinded_event(&msg) else {
                                continue;
                            };
                            if let KindedEvent::Alive { ref host, up, .. } = event {
                                let mut alive = inner_bg
                                    .alive_hosts
                                    .lock()
                                    .unwrap_or_else(|e| e.into_inner());
                                if up {
                                    alive.insert(host.clone());
                                } else {
                                    alive.remove(host);
                                }
                            }
                            emit_remote(
                                &inner_bg,
                                &ControlEvent {
                                    ev: CONTROL_EV_BUS.to_string(),
                                    bus_instance: String::new(),
                                    host_ver: 0,
                                    event,
                                },
                            );
                        }
                        Err(e) => {
                            if !stop_ctx.is_done() {
                                let reason = format!("{e:#}");
                                eprintln!(
                                    "agent bus: control remote events subscription stopped unexpectedly: {reason}"
                                );
                                status.set_remote_events_err(reason);
                                emit_remote(
                                    &inner_bg,
                                    &ControlEvent {
                                        ev: CONTROL_EV_BUS.to_string(),
                                        bus_instance: String::new(),
                                        host_ver: 0,
                                        event: KindedEvent::Connected {
                                            reason: CONNECTED_DROPPED.to_string(),
                                            at: agent_bus::time_now(),
                                        },
                                    },
                                );
                            }
                            break;
                        }
                    }
                }
                let _ = sub.unsubscribe();
            })
            .map_err(|e| anyhow::anyhow!("spawning bus control event hub thread: {e}"))?;

        Ok(Self {
            inner,
            thread: Mutex::new(Some(thread)),
        })
    }

    fn register(&self, listener: RemoteEventListener) -> RemoteEventGuard {
        let id = self.inner.next_id.fetch_add(1, Ordering::Relaxed);
        self.inner
            .listeners
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(id, listener);
        RemoteEventGuard {
            inner: Arc::clone(&self.inner),
            id,
        }
    }

    fn alive_hosts_snapshot(&self) -> Vec<String> {
        self.inner
            .alive_hosts
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .iter()
            .cloned()
            .collect()
    }

    fn join(&self) {
        if let Some(t) = self.thread.lock().unwrap_or_else(|e| e.into_inner()).take() {
            let _ = t.join();
        }
    }
}

fn emit_remote(inner: &RemoteEventsInner, ev: &ControlEvent) {
    let snapshot: Vec<RemoteEventListener> = inner
        .listeners
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .values()
        .cloned()
        .collect();
    if snapshot.is_empty() {
        return;
    }
    let Some(line) = encode_event_line(ev) else {
        return;
    };
    let line: Arc<[u8]> = Arc::from(line);
    let host = kinded_event_host(&ev.event);
    for cb in snapshot {
        cb(host, &line);
    }
}

/// Serializes client focus mutations and ownership tracking so a closing
/// connection can never clobber a newer connection that reclaimed the same
/// `client` name or an out-of-band CLI (`agent focus --client` / `cleanup`)
/// update, and stale control-owned records left by a crashed bus are cleared
/// on start.
///
/// `owners` intentionally spans the SQLite write, ownership map update, and
/// Zenoh `put` in `set`/`clear`/`clear_owned_on_disconnect` so the in-memory
/// owner map, SQLite store, and bus publish order stay strictly serialized per
/// client with no reclaim/clear interleaving window. Neither event hub
/// acquires `owners`, so holding it across local store/bus I/O cannot deadlock.
struct FocusRegistry {
    owners: Mutex<HashMap<String, u64>>,
    bus_instance: String,
    own_host: String,
    bus_dir: PathBuf,
    default_termd_namespace: String,
    store: Arc<Store>,
    service: Option<Arc<AgentService>>,
    nc: Conn,
}

struct FocusSetParams {
    client: String,
    target_host: String,
    ns: String,
    terminal: String,
    session: String,
    agent: Option<String>,
    for_bot: Option<String>,
}

impl FocusRegistry {
    fn set(&self, conn_id: u64, params: FocusSetParams) -> anyhow::Result<ClientFocus> {
        validate_client(&params.client)?;
        let target_host = if params.target_host.is_empty() {
            self.own_host.clone()
        } else {
            validate_host(&params.target_host)?;
            canonical_host(&self.bus_dir, &self.own_host, &params.target_host)
        };
        let for_bot = match params.for_bot {
            Some(b) if !b.is_empty() => {
                validate_bot(&b)?;
                Some(b)
            }
            _ => None,
        };
        let agent = match params.agent {
            Some(a) if !a.is_empty() => {
                agent_bus::validate_agent(&a)?;
                Some(a)
            }
            _ => None,
        };
        let mut ns = params.ns;
        let mut terminal = params.terminal;
        let mut session = params.session;
        if !ns.is_empty() {
            validate_terminal(&ns, "namespace")?;
        }
        if !terminal.is_empty() {
            validate_terminal(&terminal, "terminal")?;
        }
        // Mirror `cli/focus_client.rs` defaults for local agent or raw terminal targets.
        if let Some(ref agent_name) = agent {
            if target_host.eq_ignore_ascii_case(&self.own_host)
                && let Ok(Some(a)) = self.store.get_agent(agent_name)
            {
                if ns.is_empty() {
                    ns = self
                        .service
                        .as_ref()
                        .map(|s| s.agent_namespace_for(&a).to_string())
                        .unwrap_or_else(|| self.default_termd_namespace.clone());
                }
                if terminal.is_empty() {
                    terminal = a.session_name.clone();
                }
                if session.is_empty() {
                    session = a.session_name;
                }
            }
        } else if ns.is_empty() {
            ns = self.default_termd_namespace.clone();
        }
        if session.is_empty() && !terminal.is_empty() {
            session = terminal.clone();
        } else if terminal.is_empty() && !session.is_empty() {
            terminal = session.clone();
        }

        let rec = ClientFocus {
            host: self.own_host.clone(),
            target_host,
            client: params.client,
            ns,
            terminal,
            session,
            agent,
            for_bot,
            at: agent_bus::time_now(),
            cleared: false,
        };
        rec.validate()?;

        let owner = self.owner_tag(conn_id);
        let pub_res = {
            let mut owners = self.owners.lock().unwrap_or_else(|e| e.into_inner());
            agent_fleet::client_focus::set_control_owned(&self.store, &rec, &owner)?;
            owners.insert(rec.client.clone(), conn_id);
            publish_client_focus(&self.nc, &rec)
        };
        if pub_res.is_ok() {
            let _ = self.nc.flush_timeout(FOCUS_FLUSH_TIMEOUT);
        }
        Ok(rec)
    }

    fn owner_tag(&self, conn_id: u64) -> String {
        format!("{}:{conn_id}", self.bus_instance)
    }

    fn clear(&self, client: &str) -> anyhow::Result<ClientFocus> {
        validate_client(client)?;
        let (rec, pub_res) = {
            let mut owners = self.owners.lock().unwrap_or_else(|e| e.into_inner());
            let rec = agent_fleet::client_focus::clear(&self.store, &self.own_host, client)?;
            owners.remove(client);
            let pub_res = publish_client_focus(&self.nc, &rec);
            (rec, pub_res)
        };
        if pub_res.is_ok() {
            let _ = self.nc.flush_timeout(FOCUS_FLUSH_TIMEOUT);
        }
        Ok(rec)
    }

    fn clear_owned_on_disconnect(&self, conn_id: u64, clients: &HashSet<String>) {
        if clients.is_empty() {
            return;
        }
        let owner = self.owner_tag(conn_id);
        let mut published = false;
        {
            let mut owners = self.owners.lock().unwrap_or_else(|e| e.into_inner());
            for client in clients {
                if owners.get(client).copied() == Some(conn_id) {
                    owners.remove(client);
                    if let Ok(Some(rec)) = agent_fleet::client_focus::clear_if_control_owner(
                        &self.store,
                        &self.own_host,
                        client,
                        &owner,
                    ) && publish_client_focus(&self.nc, &rec).is_ok()
                    {
                        published = true;
                    }
                }
            }
        }
        if published {
            let _ = self.nc.flush_timeout(FOCUS_FLUSH_TIMEOUT);
        }
    }

    /// Clears stale control-owned focus rows left behind by a prior bus
    /// instance (e.g. after a `SIGKILL`), while leaving CLI-written focus
    /// records untouched.
    fn clear_stale_on_start(&self) {
        let cleared = match agent_fleet::client_focus::clear_stale_control_owned(
            &self.store,
            &self.own_host,
            &self.bus_instance,
        ) {
            Ok(c) => c,
            Err(e) => {
                eprintln!("agent bus: clearing stale control-owned focus on start failed: {e:#}");
                return;
            }
        };
        let mut published = false;
        for rec in cleared {
            if publish_client_focus(&self.nc, &rec).is_ok() {
                published = true;
            }
        }
        if published {
            let _ = self.nc.flush_timeout(FOCUS_FLUSH_TIMEOUT);
        }
    }
}

struct ControlShared {
    own_host: String,
    bus_dir: PathBuf,
    stream_socket: String,
    nc: Conn,
    rpc: Arc<RpcServer>,
    host_ver: Arc<HostVersionState>,
    local_hub: LocalEventsHub,
    remote_hub: Arc<RemoteEventsHub>,
    focus: FocusRegistry,
    ctx_share: Option<CtxShare>,
    serves_tasks: bool,
    max_event_out_bytes: usize,
    next_conn_id: AtomicU64,
    spawn_tracker: Arc<SpawnTracker>,
    outbox_kick: Arc<std::sync::OnceLock<OutboxKickFn>>,
    stop_ctx: Context,
    #[cfg(test)]
    status: ControlStatusHandle,
    #[cfg(test)]
    sock_sndbuf: Option<libc::c_int>,
    #[cfg(test)]
    max_recv_bytes_per_iter: usize,
    #[cfg(test)]
    peer_caller_override: Option<super::practice::PeerCaller>,
    #[cfg(test)]
    spawn_hook: Option<ControlSpawnHook>,
}

impl ControlShared {
    fn recv_bytes_per_iter(&self) -> usize {
        #[cfg(test)]
        {
            self.max_recv_bytes_per_iter
        }
        #[cfg(not(test))]
        {
            MAX_CONTROL_RECV_BYTES_PER_ITER
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn run_control_server(
    listener: UnixListener,
    cfg: ControlServerConfig,
    remote_hub: Arc<RemoteEventsHub>,
    #[allow(unused_variables)] status: ControlStatusHandle,
    outbox_kick: Arc<std::sync::OnceLock<OutboxKickFn>>,
    accept_wake_rd: OwnedFd,
    accept_wake_wr: Arc<OwnedFd>,
    conn_state: Arc<(Mutex<usize>, Condvar)>,
    stop: Arc<AtomicBool>,
    stop_ctx: Context,
    #[cfg(test)] test_hooks: ControlTestHooks,
) {
    let _ = listener.set_nonblocking(true);
    let bus_instance = cfg.host_ver.bus_instance().to_string();
    let local_hub = LocalEventsHub::new(&cfg.funnel_fanout);
    let shared = Arc::new(ControlShared {
        own_host: cfg.own_host.clone(),
        bus_dir: cfg.bus_dir.clone(),
        stream_socket: cfg.stream_socket,
        nc: cfg.nc.clone(),
        rpc: cfg.rpc,
        host_ver: cfg.host_ver,
        local_hub,
        remote_hub: Arc::clone(&remote_hub),
        focus: FocusRegistry {
            owners: Mutex::new(HashMap::new()),
            bus_instance,
            own_host: cfg.own_host,
            bus_dir: cfg.bus_dir,
            default_termd_namespace: cfg.default_termd_namespace,
            store: cfg.store,
            service: cfg.service,
            nc: cfg.nc,
        },
        ctx_share: cfg.ctx_share,
        serves_tasks: cfg.serves_tasks,
        max_event_out_bytes: cfg.max_event_out_bytes.max(1),
        next_conn_id: AtomicU64::new(1),
        spawn_tracker: Arc::new(SpawnTracker::new()),
        outbox_kick,
        stop_ctx: stop_ctx.clone(),
        #[cfg(test)]
        status,
        #[cfg(test)]
        sock_sndbuf: cfg.sock_sndbuf,
        #[cfg(test)]
        max_recv_bytes_per_iter: MAX_CONTROL_RECV_BYTES_PER_ITER,
        #[cfg(test)]
        peer_caller_override: test_hooks.peer_caller,
        #[cfg(test)]
        spawn_hook: test_hooks.spawn_hook,
    });

    shared.focus.clear_stale_on_start();

    let conns = ActiveConns::with_state(accept_wake_wr, conn_state);
    let mut emfile_reply = CONTROL_EMFILE_REPLY.to_vec();
    emfile_reply.push(b'\n');
    run_accept_loop(
        &listener,
        &accept_wake_rd,
        &stop,
        &conns.state,
        &conns.close_seq,
        AcceptLoopConfig {
            label: "control.sock",
            emfile_reply: &emfile_reply,
        },
        AcceptLoopHooks {
            accept_fn: |ln: &UnixListener| ln.accept(),
            open_reserve: || std::fs::File::open("/dev/null").ok(),
            on_accept: |sock| {
                spawn_control_conn(
                    sock,
                    Arc::clone(&shared),
                    Arc::clone(&stop),
                    stop_ctx.clone(),
                    &conns,
                );
            },
            on_poll: || {},
        },
    );

    drop(listener);
    drop(accept_wake_rd);
    conns.wait_zero();
    shared.spawn_tracker.begin_stop_and_wait();
    remote_hub.join();
}

/// Discards any buffered unread client bytes before closing `sock` after
/// writing a terminal reply (`close_after_flush` or connection-cap refusal) so
/// Linux `AF_UNIX` `close()` delivers a clean EOF instead of `ECONNRESET`.
fn drain_unread_nonblocking(sock: &UnixStream) {
    let mut buf = [0u8; 4096];
    let mut drained = 0usize;
    while drained < MAX_CONTROL_RECV_BYTES_PER_ITER {
        // SAFETY: non-blocking drain of owned socket fd into stack buffer.
        let n = unsafe {
            libc::recv(
                sock.as_raw_fd(),
                buf.as_mut_ptr().cast(),
                buf.len(),
                libc::MSG_DONTWAIT,
            )
        };
        if n > 0 {
            drained += n as usize;
        } else {
            break;
        }
    }
}

fn spawn_control_conn(
    sock: UnixStream,
    shared: Arc<ControlShared>,
    stop: Arc<AtomicBool>,
    stop_ctx: Context,
    conns: &ActiveConns,
) {
    let Some(guard) = conns.try_enter(MAX_CONTROL_CONNS) else {
        if configure_nosigpipe(&sock).is_ok() {
            let closing = ControlClosingEvent {
                ev: CONTROL_EV_CLOSING.to_string(),
                reason: CONTROL_CLOSE_TOO_MANY_CONNECTIONS.to_string(),
                limit_bytes: 0,
                message: format!(
                    "bus control server at connection limit ({MAX_CONTROL_CONNS}); closing connection"
                ),
            };
            if let Some(line) = encode_closing_line(&closing) {
                let _ = send_nosigpipe(&sock, &line);
            }
            drain_unread_nonblocking(&sock);
        }
        return;
    };
    let conn_id = shared.next_conn_id.fetch_add(1, Ordering::Relaxed);
    let _ = std::thread::Builder::new()
        .name("bus-control-conn".into())
        .spawn(move || {
            let _guard = guard;
            handle_control_conn(conn_id, sock, shared, stop, stop_ctx);
        });
}

struct ConnInboxState {
    rpc_replies: VecDeque<Arc<[u8]>>,
    events: VecDeque<Arc<[u8]>>,
    event_bytes: usize,
    slow_overflow: bool,
    /// `None` => all hosts; `Some(set)` => only those canonical host names.
    hosts_filter: Option<HashSet<String>>,
    own_host_subscribed: bool,
    subscribed: bool,
    /// Set once `handle_control_conn` begins teardown so off-slot workers
    /// (`OP_SPAWN`) drop late replies cleanly without queuing or touching the
    /// wake pipe.
    closed: bool,
    /// Number of off-slot `OP_SPAWN` workers started by this connection whose
    /// reply has not been pushed yet (used so half-close `SHUT_WR` waits for
    /// the reply while a full disconnect exits immediately).
    pending_spawns: usize,
}

impl ConnInboxState {
    fn matches_host(&self, host: Option<&str>) -> bool {
        match (&self.hosts_filter, host) {
            (None, _) => true,
            (Some(_), None) => true,
            (Some(set), Some(h)) => set.iter().any(|want| want.eq_ignore_ascii_case(h)),
        }
    }
}

struct ConnInbox {
    mu: Mutex<ConnInboxState>,
    wake_wr: Arc<OwnedFd>,
    max_event_bytes: usize,
}

impl ConnInbox {
    /// Queues one pre-encoded event line for this connection. If queueing
    /// `line` would exceed `max_event_bytes` (including a single event larger
    /// than `max_event_bytes`), latches `slow_overflow = true`, drops queued
    /// events, and wakes the connection loop to enter slow-subscriber close.
    fn push_event_line(&self, line: Arc<[u8]>) {
        let mut st = self.mu.lock().unwrap_or_else(|e| e.into_inner());
        if !st.subscribed || st.slow_overflow {
            return;
        }
        if st.event_bytes.saturating_add(line.len()) > self.max_event_bytes {
            st.slow_overflow = true;
            st.events.clear();
            st.event_bytes = 0;
        } else {
            st.event_bytes += line.len();
            st.events.push_back(line);
        }
        drop(st);
        wake_fd(self.wake_wr.as_raw_fd());
    }

    fn push_rpc_reply(&self, line: Vec<u8>) {
        let mut st = self.mu.lock().unwrap_or_else(|e| e.into_inner());
        if st.closed {
            return;
        }
        st.rpc_replies.push_back(Arc::from(line));
        drop(st);
        wake_fd(self.wake_wr.as_raw_fd());
    }

    fn begin_spawn(&self) {
        let mut st = self.mu.lock().unwrap_or_else(|e| e.into_inner());
        st.pending_spawns = st.pending_spawns.saturating_add(1);
    }

    /// Completes one off-slot `OP_SPAWN` worker for this connection, pushing
    /// `reply` if present and the connection is still open, and waking the
    /// connection's `poll(2)` loop. If the connection already closed, silently
    /// drops the reply without panicking, logging, or touching `wake_wr`.
    fn finish_spawn(&self, reply: Option<Vec<u8>>) {
        let mut st = self.mu.lock().unwrap_or_else(|e| e.into_inner());
        st.pending_spawns = st.pending_spawns.saturating_sub(1);
        if st.closed {
            return;
        }
        if let Some(line) = reply {
            st.rpc_replies.push_back(Arc::from(line));
        }
        drop(st);
        wake_fd(self.wake_wr.as_raw_fd());
    }
}

struct OutFrame {
    bytes: Arc<[u8]>,
    off: usize,
    is_event: bool,
}

fn encode_response_line(resp: &ControlResponse) -> Vec<u8> {
    let encoded = match serde_json::to_vec(resp) {
        Ok(mut v) => {
            v.push(b'\n');
            v
        }
        Err(e) => {
            let fallback = ControlResponse {
                id: resp.id,
                ok: false,
                error: sanitize_terminal(&format!("encoding control response: {e}")),
                ..Default::default()
            };
            let mut v = serde_json::to_vec(&fallback)
                .unwrap_or_else(|_| br#"{"id":0,"ok":false,"error":"encoding error"}"#.to_vec());
            v.push(b'\n');
            v
        }
    };
    if encoded.len() > MAX_CONTROL_RESP_LINE {
        let too_big = ControlResponse {
            id: resp.id,
            ok: false,
            error: format!(
                "RPC response exceeds {} byte limit (narrow `only`, `sessions`, or `history`)",
                MAX_CONTROL_RESP_LINE
            ),
            ..Default::default()
        };
        let mut v = serde_json::to_vec(&too_big)
            .unwrap_or_else(|_| br#"{"id":0,"ok":false,"error":"response too large"}"#.to_vec());
        v.push(b'\n');
        return v;
    }
    encoded
}

fn encode_event_line(ev: &ControlEvent) -> Option<Vec<u8>> {
    let mut v = serde_json::to_vec(ev).ok()?;
    v.push(b'\n');
    Some(v)
}

/// Rewrites `out_buf` for bounded slow-subscriber shutdown: keeps only the
/// unwritten tail of any partially-written front frame (plus already-queued
/// non-event replies when only the event queue overflowed), drops all unsent
/// event frames, appends the terminal [`ControlClosingEvent`], and recomputes
/// `out_bytes` / `out_event_bytes`. The caller drops event guards, sets
/// `close_after_flush = true`, and stays in the existing `poll(2)` loop on
/// `POLLOUT`, the wake pipe, and `stop` (bounded memory, zero timers).
fn prepare_slow_closing(
    out_buf: &mut VecDeque<OutFrame>,
    out_bytes: &mut usize,
    out_event_bytes: &mut usize,
    keep_non_event_replies: bool,
    limit_bytes: usize,
    what: &str,
) {
    let mut kept = VecDeque::new();
    let mut total = 0usize;
    while let Some(frame) = out_buf.pop_front() {
        if frame.off > 0 || (keep_non_event_replies && !frame.is_event) {
            total += frame.bytes.len().saturating_sub(frame.off);
            kept.push_back(frame);
        }
    }
    let closing = ControlClosingEvent {
        ev: CONTROL_EV_CLOSING.to_string(),
        reason: CONTROL_CLOSE_SLOW_SUBSCRIBER.to_string(),
        limit_bytes: limit_bytes as u64,
        message: format!("{what} exceeded {limit_bytes} bytes; closing connection"),
    };
    if let Some(bytes) = encode_closing_line(&closing) {
        total += bytes.len();
        kept.push_back(OutFrame {
            bytes: Arc::from(bytes),
            off: 0,
            is_event: false,
        });
    }
    *out_buf = kept;
    *out_bytes = total;
    *out_event_bytes = 0;
}

/// Encodes one [`ControlClosingEvent`] as a single NDJSON wire line.
fn encode_closing_line(closing: &ControlClosingEvent) -> Option<Vec<u8>> {
    let mut bytes = serde_json::to_vec(closing).ok()?;
    bytes.push(b'\n');
    Some(bytes)
}

/// Drops unsent queued event frames from `out_buf` on `events_unsubscribe`
/// while preserving any partially-written front frame and all non-event replies.
fn drop_unsent_events(
    out_buf: &mut VecDeque<OutFrame>,
    out_bytes: &mut usize,
    out_event_bytes: &mut usize,
) {
    let mut kept = VecDeque::with_capacity(out_buf.len());
    let mut total = 0usize;
    let mut event_total = 0usize;
    while let Some(frame) = out_buf.pop_front() {
        if frame.off > 0 || !frame.is_event {
            let rem = frame.bytes.len().saturating_sub(frame.off);
            total += rem;
            if frame.is_event {
                event_total += rem;
            }
            kept.push_back(frame);
        }
    }
    *out_buf = kept;
    *out_bytes = total;
    *out_event_bytes = event_total;
}

/// Returns `true` when a connection that already hit `read_eof` with an empty
/// (or unwritable) `out_buf` can safely close.
///
/// Lock order is strictly `rpc_workers` then `inbox.mu` (reverse of the RPC
/// worker's push-reply-then-decrement order) so a reply pushed right before a
/// worker drops `in_flight` to 0 can never be missed on half-close.
fn should_exit_on_read_eof(
    rpc_workers: &(Mutex<usize>, Condvar),
    inbox: &ConnInbox,
    sock: &UnixStream,
    write_closed: bool,
) -> bool {
    let in_flight = *rpc_workers.0.lock().unwrap_or_else(|e| e.into_inner());
    let (subscribed, has_pending_replies, pending_spawns) = {
        let st = inbox.mu.lock().unwrap_or_else(|e| e.into_inner());
        (st.subscribed, !st.rpc_replies.is_empty(), st.pending_spawns)
    };
    if in_flight != 0 {
        return false;
    }
    if write_closed {
        return true;
    }
    !has_pending_replies && (!(subscribed || pending_spawns > 0) || is_peer_write_closed(sock))
}

/// Extracts the connected peer's PID from a local Unix domain socket using
/// `SO_PEERCRED` (Linux) or `LOCAL_PEERPID` (macOS). Returns `None` on other
/// platforms or when the kernel reports an invalid/zero PID (fail closed).
fn peer_pid_of(sock: &UnixStream) -> Option<i32> {
    #[cfg(target_os = "linux")]
    {
        // SAFETY: `libc::ucred` is plain old data; `getsockopt` writes at most `len` bytes.
        let mut cred: libc::ucred = unsafe { std::mem::zeroed() };
        let mut len = std::mem::size_of::<libc::ucred>() as libc::socklen_t;
        let rc = unsafe {
            libc::getsockopt(
                sock.as_raw_fd(),
                libc::SOL_SOCKET,
                libc::SO_PEERCRED,
                (&raw mut cred).cast(),
                &raw mut len,
            )
        };
        (rc == 0 && cred.pid > 0).then_some(cred.pid)
    }
    #[cfg(target_os = "macos")]
    {
        let mut pid: libc::pid_t = 0;
        let mut len = std::mem::size_of::<libc::pid_t>() as libc::socklen_t;
        // SAFETY: `getsockopt(SOL_LOCAL, LOCAL_PEERPID)` writes a single `pid_t`.
        let rc = unsafe {
            libc::getsockopt(
                sock.as_raw_fd(),
                libc::SOL_LOCAL,
                libc::LOCAL_PEERPID,
                (&raw mut pid).cast(),
                &raw mut len,
            )
        };
        (rc == 0 && pid > 0).then_some(pid)
    }
    #[cfg(not(any(target_os = "linux", target_os = "macos")))]
    {
        let _ = sock;
        None
    }
}

/// Reads `AGENT_NAME`, `CLAUDECODE`, and `AI_AGENT` from the peer process
/// environment for a same-UID process.
///
/// - For an in-process peer (unit tests where client and `ControlServer` share
///   a PID), reads `std::env::var` so test `EnvGuard` mutations are respected
///   (Linux `/proc/self/environ` is an immutable `execve` snapshot).
/// - For any other PID on Linux, reads `/proc/<pid>/environ`; an unreadable
///   environ file returns `Err` so the caller fails closed to `Unknown` rather
///   than falling open as a person.
/// - On macOS, a non-root process cannot read another process's environment
///   without special entitlements, so macOS returns `Ok((None, None, None))`
///   and relies on `LOCAL_PEERPID` + `proc_ancestors` + `AgentService::caller_agent`
///   (macOS hosts are leaf hosts, not the practice store host).
#[derive(Debug, Default)]
struct PeerAgentEnv {
    agent_name: Option<String>,
    claudecode: Option<String>,
    ai_agent: Option<String>,
}

fn read_peer_agent_env(pid: i32) -> Result<PeerAgentEnv, String> {
    let parse_non_empty =
        |v: Option<String>| v.map(|s| s.trim().to_string()).filter(|s| !s.is_empty());
    if pid == std::process::id() as i32 {
        return Ok(PeerAgentEnv {
            agent_name: parse_non_empty(std::env::var("AGENT_NAME").ok()),
            claudecode: parse_non_empty(std::env::var("CLAUDECODE").ok()),
            ai_agent: parse_non_empty(std::env::var("AI_AGENT").ok()),
        });
    }
    #[cfg(target_os = "linux")]
    {
        let bytes = std::fs::read(format!("/proc/{pid}/environ"))
            .map_err(|e| format!("reading /proc/{pid}/environ: {e}"))?;
        let mut env = PeerAgentEnv::default();
        for entry in bytes.split(|&b| b == 0) {
            if let Ok(s) = std::str::from_utf8(entry)
                && let Some((k, v)) = s.split_once('=')
            {
                match k {
                    "AGENT_NAME" => env.agent_name = parse_non_empty(Some(v.to_string())),
                    "CLAUDECODE" => env.claudecode = parse_non_empty(Some(v.to_string())),
                    "AI_AGENT" => env.ai_agent = parse_non_empty(Some(v.to_string())),
                    _ => {}
                }
            }
        }
        Ok(env)
    }
    #[cfg(not(target_os = "linux"))]
    {
        // macOS does not expose peer process environment to same-UID non-root
        // processes; rely on `LOCAL_PEERPID` + `proc_ancestors` + `caller_agent`.
        let _ = parse_non_empty;
        Ok(PeerAgentEnv::default())
    }
}

/// Lazy per-connection peer caller resolver for `control.sock`.
///
/// Captures only `peer_pid` at accept (one `getsockopt`, zero `/proc` or termd
/// lookups on non-practice connections), resolving and caching `PeerCaller` on
/// the first practice write op (`OP_PRACTICE_*`) or `Slice::Practice` read
/// (`OP_VIEW` / `OP_MANAGE`).
struct ConnPeerCaller {
    peer_pid: Option<i32>,
    resolved: std::sync::OnceLock<super::practice::PeerCaller>,
}

impl ConnPeerCaller {
    fn from_socket(sock: &UnixStream) -> Self {
        Self {
            peer_pid: peer_pid_of(sock),
            resolved: std::sync::OnceLock::new(),
        }
    }

    #[cfg(test)]
    fn fixed(caller: super::practice::PeerCaller) -> Self {
        let resolved = std::sync::OnceLock::new();
        let _ = resolved.set(caller);
        Self {
            peer_pid: None,
            resolved,
        }
    }

    fn resolve(&self, shared: &ControlShared) -> &super::practice::PeerCaller {
        self.resolved
            .get_or_init(|| resolve_peer_caller_for_pid(self.peer_pid, shared))
    }
}

/// Extracts `[pid, ...ancestors]` from a `ProcTree` snapshot, failing closed
/// if `pid` itself is absent from the process tree (e.g. a peer that exited
/// after connecting on macOS, where there is no `/proc/<pid>/environ` read to
/// fail closed later).
#[cfg_attr(target_os = "linux", allow(dead_code))]
fn peer_chain_from_tree(tree: &agent_base::util::ProcTree, pid: i32) -> Result<Vec<i32>, String> {
    if !tree.contains_key(&pid) {
        return Err(format!("peer pid {pid} not found in process tree"));
    }
    let mut chain = tree.ancestors(pid);
    if chain.first().copied() != Some(pid) {
        chain.insert(0, pid);
    }
    Ok(chain)
}

/// Resolves `[peer_pid, ...ancestors]` for a live peer process, failing closed
/// if the process tree cannot be read or (on macOS / non-Linux) if `pid` is
/// missing from the live process tree.
fn peer_ancestors_live(pid: i32) -> Result<Vec<i32>, String> {
    #[cfg(target_os = "linux")]
    {
        let mut chain = agent_base::util::proc_ancestors(pid)
            .map_err(|e| format!("proc_ancestors({pid}): {e:#}"))?;
        // `proc_ancestors(pid)` starts at `pid`'s parent; prepend `pid` itself
        // so `AgentService::caller_agent` inspects `pid`'s own cgroup leaf and
        // pane. (A dead Linux pid also fails closed in `read_peer_agent_env`.)
        if chain.first().copied() != Some(pid) {
            chain.insert(0, pid);
        }
        Ok(chain)
    }
    #[cfg(not(target_os = "linux"))]
    {
        let tree = agent_base::util::read_proc_tree()
            .map_err(|e| format!("read_proc_tree({pid}): {e:#}"))?;
        peer_chain_from_tree(&tree, pid)
    }
}

/// Resolves caller identity for `peer_pid`:
/// `[peer_pid, ...proc_ancestors(peer_pid)]` -> `AgentService::caller_agent` ->
/// peer `AGENT_NAME`/`CLAUDECODE`/`AI_AGENT`.
///
/// Fails closed (`PeerCaller::Unknown`) if `peer_pid` is missing, the ancestor
/// walk fails, `peer_pid` is absent from the process tree (macOS dead peer),
/// `/proc/<pid>/environ` is unreadable (Linux), or the local service check
/// fails. Person-started AI sessions (`CLAUDECODE` / `AI_AGENT` without
/// `AGENT_NAME`) resolve to `PeerCaller::AiSession(<label>)` matching
/// `caller_actor` so propose/comment/withdraw succeed while edit/accept/decline
/// remain refused.
fn resolve_peer_caller_for_pid(
    peer_pid: Option<i32>,
    shared: &ControlShared,
) -> super::practice::PeerCaller {
    use super::practice::PeerCaller;
    let Some(pid) = peer_pid else {
        return PeerCaller::Unknown("peer pid unavailable on control.sock".into());
    };
    let chain = match peer_ancestors_live(pid) {
        Ok(c) => c,
        Err(reason) => return PeerCaller::Unknown(reason),
    };
    let Some(share) = shared.ctx_share.as_ref() else {
        return PeerCaller::Unknown("control server has no local service context".into());
    };
    let qctx = share.quiet_ctx();
    let svc = match qctx.service() {
        Ok(s) => s,
        Err(e) => return PeerCaller::Unknown(format!("opening local service: {e:#}")),
    };
    match svc.caller_agent(&chain) {
        Ok((name, true)) if !name.trim().is_empty() => return PeerCaller::Agent(name),
        Ok(_) => {}
        Err(e) => return PeerCaller::Unknown(format!("caller_agent({pid}): {e:#}")),
    }

    let env = match read_peer_agent_env(pid) {
        Ok(env) => env,
        Err(reason) => return PeerCaller::Unknown(reason),
    };
    if let Some(name) = env.agent_name {
        return PeerCaller::Agent(name);
    }
    if let Some(label) = super::task_route::ai_session_label_from_env(
        env.ai_agent.as_deref(),
        env.claudecode.as_deref(),
    ) {
        return PeerCaller::AiSession(label);
    }
    PeerCaller::Person
}

fn handle_control_conn(
    conn_id: u64,
    sock: UnixStream,
    shared: Arc<ControlShared>,
    stop: Arc<AtomicBool>,
    stop_ctx: Context,
) {
    handle_control_conn_with_hook(conn_id, sock, shared, stop, stop_ctx, || {});
}

fn handle_control_conn_with_hook<F: FnMut()>(
    conn_id: u64,
    sock: UnixStream,
    shared: Arc<ControlShared>,
    stop: Arc<AtomicBool>,
    stop_ctx: Context,
    mut before_drain: F,
) {
    #[cfg(test)]
    let peer_caller = Arc::new(match shared.peer_caller_override.clone() {
        Some(caller) => ConnPeerCaller::fixed(caller),
        None => ConnPeerCaller::from_socket(&sock),
    });
    #[cfg(not(test))]
    let peer_caller = Arc::new(ConnPeerCaller::from_socket(&sock));
    let mut write_closed = match configure_control_sock(&sock) {
        Ok(writable) => !writable,
        Err(_) => return,
    };
    #[cfg(test)]
    if let Some(bytes) = shared.sock_sndbuf {
        // SAFETY: valid setsockopt on owned UnixStream fd for tests mimicking
        // smaller macOS AF_UNIX send buffers.
        unsafe {
            libc::setsockopt(
                sock.as_raw_fd(),
                libc::SOL_SOCKET,
                libc::SO_SNDBUF,
                (&raw const bytes).cast(),
                std::mem::size_of::<libc::c_int>() as libc::socklen_t,
            );
        }
    }
    let Ok((conn_wake_rd, conn_wake_wr)) = nonblocking_pipe() else {
        return;
    };
    let conn_wake_wr = Arc::new(conn_wake_wr);
    let (conn_ctx, conn_cancel) = Context::with_cancel(&stop_ctx);
    let wake_on_stop = Arc::clone(&conn_wake_wr);
    let _on_stop = stop_ctx.on_done(move || wake_fd(wake_on_stop.as_raw_fd()));

    let inbox = Arc::new(ConnInbox {
        mu: Mutex::new(ConnInboxState {
            rpc_replies: VecDeque::new(),
            events: VecDeque::new(),
            event_bytes: 0,
            slow_overflow: false,
            hosts_filter: None,
            own_host_subscribed: false,
            subscribed: false,
            closed: false,
            pending_spawns: 0,
        }),
        wake_wr: Arc::clone(&conn_wake_wr),
        max_event_bytes: shared.max_event_out_bytes,
    });

    let rpc_workers = Arc::new((Mutex::new(0usize), Condvar::new()));
    let mut owned_focus_clients: HashSet<String> = HashSet::new();
    let mut local_guard: Option<LocalEventGuard> = None;
    let mut remote_guard: Option<RemoteEventGuard> = None;

    let mut read_buf: Vec<u8> = Vec::with_capacity(512);
    let mut out_buf: VecDeque<OutFrame> = VecDeque::new();
    let mut out_bytes: usize = 0;
    let mut out_event_bytes: usize = 0;
    let mut read_eof = false;
    let mut close_after_flush = false;

    let push_out = |out_buf: &mut VecDeque<OutFrame>,
                    out_bytes: &mut usize,
                    out_event_bytes: &mut usize,
                    bytes: Arc<[u8]>,
                    is_event: bool|
     -> Result<(), (usize, &'static str)> {
        if is_event && out_event_bytes.saturating_add(bytes.len()) > shared.max_event_out_bytes {
            return Err((shared.max_event_out_bytes, "outbound event queue"));
        }
        if out_bytes.saturating_add(bytes.len()) > MAX_CONTROL_TOTAL_OUT_BYTES {
            return Err((MAX_CONTROL_TOTAL_OUT_BYTES, "outbound queue"));
        }
        *out_bytes += bytes.len();
        if is_event {
            *out_event_bytes += bytes.len();
        }
        out_buf.push_back(OutFrame {
            bytes,
            off: 0,
            is_event,
        });
        Ok(())
    };

    #[allow(clippy::too_many_arguments)]
    let flush_out_buf = |sock: &UnixStream,
                         out_buf: &mut VecDeque<OutFrame>,
                         out_bytes: &mut usize,
                         out_event_bytes: &mut usize,
                         write_closed: &mut bool,
                         local_guard: &mut Option<LocalEventGuard>,
                         remote_guard: &mut Option<RemoteEventGuard>,
                         inbox: &ConnInbox| {
        if *write_closed {
            return;
        }
        while let Some(front) = out_buf.front_mut() {
            match send_nosigpipe(sock, &front.bytes[front.off..]) {
                Ok(0) => {
                    *write_closed = true;
                    break;
                }
                Ok(n) => {
                    front.off += n;
                    *out_bytes = out_bytes.saturating_sub(n);
                    if front.is_event {
                        *out_event_bytes = out_event_bytes.saturating_sub(n);
                    }
                    if front.off >= front.bytes.len() {
                        out_buf.pop_front();
                    }
                }
                Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => break,
                Err(_) => {
                    *write_closed = true;
                    break;
                }
            }
        }
        if *write_closed {
            // Peer read side is gone (`EPIPE`/`ECONNRESET`): discard queued
            // outbound frames and stop event delivery, but do NOT exit `'conn`
            // yet while `!read_eof` so any remaining complete buffered request
            // lines are still read and executed for their side effects.
            out_buf.clear();
            *out_bytes = 0;
            *out_event_bytes = 0;
            *local_guard = None;
            *remote_guard = None;
            let mut st = inbox.mu.lock().unwrap_or_else(|e| e.into_inner());
            st.subscribed = false;
            st.events.clear();
            st.event_bytes = 0;
        }
    };

    #[allow(clippy::too_many_arguments)]
    let enter_slow_closing = |local_guard: &mut Option<LocalEventGuard>,
                              remote_guard: &mut Option<RemoteEventGuard>,
                              inbox: &ConnInbox,
                              conn_cancel: &CancelFn,
                              out_buf: &mut VecDeque<OutFrame>,
                              out_bytes: &mut usize,
                              out_event_bytes: &mut usize,
                              close_after_flush: &mut bool,
                              keep_non_event_replies: bool,
                              limit_bytes: usize,
                              what: &str| {
        *local_guard = None;
        *remote_guard = None;
        conn_cancel.cancel();
        {
            let mut st = inbox.mu.lock().unwrap_or_else(|e| e.into_inner());
            st.subscribed = false;
            st.slow_overflow = true;
            st.events.clear();
            st.event_bytes = 0;
            st.rpc_replies.clear();
        }
        prepare_slow_closing(
            out_buf,
            out_bytes,
            out_event_bytes,
            keep_non_event_replies,
            limit_bytes,
            what,
        );
        *close_after_flush = true;
        #[cfg(test)]
        shared.status.note_slow_closing();
    };

    'conn: loop {
        // 1. Drain the wake pipe BEFORE checking `stop` so a concurrent
        // `ControlServer::stop()` can never have its one-shot wake byte eaten
        // by `drain_fd` after `stop.load` returned false.
        before_drain();
        drain_fd(conn_wake_rd.as_raw_fd());
        if stop.load(Ordering::SeqCst) {
            break 'conn;
        }

        // Pre-flush `out_buf` before moving new `inbox` events into it so that
        // when `POLLOUT` wakes us with freed socket space, already-queued
        // bytes drain first and do not falsely trigger `max_event_out_bytes`.
        if !out_buf.is_empty() && !write_closed {
            flush_out_buf(
                &sock,
                &mut out_buf,
                &mut out_bytes,
                &mut out_event_bytes,
                &mut write_closed,
                &mut local_guard,
                &mut remote_guard,
                &inbox,
            );
        }

        if close_after_flush || write_closed {
            let mut st = inbox.mu.lock().unwrap_or_else(|e| e.into_inner());
            st.rpc_replies.clear();
            st.events.clear();
            st.event_bytes = 0;
        } else {
            let (rpc_replies, events, slow_overflow) = {
                let mut st = inbox.mu.lock().unwrap_or_else(|e| e.into_inner());
                let replies = std::mem::take(&mut st.rpc_replies);
                let evs = std::mem::take(&mut st.events);
                st.event_bytes = 0;
                (replies, evs, st.slow_overflow)
            };
            if slow_overflow {
                enter_slow_closing(
                    &mut local_guard,
                    &mut remote_guard,
                    &inbox,
                    &conn_cancel,
                    &mut out_buf,
                    &mut out_bytes,
                    &mut out_event_bytes,
                    &mut close_after_flush,
                    true,
                    shared.max_event_out_bytes,
                    "outbound event queue",
                );
            } else {
                for line in rpc_replies {
                    if let Err((limit, what)) = push_out(
                        &mut out_buf,
                        &mut out_bytes,
                        &mut out_event_bytes,
                        line,
                        false,
                    ) {
                        enter_slow_closing(
                            &mut local_guard,
                            &mut remote_guard,
                            &inbox,
                            &conn_cancel,
                            &mut out_buf,
                            &mut out_bytes,
                            &mut out_event_bytes,
                            &mut close_after_flush,
                            false,
                            limit,
                            what,
                        );
                        break;
                    }
                }
                if !close_after_flush {
                    for line in events {
                        if let Err((limit, what)) = push_out(
                            &mut out_buf,
                            &mut out_bytes,
                            &mut out_event_bytes,
                            line,
                            true,
                        ) {
                            enter_slow_closing(
                                &mut local_guard,
                                &mut remote_guard,
                                &inbox,
                                &conn_cancel,
                                &mut out_buf,
                                &mut out_bytes,
                                &mut out_event_bytes,
                                &mut close_after_flush,
                                what == "outbound event queue",
                                limit,
                                what,
                            );
                            break;
                        }
                    }
                }
            }
        }

        // 2. Non-blocking write flush of `out_buf`.
        if !out_buf.is_empty() && !write_closed {
            flush_out_buf(
                &sock,
                &mut out_buf,
                &mut out_bytes,
                &mut out_event_bytes,
                &mut write_closed,
                &mut local_guard,
                &mut remote_guard,
                &inbox,
            );
        }

        if close_after_flush && (out_buf.is_empty() || write_closed) {
            break 'conn;
        }

        // If client reached EOF on its write side, keep going while there are
        // queued replies, in-flight RPCs, pending replies in `inbox`, or an
        // active event stream whose peer read side is still open
        // (`shutdown(SHUT_WR)`).
        if read_eof
            && (out_buf.is_empty() || write_closed)
            && should_exit_on_read_eof(&rpc_workers, &inbox, &sock, write_closed)
        {
            break 'conn;
        }

        // Re-check inbox and `stop` right before parking in `poll(2)` /
        // `kqueue` so a wake racing `drain_fd` can never strand an event,
        // RPC reply, or shutdown signal.
        if stop.load(Ordering::SeqCst) {
            break 'conn;
        }
        if !close_after_flush && !write_closed {
            let st = inbox.mu.lock().unwrap_or_else(|e| e.into_inner());
            if st.slow_overflow || !st.rpc_replies.is_empty() || !st.events.is_empty() {
                continue 'conn;
            }
        }

        // 3. Park event-driven on `poll(2)` (or macOS `kqueue` for write-only
        // waits after read EOF / slow-closing so XNU's sticky half-close
        // `POLLHUP` never spins). Zero timers, zero sleeps.
        #[cfg(target_os = "macos")]
        if (read_eof || close_after_flush) && !out_buf.is_empty() && !write_closed {
            match wait_write_or_wake_macos(&sock, conn_wake_rd.as_raw_fd()) {
                Ok(true) => {
                    if close_after_flush {
                        break 'conn;
                    }
                    write_closed = true;
                    out_buf.clear();
                    out_bytes = 0;
                    out_event_bytes = 0;
                    local_guard = None;
                    remote_guard = None;
                    let mut st = inbox.mu.lock().unwrap_or_else(|e| e.into_inner());
                    st.subscribed = false;
                    st.events.clear();
                    st.event_bytes = 0;
                    continue 'conn;
                }
                Ok(false) => continue 'conn,
                Err(e) if e.kind() == io::ErrorKind::Interrupted => continue 'conn,
                Err(_) => break 'conn,
            }
        }

        let mut sock_events: libc::c_short = 0;
        if !read_eof && !close_after_flush {
            sock_events |= libc::POLLIN;
        }
        if !out_buf.is_empty() && !write_closed {
            sock_events |= libc::POLLOUT;
        }
        #[cfg(target_os = "macos")]
        let sock_fd = if (read_eof || close_after_flush) && (out_buf.is_empty() || write_closed) {
            -1
        } else {
            sock.as_raw_fd()
        };
        #[cfg(not(target_os = "macos"))]
        let sock_fd = if read_eof && write_closed {
            -1
        } else {
            sock.as_raw_fd()
        };

        let mut fds = [
            libc::pollfd {
                fd: sock_fd,
                events: sock_events,
                revents: 0,
            },
            libc::pollfd {
                fd: conn_wake_rd.as_raw_fd(),
                events: libc::POLLIN,
                revents: 0,
            },
        ];
        // SAFETY: valid 2-element pollfd array on owned open fds (or -1 when socket wait is unneeded).
        let rc = unsafe { libc::poll(fds.as_mut_ptr(), fds.len() as libc::nfds_t, -1) };
        if rc < 0 {
            if io::Error::last_os_error().kind() == io::ErrorKind::Interrupted {
                continue 'conn;
            }
            break 'conn;
        }
        if stop.load(Ordering::SeqCst) {
            break 'conn;
        }
        if (fds[0].revents & libc::POLLNVAL) != 0 {
            break 'conn;
        }
        // Never set `read_eof` from POLLHUP or break on POLLERR while unread
        // request bytes may still sit in the socket buffer: on macOS
        // `shutdown(SHUT_WR)` raises POLLHUP alongside unread POLLIN bytes,
        // and on both platforms a full `close()` may raise POLLHUP/POLLERR
        // while complete request lines remain buffered in the kernel. Only
        // treat POLLHUP/POLLERR as write-side close once we are done reading.
        if (read_eof || close_after_flush)
            && ((fds[0].revents & libc::POLLERR) != 0
                || ((fds[0].revents & libc::POLLHUP) != 0 && is_peer_write_closed(&sock)))
        {
            if close_after_flush {
                break 'conn;
            }
            write_closed = true;
            out_buf.clear();
            out_bytes = 0;
            out_event_bytes = 0;
            local_guard = None;
            remote_guard = None;
            let mut st = inbox.mu.lock().unwrap_or_else(|e| e.into_inner());
            st.subscribed = false;
            st.events.clear();
            st.event_bytes = 0;
            continue 'conn;
        }

        // 4. Read incoming NDJSON request lines non-blockingly on POLLIN,
        // POLLHUP, or POLLERR, bounded per outer iteration so a flood cannot
        // hold off stop. `read_eof` is set strictly when `recv` returns 0 (or
        // a terminal recv error after buffered bytes drain).
        if !read_eof
            && !close_after_flush
            && (fds[0].revents & (libc::POLLIN | libc::POLLHUP | libc::POLLERR)) != 0
        {
            let mut tmp = [0u8; 4096];
            let mut bytes_this_iter = 0usize;
            let recv_cap = shared.recv_bytes_per_iter();
            loop {
                if stop.load(Ordering::SeqCst) {
                    break 'conn;
                }
                if bytes_this_iter >= recv_cap {
                    break;
                }
                let want = tmp.len().min(recv_cap - bytes_this_iter);
                // SAFETY: non-blocking recv on owned socket fd into stack buffer.
                let n = unsafe {
                    libc::recv(
                        sock.as_raw_fd(),
                        tmp.as_mut_ptr().cast(),
                        want,
                        libc::MSG_DONTWAIT,
                    )
                };
                if n > 0 {
                    bytes_this_iter += n as usize;
                    read_buf.extend_from_slice(&tmp[..n as usize]);
                    loop {
                        if stop.load(Ordering::SeqCst) {
                            break 'conn;
                        }
                        let Some(pos) = read_buf.iter().position(|&b| b == b'\n') else {
                            if read_buf.len() > MAX_CONTROL_REQ_LINE {
                                let line = encode_response_line(&ControlResponse {
                                    id: 0,
                                    ok: false,
                                    error: format!(
                                        "request line exceeds {MAX_CONTROL_REQ_LINE} bytes"
                                    ),
                                    ..Default::default()
                                });
                                local_guard = None;
                                remote_guard = None;
                                inbox
                                    .mu
                                    .lock()
                                    .unwrap_or_else(|e| e.into_inner())
                                    .subscribed = false;
                                if !write_closed {
                                    let _ = push_out(
                                        &mut out_buf,
                                        &mut out_bytes,
                                        &mut out_event_bytes,
                                        Arc::from(line),
                                        false,
                                    );
                                }
                                close_after_flush = true;
                                read_buf.clear();
                            }
                            break;
                        };
                        let mut req_line: Vec<u8> = read_buf.drain(..=pos).collect();
                        req_line.pop(); // strip '\n'
                        if req_line.last() == Some(&b'\r') {
                            req_line.pop();
                        }
                        if req_line.len() > MAX_CONTROL_REQ_LINE {
                            let line = encode_response_line(&ControlResponse {
                                id: 0,
                                ok: false,
                                error: format!("request line exceeds {MAX_CONTROL_REQ_LINE} bytes"),
                                ..Default::default()
                            });
                            local_guard = None;
                            remote_guard = None;
                            inbox
                                .mu
                                .lock()
                                .unwrap_or_else(|e| e.into_inner())
                                .subscribed = false;
                            if !write_closed {
                                let _ = push_out(
                                    &mut out_buf,
                                    &mut out_bytes,
                                    &mut out_event_bytes,
                                    Arc::from(line),
                                    false,
                                );
                            }
                            close_after_flush = true;
                            break;
                        }
                        if req_line.is_empty() {
                            continue;
                        }
                        let mut produced: Vec<(Vec<u8>, bool)> = Vec::new();
                        let mut should_drop_unsent_events = false;
                        dispatch_control_line(
                            conn_id,
                            &req_line,
                            &shared,
                            &peer_caller,
                            &conn_ctx,
                            &inbox,
                            &rpc_workers,
                            &mut owned_focus_clients,
                            &mut local_guard,
                            &mut remote_guard,
                            &mut should_drop_unsent_events,
                            &mut produced,
                        );
                        if should_drop_unsent_events {
                            drop_unsent_events(&mut out_buf, &mut out_bytes, &mut out_event_bytes);
                        }
                        if !write_closed {
                            for (bytes, is_event) in produced {
                                if let Err((limit, what)) = push_out(
                                    &mut out_buf,
                                    &mut out_bytes,
                                    &mut out_event_bytes,
                                    Arc::from(bytes),
                                    is_event,
                                ) {
                                    enter_slow_closing(
                                        &mut local_guard,
                                        &mut remote_guard,
                                        &inbox,
                                        &conn_cancel,
                                        &mut out_buf,
                                        &mut out_bytes,
                                        &mut out_event_bytes,
                                        &mut close_after_flush,
                                        what == "outbound event queue",
                                        limit,
                                        what,
                                    );
                                    break;
                                }
                            }
                        }
                        if close_after_flush {
                            break;
                        }
                    }
                    if close_after_flush {
                        break;
                    }
                } else if n == 0 {
                    read_eof = true;
                    break;
                } else {
                    let err = io::Error::last_os_error();
                    if err.kind() == io::ErrorKind::Interrupted {
                        continue;
                    }
                    if err.kind() == io::ErrorKind::WouldBlock {
                        break;
                    }
                    read_eof = true;
                    write_closed = true;
                    out_buf.clear();
                    out_bytes = 0;
                    out_event_bytes = 0;
                    break;
                }
            }
        }
    }

    // Teardown: cancel in-flight RPCs, mark inbox closed so late off-slot spawn
    // replies drop cleanly, drop event subscriptions & socket, immediately
    // auto-clear owned focus records, then join any canceled RPC worker threads
    // before releasing the connection slot.
    conn_cancel.cancel();
    {
        let mut st = inbox.mu.lock().unwrap_or_else(|e| e.into_inner());
        st.closed = true;
        st.rpc_replies.clear();
        st.events.clear();
        st.event_bytes = 0;
    }
    drop(local_guard);
    drop(remote_guard);
    if close_after_flush {
        drain_unread_nonblocking(&sock);
    }
    drop(sock);
    shared
        .focus
        .clear_owned_on_disconnect(conn_id, &owned_focus_clients);
    let (lock, cvar) = &*rpc_workers;
    let mut active = lock.lock().unwrap_or_else(|e| e.into_inner());
    while *active > 0 {
        active = cvar.wait(active).unwrap_or_else(|e| e.into_inner());
    }
}

#[allow(clippy::too_many_arguments)]
fn dispatch_control_line(
    conn_id: u64,
    line: &[u8],
    shared: &Arc<ControlShared>,
    peer_caller: &Arc<ConnPeerCaller>,
    conn_ctx: &Context,
    inbox: &Arc<ConnInbox>,
    rpc_workers: &Arc<(Mutex<usize>, Condvar)>,
    owned_focus_clients: &mut HashSet<String>,
    local_guard: &mut Option<LocalEventGuard>,
    remote_guard: &mut Option<RemoteEventGuard>,
    drop_unsent_events_flag: &mut bool,
    out: &mut Vec<(Vec<u8>, bool)>,
) {
    let req: ControlRequest = match serde_json::from_slice(line) {
        Ok(r) => r,
        Err(e) => {
            out.push((
                encode_response_line(&ControlResponse {
                    id: 0,
                    ok: false,
                    error: sanitize_terminal(&format!("invalid control.sock request: {e}")),
                    ..Default::default()
                }),
                false,
            ));
            return;
        }
    };

    match req.op {
        ControlOp::Hello { client: _ } => {
            let (bus_instance, host_ver) = shared.host_ver.snapshot();
            let hello = ControlHelloData {
                local_host: shared.own_host.clone(),
                bus_instance: bus_instance.clone(),
                host_ver,
                stream_socket: shared.stream_socket.clone(),
                capabilities: CONTROL_CAPABILITIES
                    .iter()
                    .map(|s| (*s).to_string())
                    .collect(),
            };
            let data = serde_json::value::to_raw_value(&hello).ok();
            out.push((
                encode_response_line(&ControlResponse {
                    id: req.id,
                    ok: true,
                    bus_instance,
                    host_ver,
                    error: String::new(),
                    data,
                }),
                false,
            ));
        }

        ControlOp::Rpc {
            target,
            rpc,
            payload,
        } => {
            if rpc == OP_STREAM {
                out.push((
                    encode_response_line(&ControlResponse {
                        id: req.id,
                        ok: false,
                        error:
                            "RPC op \"stream\" is not served over control.sock (use stream.sock)"
                                .to_string(),
                        ..Default::default()
                    }),
                    false,
                ));
                return;
            }
            if rpc == OP_SPAWN {
                dispatch_control_spawn(
                    req.id,
                    &target,
                    payload.as_ref(),
                    shared,
                    peer_caller,
                    inbox,
                    out,
                );
                return;
            }
            if rpc.is_empty() {
                out.push((
                    encode_response_line(&ControlResponse {
                        id: req.id,
                        ok: false,
                        error: "missing RPC op name".to_string(),
                        ..Default::default()
                    }),
                    false,
                ));
                return;
            }
            {
                let mut n = rpc_workers.0.lock().unwrap_or_else(|e| e.into_inner());
                if *n >= MAX_CONTROL_RPC_IN_FLIGHT_PER_CONN {
                    out.push((
                        encode_response_line(&ControlResponse {
                            id: req.id,
                            ok: false,
                            error: format!(
                                "busy: {MAX_CONTROL_RPC_IN_FLIGHT_PER_CONN} RPC requests already in flight on this connection"
                            ),
                            ..Default::default()
                        }),
                        false,
                    ));
                    return;
                }
                *n += 1;
            }
            #[cfg(test)]
            shared
                .status
                .rpc_workers_active
                .fetch_add(1, Ordering::AcqRel);
            let shared_cl = Arc::clone(shared);
            let peer_cl = Arc::clone(peer_caller);
            let ctx_cl = conn_ctx.clone();
            let inbox_cl = Arc::clone(inbox);
            let workers_cl = Arc::clone(rpc_workers);
            let req_id = req.id;
            if std::thread::Builder::new()
                .name("bus-control-rpc".into())
                .spawn(move || {
                    struct RpcWorkerGuard {
                        workers: Arc<(Mutex<usize>, Condvar)>,
                        wake_wr: Arc<OwnedFd>,
                        #[cfg(test)]
                        global_active: Arc<AtomicUsize>,
                    }
                    impl Drop for RpcWorkerGuard {
                        fn drop(&mut self) {
                            #[cfg(test)]
                            self.global_active.fetch_sub(1, Ordering::AcqRel);
                            let (lock, cv) = &*self.workers;
                            let mut n = lock.lock().unwrap_or_else(|e| e.into_inner());
                            *n = n.saturating_sub(1);
                            if *n == 0 {
                                cv.notify_all();
                                drop(n);
                                wake_fd(self.wake_wr.as_raw_fd());
                            }
                        }
                    }
                    let _guard = RpcWorkerGuard {
                        workers: workers_cl,
                        wake_wr: Arc::clone(&inbox_cl.wake_wr),
                        #[cfg(test)]
                        global_active: Arc::clone(&shared_cl.status.rpc_workers_active),
                    };
                    let resp = execute_control_rpc(
                        req_id,
                        &shared_cl,
                        &peer_cl,
                        &ctx_cl,
                        &target,
                        &rpc,
                        payload.as_ref(),
                    );
                    inbox_cl.push_rpc_reply(encode_response_line(&resp));
                })
                .is_err()
            {
                #[cfg(test)]
                shared
                    .status
                    .rpc_workers_active
                    .fetch_sub(1, Ordering::AcqRel);
                let (lock, cv) = &**rpc_workers;
                let mut n = lock.lock().unwrap_or_else(|e| e.into_inner());
                *n = n.saturating_sub(1);
                if *n == 0 {
                    cv.notify_all();
                }
                out.push((
                    encode_response_line(&ControlResponse {
                        id: req_id,
                        ok: false,
                        error: "failed to spawn control RPC worker".to_string(),
                        ..Default::default()
                    }),
                    false,
                ));
            }
        }

        ControlOp::EventsSubscribe { hosts } => {
            let mut canonical_hosts = HashSet::new();
            for h in &hosts {
                if let Err(e) = validate_host(h) {
                    out.push((
                        encode_response_line(&ControlResponse {
                            id: req.id,
                            ok: false,
                            error: sanitize_terminal(&format!("{e:#}")),
                            ..Default::default()
                        }),
                        false,
                    ));
                    return;
                }
                canonical_hosts.insert(canonical_host(&shared.bus_dir, &shared.own_host, h));
            }
            let hosts_filter = if canonical_hosts.is_empty() {
                None
            } else {
                Some(canonical_hosts)
            };
            let own_host_subscribed = match &hosts_filter {
                None => true,
                Some(set) => set.iter().any(|h| h.eq_ignore_ascii_case(&shared.own_host)),
            };

            // Update filter and register listeners BEFORE taking `host_ver.snapshot()`
            // so no own-host event after the reply's `host_ver` can be missed.
            // Never reset `slow_overflow`: once overflow has latched on this
            // connection, the main loop transitions to slow-subscriber close.
            {
                let mut st = inbox.mu.lock().unwrap_or_else(|e| e.into_inner());
                if st.slow_overflow {
                    return;
                }
                st.hosts_filter = hosts_filter.clone();
                st.own_host_subscribed = own_host_subscribed;
                st.subscribed = true;
            }
            if own_host_subscribed {
                if local_guard.is_none() {
                    let inbox_cl = Arc::clone(inbox);
                    *local_guard =
                        Some(shared.local_hub.register(Arc::new(move |line: &Arc<[u8]>| {
                            let subscribed = {
                                let st = inbox_cl.mu.lock().unwrap_or_else(|e| e.into_inner());
                                st.subscribed && !st.slow_overflow && st.own_host_subscribed
                            };
                            if !subscribed {
                                return;
                            }
                            inbox_cl.push_event_line(Arc::clone(line));
                        })));
                }
            } else {
                *local_guard = None;
            }
            if remote_guard.is_none() {
                let inbox_cl = Arc::clone(inbox);
                *remote_guard = Some(shared.remote_hub.register(Arc::new(
                    move |host: Option<&str>, line: &Arc<[u8]>| {
                        let wants = {
                            let st = inbox_cl.mu.lock().unwrap_or_else(|e| e.into_inner());
                            st.subscribed && !st.slow_overflow && st.matches_host(host)
                        };
                        if !wants {
                            return;
                        }
                        inbox_cl.push_event_line(Arc::clone(line));
                    },
                )));
            }

            let (bus_instance, host_ver) = shared.host_ver.snapshot();
            out.push((
                encode_response_line(&ControlResponse {
                    id: req.id,
                    ok: true,
                    bus_instance,
                    host_ver,
                    error: String::new(),
                    data: None,
                }),
                false,
            ));

            // Push initial `connected(start)` and current `alive` snapshot for
            // matching hosts right after the OK reply.
            let now = agent_bus::time_now();
            if let Some(line) = encode_event_line(&ControlEvent {
                ev: CONTROL_EV_BUS.to_string(),
                bus_instance: String::new(),
                host_ver: 0,
                event: KindedEvent::Connected {
                    reason: CONNECTED_START.to_string(),
                    at: now,
                },
            }) {
                out.push((line, true));
            }
            for host in shared.remote_hub.alive_hosts_snapshot() {
                let matches = match &hosts_filter {
                    None => true,
                    Some(set) => set.iter().any(|w| w.eq_ignore_ascii_case(&host)),
                };
                if matches
                    && let Some(line) = encode_event_line(&ControlEvent {
                        ev: CONTROL_EV_BUS.to_string(),
                        bus_instance: String::new(),
                        host_ver: 0,
                        event: KindedEvent::Alive {
                            host,
                            up: true,
                            at: now,
                        },
                    })
                {
                    out.push((line, true));
                }
            }
        }

        ControlOp::EventsUnsubscribe => {
            // Drop event subscriptions and clear queued unsent events while
            // keeping the connection open and `owned_focus_clients` intact.
            // Never reset `slow_overflow`: once overflow has latched on this
            // connection, the main loop transitions to slow-subscriber close.
            {
                let mut st = inbox.mu.lock().unwrap_or_else(|e| e.into_inner());
                if st.slow_overflow {
                    return;
                }
                st.subscribed = false;
                st.hosts_filter = None;
                st.own_host_subscribed = false;
                st.events.clear();
                st.event_bytes = 0;
            }
            *local_guard = None;
            *remote_guard = None;
            *drop_unsent_events_flag = true;
            let (bus_instance, host_ver) = shared.host_ver.snapshot();
            out.push((
                encode_response_line(&ControlResponse {
                    id: req.id,
                    ok: true,
                    bus_instance,
                    host_ver,
                    error: String::new(),
                    data: None,
                }),
                false,
            ));
        }

        ControlOp::FocusSet {
            client,
            target_host,
            ns,
            terminal,
            session,
            agent,
            for_bot,
        } => {
            let res = shared.focus.set(
                conn_id,
                FocusSetParams {
                    client: client.clone(),
                    target_host,
                    ns,
                    terminal,
                    session,
                    agent,
                    for_bot,
                },
            );
            let (bus_instance, host_ver) = shared.host_ver.snapshot();
            match res {
                Ok(rec) => {
                    owned_focus_clients.insert(rec.client.clone());
                    let data = serde_json::value::to_raw_value(&rec).ok();
                    out.push((
                        encode_response_line(&ControlResponse {
                            id: req.id,
                            ok: true,
                            bus_instance,
                            host_ver,
                            error: String::new(),
                            data,
                        }),
                        false,
                    ));
                }
                Err(e) => {
                    out.push((
                        encode_response_line(&ControlResponse {
                            id: req.id,
                            ok: false,
                            bus_instance,
                            host_ver,
                            error: sanitize_terminal(&format!("{e:#}")),
                            data: None,
                        }),
                        false,
                    ));
                }
            }
        }

        ControlOp::FocusClear { client } => {
            let res = shared.focus.clear(&client);
            let (bus_instance, host_ver) = shared.host_ver.snapshot();
            match res {
                Ok(rec) => {
                    owned_focus_clients.remove(&rec.client);
                    let data = serde_json::value::to_raw_value(&rec).ok();
                    out.push((
                        encode_response_line(&ControlResponse {
                            id: req.id,
                            ok: true,
                            bus_instance,
                            host_ver,
                            error: String::new(),
                            data,
                        }),
                        false,
                    ));
                }
                Err(e) => {
                    out.push((
                        encode_response_line(&ControlResponse {
                            id: req.id,
                            ok: false,
                            bus_instance,
                            host_ver,
                            error: sanitize_terminal(&format!("{e:#}")),
                            data: None,
                        }),
                        false,
                    ));
                }
            }
        }
    }
}

/// Off-slot handler for `control.sock` `OP_SPAWN`.
///
/// The connection poll thread performs only a pure in-memory worker-budget
/// check (zero I/O, zero termd/store/file reads) and never takes a connection
/// `rpc_workers` slot or an `RpcServer` `LocalSlotGuard`. The dedicated
/// `bus-control-spawn` worker runs under `shared.stop_ctx` (not `conn_ctx`),
/// enforces the person-only gate FIRST (before envelope `all`/`tasks` guards,
/// decode, validation, `canonical_host`, and `SpawnTracker` reservation), sets
/// a fallback reply before encoding, leaves remote-target envelope stamps empty,
/// and drops its tracker worker guard strictly LAST after releasing
/// `Arc<ControlShared>`.
fn dispatch_control_spawn(
    req_id: u64,
    target: &str,
    payload: Option<&serde_json::Value>,
    shared: &Arc<ControlShared>,
    peer_caller: &Arc<ConnPeerCaller>,
    inbox: &Arc<ConnInbox>,
    out: &mut Vec<(Vec<u8>, bool)>,
) {
    let worker_guard = match shared.spawn_tracker.try_enter_worker() {
        Ok(g) => g,
        Err(SpawnWorkerEnterError::Stopping) => {
            let (bus_instance, host_ver) = shared.host_ver.snapshot();
            out.push((
                encode_response_line(&ControlResponse {
                    id: req_id,
                    ok: false,
                    bus_instance,
                    host_ver,
                    error: "control server is shutting down".to_string(),
                    data: None,
                }),
                false,
            ));
            return;
        }
        Err(SpawnWorkerEnterError::Busy) => {
            let (bus_instance, host_ver) = shared.host_ver.snapshot();
            out.push((
                encode_response_line(&ControlResponse {
                    id: req_id,
                    ok: false,
                    bus_instance,
                    host_ver,
                    error: format!("busy: {MAX_SPAWN_WORKERS} spawn workers already active"),
                    data: None,
                }),
                false,
            ));
            return;
        }
    };

    inbox.begin_spawn();
    let shared_cl = Arc::clone(shared);
    let peer_cl = Arc::clone(peer_caller);
    let inbox_cl = Arc::clone(inbox);
    let target_owned = target.to_string();
    let payload_owned = payload.cloned();
    // Pre-encode fallback error reply so even a panic during response encoding
    // still answers `req_id` cleanly (F-L6).
    let fallback_reply = encode_response_line(&ControlResponse {
        id: req_id,
        ok: false,
        bus_instance: String::new(),
        host_ver: 0,
        error: "internal error during spawn".to_string(),
        data: None,
    });

    let spawn_res = std::thread::Builder::new()
        .name("bus-control-spawn".into())
        .spawn(move || {
            // Declared FIRST so it drops VERY LAST — strictly after `shared_cl`,
            // `peer_cl`, `inbox_cl`, and any `SpawnSlotGuard` have been dropped
            // (F-L7: when `stop()` returns, no worker still holds `ControlShared`).
            let _worker_guard = worker_guard;
            {
                struct SpawnReplyGuard {
                    inbox: Arc<ConnInbox>,
                    reply: Option<Vec<u8>>,
                }
                impl Drop for SpawnReplyGuard {
                    fn drop(&mut self) {
                        self.inbox.finish_spawn(self.reply.take());
                    }
                }
                let shared_cl = shared_cl;
                let peer_cl = peer_cl;
                let mut reply_guard = SpawnReplyGuard {
                    inbox: inbox_cl,
                    reply: Some(fallback_reply),
                };
                if let Ok(encoded) = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    run_control_spawn_pipeline(
                        req_id,
                        &shared_cl,
                        &peer_cl,
                        &target_owned,
                        payload_owned.as_ref(),
                    )
                })) {
                    reply_guard.reply = Some(encoded);
                }
            }
        });

    if spawn_res.is_err() {
        inbox.finish_spawn(None);
        let (bus_instance, host_ver) = shared.host_ver.snapshot();
        out.push((
            encode_response_line(&ControlResponse {
                id: req_id,
                ok: false,
                bus_instance,
                host_ver,
                error: "failed to spawn control spawn worker".to_string(),
                data: None,
            }),
            false,
        ));
    }
}

fn run_control_spawn_pipeline(
    req_id: u64,
    shared: &ControlShared,
    peer_caller: &ConnPeerCaller,
    target: &str,
    payload: Option<&serde_json::Value>,
) -> Vec<u8> {
    let err_line = |is_local: bool, msg: String| {
        let (bus_instance, host_ver) = if is_local {
            shared.host_ver.snapshot()
        } else {
            (String::new(), 0)
        };
        encode_response_line(&ControlResponse {
            id: req_id,
            ok: false,
            bus_instance,
            host_ver,
            error: sanitize_terminal(&msg),
            data: None,
        })
    };

    // 1. Person-only gate FIRST (off the connection thread), before envelope
    //    `all`/`tasks` guards, payload decode, validation, or `canonical_host`.
    match peer_caller.resolve(shared) {
        super::practice::PeerCaller::Person => {}
        super::practice::PeerCaller::Agent(name) => {
            return err_line(
                true,
                format!("spawn over control.sock is person-only (caller is agent {name:?})"),
            );
        }
        super::practice::PeerCaller::AiSession(label) => {
            return err_line(
                true,
                format!("spawn over control.sock is person-only (caller is {label})"),
            );
        }
        super::practice::PeerCaller::Unknown(why) => {
            return err_line(
                true,
                format!(
                    "spawn over control.sock is person-only (caller identity unverified: {why})"
                ),
            );
        }
    }

    // 2. Envelope routing guards.
    if target.eq_ignore_ascii_case("all") {
        return err_line(
            true,
            format!("target \"all\" only allows read ops; \"{OP_SPAWN}\" is not allowed"),
        );
    }
    if target.eq_ignore_ascii_case("tasks") {
        return err_line(
            true,
            format!("target \"tasks\" only allows RPC op \"{OP_TASKS}\""),
        );
    }

    // 3. Decode & validate `SpawnRequest` using the single canonical validator.
    let spawn_req: SpawnRequest = match payload {
        Some(v) => match serde_json::from_value(v.clone()) {
            Ok(r) => r,
            Err(e) => return err_line(true, format!("malformed {OP_SPAWN} request: {e}")),
        },
        None => return err_line(true, format!("missing {OP_SPAWN} payload")),
    };
    if let Err(e) = agent_wire::validate_spawn(&spawn_req) {
        return err_line(true, e);
    }

    // 4. Resolve canonical target host off the connection thread.
    let env_host = if target.is_empty() {
        None
    } else {
        if let Err(e) = validate_host(target) {
            return err_line(true, format!("{e:#}"));
        }
        Some(canonical_host(&shared.bus_dir, &shared.own_host, target))
    };
    let req_host = spawn_req
        .host
        .as_deref()
        .filter(|h| !h.is_empty())
        .map(|h| canonical_host(&shared.bus_dir, &shared.own_host, h));
    if let (Some(eh), Some(rh)) = (&env_host, &req_host)
        && !eh.eq_ignore_ascii_case(rh)
    {
        return err_line(
            true,
            format!("spawn target host mismatch: envelope says {eh:?} but payload says {rh:?}"),
        );
    }
    let target_host = req_host
        .or(env_host)
        .unwrap_or_else(|| shared.own_host.clone());
    let is_local = target_host.eq_ignore_ascii_case(&shared.own_host);

    // 5. Reserve `(target_host, name)` and a bus-wide spawn slot (immediate error).
    let slot_guard = match shared
        .spawn_tracker
        .try_reserve(&target_host, &spawn_req.name)
    {
        Ok(g) => g,
        Err(SpawnReserveError::Stopping) => {
            return err_line(is_local, "control server is shutting down".to_string());
        }
        Err(SpawnReserveError::Duplicate(existing)) => {
            let msg = if existing == spawn_req.name {
                format!(
                    "spawn already in progress for {} on {target_host}",
                    spawn_req.name
                )
            } else {
                format!(
                    "spawn already in progress for {existing} on {target_host} (name {:?} differs only by case)",
                    spawn_req.name
                )
            };
            return err_line(is_local, msg);
        }
        Err(SpawnReserveError::Busy) => {
            return err_line(
                is_local,
                format!("busy: {MAX_IN_FLIGHT_SPAWNS} spawns already in flight"),
            );
        }
    };

    // 6. Execute spawn, then drop `slot_guard` BEFORE returning the reply so the
    //    `(host, name)` key and slot are already free when the client receives it.
    let outcome = execute_control_spawn_worker(shared, &target_host, &spawn_req);
    drop(slot_guard);

    // Remote-target replies leave `(bus_instance, host_ver)` empty, matching
    // `dispatch_remote_response` so local and remote versions are never conflated.
    let (bus_instance, host_ver) = if is_local {
        shared.host_ver.snapshot()
    } else {
        (String::new(), 0)
    };
    let resp = match outcome {
        Ok(data) => match serde_json::value::to_raw_value(&data) {
            Ok(raw) => ControlResponse {
                id: req_id,
                ok: true,
                bus_instance,
                host_ver,
                error: String::new(),
                data: Some(raw),
            },
            Err(e) => ControlResponse {
                id: req_id,
                ok: false,
                bus_instance,
                host_ver,
                error: sanitize_terminal(&format!("encoding {OP_SPAWN} reply: {e}")),
                data: None,
            },
        },
        Err(err) => ControlResponse {
            id: req_id,
            ok: false,
            bus_instance,
            host_ver,
            error: sanitize_terminal(&err),
            data: None,
        },
    };
    encode_response_line(&resp)
}

fn execute_control_spawn_worker(
    shared: &ControlShared,
    target_host: &str,
    req: &SpawnRequest,
) -> Result<SpawnResponse, String> {
    #[cfg(test)]
    if let Some(hook) = &shared.spawn_hook {
        return hook(&shared.stop_ctx, req, target_host);
    }

    let qctx = if let Some(share) = &shared.ctx_share {
        share.quiet_ctx()
    } else if let Some(svc) = &shared.focus.service {
        super::root::Ctx::quiet_from_service(Arc::clone(svc))
    } else {
        return Err("control server has no local service context for spawn".to_string());
    };
    super::spawn::exec_control_spawn(
        &qctx,
        &shared.stop_ctx,
        &shared.nc,
        &shared.own_host,
        shared.serves_tasks,
        target_host,
        req,
    )
    .map_err(|e| format!("{e:#}"))
}

fn execute_control_rpc(
    id: u64,
    shared: &ControlShared,
    peer_caller: &ConnPeerCaller,
    ctx: &Context,
    target: &str,
    rpc: &str,
    payload: Option<&serde_json::Value>,
) -> ControlResponse {
    let payload_bytes = match payload {
        Some(v) => match serde_json::to_vec(v) {
            Ok(b) => b,
            Err(e) => {
                return ControlResponse {
                    id,
                    ok: false,
                    error: sanitize_terminal(&format!("encoding {rpc} payload: {e}")),
                    ..Default::default()
                };
            }
        },
        None => Vec::new(),
    };

    if LOCAL_ONLY_OPS.contains(&rpc) {
        if !target.is_empty() {
            if target == "all" || target == "tasks" {
                return ControlResponse {
                    id,
                    ok: false,
                    error: format!(
                        "RPC op {} is local-only; refusing target {}",
                        quote(rpc),
                        quote(target)
                    ),
                    ..Default::default()
                };
            }
            if let Err(e) = validate_host(target) {
                return ControlResponse {
                    id,
                    ok: false,
                    error: sanitize_terminal(&format!("{e:#}")),
                    ..Default::default()
                };
            }
            let host = canonical_host(&shared.bus_dir, &shared.own_host, target);
            if !host.eq_ignore_ascii_case(&shared.own_host) {
                return ControlResponse {
                    id,
                    ok: false,
                    error: format!(
                        "RPC op {} is local-only; refusing remote target {}",
                        quote(rpc),
                        quote(&host)
                    ),
                    ..Default::default()
                };
            }
        }
        return dispatch_local_only_response(id, shared, peer_caller, ctx, rpc, &payload_bytes);
    }

    if target.is_empty() {
        return dispatch_local_response(id, shared, peer_caller, ctx, rpc, &payload_bytes);
    }

    if target == "tasks" {
        if rpc != OP_TASKS {
            return ControlResponse {
                id,
                ok: false,
                error: format!(
                    "target \"tasks\" only allows RPC op \"{OP_TASKS}\"; refusing {}",
                    quote(rpc)
                ),
                ..Default::default()
            };
        }
        let store_host = match resolve_tasks_target(shared, ctx, payload) {
            Ok(h) => h,
            Err(e) => {
                return ControlResponse {
                    id,
                    ok: false,
                    error: sanitize_terminal(&format!("{e:#}")),
                    ..Default::default()
                };
            }
        };
        if store_host.eq_ignore_ascii_case(&shared.own_host) {
            return dispatch_local_response(id, shared, peer_caller, ctx, rpc, &payload_bytes);
        }
        return dispatch_remote_response(id, shared, ctx, &store_host, rpc, &payload_bytes);
    }

    if target == "all" {
        if !CONTROL_ALL_TARGET_OPS.contains(&rpc) {
            return ControlResponse {
                id,
                ok: false,
                error: format!(
                    "target \"all\" only allows read ops ({}); refusing {}",
                    CONTROL_ALL_TARGET_OPS.join(", "),
                    quote(rpc)
                ),
                ..Default::default()
            };
        }
        return dispatch_all_response(id, shared, peer_caller, ctx, rpc, &payload_bytes);
    }

    if let Err(e) = validate_host(target) {
        return ControlResponse {
            id,
            ok: false,
            error: sanitize_terminal(&format!("{e:#}")),
            ..Default::default()
        };
    }
    let host = canonical_host(&shared.bus_dir, &shared.own_host, target);
    if host.eq_ignore_ascii_case(&shared.own_host) {
        dispatch_local_response(id, shared, peer_caller, ctx, rpc, &payload_bytes)
    } else {
        dispatch_remote_response(id, shared, ctx, &host, rpc, &payload_bytes)
    }
}

/// Bytes reserved for the `ControlResponse` JSON envelope + trailing newline
/// when checking a `view` payload against [`MAX_CONTROL_RESP_LINE`].
const VIEW_ENVELOPE_RESERVE: usize = 512;

fn check_view_reply_limit(raw_len: usize, limit: usize) -> Result<(), String> {
    if raw_len.saturating_add(VIEW_ENVELOPE_RESERVE) > limit {
        return Err(format!(
            "view reply ({raw_len} bytes) exceeds control.sock {limit} byte limit; narrow `only`, `sessions`, or `history`"
        ));
    }
    Ok(())
}

fn dispatch_local_only_response(
    id: u64,
    shared: &ControlShared,
    peer_caller: &ConnPeerCaller,
    ctx: &Context,
    rpc: &str,
    payload_bytes: &[u8],
) -> ControlResponse {
    let (bus_instance, host_ver) = shared.host_ver.snapshot();
    if let Some(err) = ctx.err() {
        return ControlResponse {
            id,
            ok: false,
            bus_instance,
            host_ver,
            error: sanitize_terminal(&err.to_string()),
            data: None,
        };
    }
    if rpc == OP_OUTBOX_APPENDED {
        if let Some(kick) = shared.outbox_kick.get() {
            kick();
        }
        return ControlResponse {
            id,
            ok: true,
            bus_instance,
            host_ver,
            error: String::new(),
            data: None,
        };
    }
    let Some(share) = shared.ctx_share.as_ref() else {
        return ControlResponse {
            id,
            ok: false,
            bus_instance,
            host_ver,
            error: format!(
                "local-only RPC op {} is not configured on this control server",
                quote(rpc)
            ),
            data: None,
        };
    };

    // Share the single local concurrency budget (MAX_LOCAL_IN_FLIGHT) and
    // shutdown drain owned by `RpcServer`.
    let slot = match shared.rpc.acquire_local_slot() {
        Ok(s) => s,
        Err(err) => {
            return ControlResponse {
                id,
                ok: false,
                bus_instance,
                host_ver,
                error: sanitize_terminal(&err),
                data: None,
            };
        }
    };

    let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        run_local_only_op(
            shared,
            share,
            peer_caller,
            &slot,
            ctx,
            rpc,
            payload_bytes,
            (&bus_instance, host_ver),
        )
    }));
    match outcome {
        Ok(Ok(data)) => ControlResponse {
            id,
            ok: true,
            bus_instance,
            host_ver,
            error: String::new(),
            data,
        },
        Ok(Err(err)) => ControlResponse {
            id,
            ok: false,
            bus_instance,
            host_ver,
            error: sanitize_terminal(&err.message),
            data: err.data,
        },
        Err(panic) => {
            let msg = if let Some(s) = panic.downcast_ref::<&str>() {
                (*s).to_string()
            } else if let Some(s) = panic.downcast_ref::<String>() {
                s.clone()
            } else {
                "panic".to_string()
            };
            ControlResponse {
                id,
                ok: false,
                bus_instance,
                host_ver,
                error: sanitize_terminal(&format!("local-only op {} panicked: {msg}", quote(rpc))),
                data: None,
            }
        }
    }
}

struct LocalOpError {
    message: String,
    data: Option<Box<serde_json::value::RawValue>>,
}

impl From<String> for LocalOpError {
    fn from(message: String) -> Self {
        Self {
            message,
            data: None,
        }
    }
}

/// Opens a dedicated SQLite `Store` connection for long-running maintenance
/// (`manage_backup` / `manage_prune`) so `VACUUM INTO`, `DELETE`, and `VACUUM`
/// never hold the bus's single shared `Store` mutex, and wires `ctx`
/// cancellation to `sqlite3_interrupt`.
///
/// The returned `DoneGuard` MUST be dropped before the returned `Store` (Rust
/// drops tuple elements / locals in reverse declaration order when destructured
/// as `let (store, _guard) = ...;`).
fn open_dedicated_store(
    db_path: &str,
    ctx: &Context,
) -> Result<(agent_store::Store, Option<agent_bus::DoneGuard>), LocalOpError> {
    if let Some(err) = ctx.err() {
        return Err(err.to_string().into());
    }
    let store = agent_store::Store::open(db_path)
        .map_err(|e| LocalOpError::from(format!("opening dedicated store: {e:#}")))?;
    let ih = store.interrupt_handle();
    let guard = ctx.on_done(move || ih.interrupt());
    if let Some(err) = ctx.err() {
        return Err(err.to_string().into());
    }
    Ok((store, guard))
}

#[allow(clippy::too_many_arguments)]
fn run_local_only_op(
    shared: &ControlShared,
    share: &CtxShare,
    peer_caller: &ConnPeerCaller,
    slot: &LocalSlotGuard<'_>,
    ctx: &Context,
    rpc: &str,
    payload_bytes: &[u8],
    version_stamp: (&str, u64),
) -> Result<Option<Box<serde_json::value::RawValue>>, LocalOpError> {
    let qctx = share.quiet_ctx();
    match rpc {
        OP_VIEW => {
            let mut req: ManageViewRequest = if payload_bytes.is_empty() {
                ManageViewRequest::default()
            } else {
                serde_json::from_slice(payload_bytes)
                    .map_err(|e| format!("malformed {OP_VIEW} request: {e}"))?
            };
            // Bound omitted `sessions` and `usage_budget_ms` on the control.sock
            // `view` op so replies stay well under `MAX_CONTROL_RESP_LINE` and
            // cannot stall bus shutdown (CLI `agent manage view` keeps its own
            // unbounded local defaults).
            if req.manage.sessions <= 0 {
                req.manage.sessions = DEFAULT_VIEW_SESSIONS;
            }
            if req.manage.usage_budget_ms <= 0 {
                let configured = qctx.cfg().manage.usage_budget_ms().unwrap_or(0);
                req.manage.usage_budget_ms = if configured > 0 {
                    configured.min(DEFAULT_VIEW_USAGE_BUDGET_MS)
                } else {
                    DEFAULT_VIEW_USAGE_BUDGET_MS
                };
            }
            let live_bus = super::manage::LiveViewBus {
                nc: &shared.nc,
                bus_ctx: ctx,
                own_host: &shared.own_host,
                serves_tasks: shared.serves_tasks,
                version_stamp: Some(version_stamp),
                rpc: Some((shared.rpc.as_ref(), slot)),
            };
            let mut view = super::manage::assemble_view(&qctx, &req, None, Some(live_bus))
                .map_err(|e| format!("{e:#}"))?;
            if req.manage.wants(agent_wire::Slice::Practice)
                && view.hosts.iter().any(|h| h.practice.is_some())
                && !matches!(
                    peer_caller.resolve(shared),
                    super::practice::PeerCaller::Person
                )
            {
                for h in &mut view.hosts {
                    if let Some(p) = h.practice.as_mut() {
                        mark_practice_view_read_only(p);
                    }
                }
            }
            let raw = serde_json::value::to_raw_value(&view)
                .map_err(|e| format!("encoding {OP_VIEW} reply: {e}"))?;
            check_view_reply_limit(raw.get().len(), MAX_CONTROL_RESP_LINE)?;
            Ok(Some(raw))
        }
        OP_MANAGE_BACKUP => {
            let req: ManageBackupRequest = if payload_bytes.is_empty() {
                ManageBackupRequest::default()
            } else {
                serde_json::from_slice(payload_bytes)
                    .map_err(|e| format!("malformed {OP_MANAGE_BACKUP} request: {e}"))?
            };
            let (dedicated, _interrupt_guard) =
                open_dedicated_store(&qctx.cfg().database_path, ctx)?;
            let resp = super::manage::exec_backup(
                &qctx,
                &dedicated,
                &req,
                Some(&shared.nc),
                Some(&shared.own_host),
            )
            .map_err(|e| format!("{e:#}"))?;
            shared.rpc.invalidate_manage_cache();
            let raw = serde_json::value::to_raw_value(&resp)
                .map_err(|e| format!("encoding {OP_MANAGE_BACKUP} reply: {e}"))?;
            Ok(Some(raw))
        }
        OP_MANAGE_PRUNE => {
            let slice = if payload_bytes.is_empty() {
                b"{}".as_slice()
            } else {
                payload_bytes
            };
            let req: ManagePruneRequest = serde_json::from_slice(slice)
                .map_err(|e| format!("malformed {OP_MANAGE_PRUNE} request: {e}"))?;
            let (dedicated, _interrupt_guard) =
                open_dedicated_store(&qctx.cfg().database_path, ctx)?;
            let resp = super::manage::exec_prune(
                &qctx,
                &dedicated,
                &req,
                Some(&shared.nc),
                Some(&shared.own_host),
            )
            .map_err(|e| format!("{e:#}"))?;
            if !resp.dry_run && (resp.total_rows > 0 || resp.log_files > 0) {
                shared.rpc.invalidate_manage_cache();
            }
            let raw = serde_json::value::to_raw_value(&resp)
                .map_err(|e| format!("encoding {OP_MANAGE_PRUNE} reply: {e}"))?;
            Ok(Some(raw))
        }
        OP_MANAGE_TRACK => {
            let req: ManageTrackRequest = if payload_bytes.is_empty() {
                ManageTrackRequest::default()
            } else {
                serde_json::from_slice(payload_bytes)
                    .map_err(|e| format!("malformed {OP_MANAGE_TRACK} request: {e}"))?
            };
            let resp =
                super::manage::exec_track(&qctx, &req, Some(&shared.nc), Some(&shared.own_host))
                    .map_err(|e| format!("{e:#}"))?;
            if resp.tracked > 0 {
                shared.rpc.invalidate_manage_cache();
            }
            let raw = serde_json::value::to_raw_value(&resp)
                .map_err(|e| format!("encoding {OP_MANAGE_TRACK} reply: {e}"))?;
            Ok(Some(raw))
        }
        OP_MANAGE_UNTRACK => {
            let slice = if payload_bytes.is_empty() {
                b"{}".as_slice()
            } else {
                payload_bytes
            };
            let req: ManageUntrackRequest = serde_json::from_slice(slice)
                .map_err(|e| format!("malformed {OP_MANAGE_UNTRACK} request: {e}"))?;
            let resp = super::manage::exec_untrack(
                &qctx,
                &req,
                Some("a person"),
                Some(&shared.nc),
                Some(&shared.own_host),
            )
            .map_err(|e| format!("{e:#}"))?;
            if !resp.dry_run && resp.untracked > 0 {
                shared.rpc.invalidate_manage_cache();
            }
            let raw = serde_json::value::to_raw_value(&resp)
                .map_err(|e| format!("encoding {OP_MANAGE_UNTRACK} reply: {e}"))?;
            Ok(Some(raw))
        }
        OP_FRICTION_RESOLVE => {
            let req: FrictionResolveRequest = if payload_bytes.is_empty() {
                FrictionResolveRequest::default()
            } else {
                serde_json::from_slice(payload_bytes)
                    .map_err(|e| format!("malformed {OP_FRICTION_RESOLVE} request: {e}"))?
            };
            match super::friction::exec_friction_resolve(
                &qctx,
                &req,
                Some((&shared.nc, ctx, &shared.own_host)),
            ) {
                Ok(resp) => {
                    if !req.linked || !resp.peers.is_empty() {
                        shared.rpc.invalidate_manage_cache();
                    }
                    let raw = serde_json::value::to_raw_value(&resp)
                        .map_err(|e| format!("encoding {OP_FRICTION_RESOLVE} reply: {e}"))?;
                    Ok(Some(raw))
                }
                Err(super::friction::FrictionResolveError::Partial { err, mut response }) => {
                    shared.rpc.invalidate_manage_cache();
                    let message = format!("{err:#}");
                    response.error = message.clone();
                    let data = serde_json::value::to_raw_value(&response).ok();
                    Err(LocalOpError { message, data })
                }
                Err(super::friction::FrictionResolveError::Fatal(err)) => {
                    Err(format!("{err:#}").into())
                }
            }
        }
        OP_PRACTICE_EDIT => {
            let slice = if payload_bytes.is_empty() {
                b"{}".as_slice()
            } else {
                payload_bytes
            };
            let req: PracticeEditRequest = serde_json::from_slice(slice)
                .map_err(|e| format!("malformed {OP_PRACTICE_EDIT} request: {e}"))?;
            let task_bus = super::task_route::TaskBusContext {
                nc: &shared.nc,
                bus_ctx: ctx,
                own_host: &shared.own_host,
                serves_tasks: shared.serves_tasks,
            };
            let caller = peer_caller.resolve(shared);
            let resp = super::practice::exec_practice_edit(&qctx, &req, Some(task_bus), caller)
                .map_err(|e| format!("{e:#}"))?;
            let raw = serde_json::value::to_raw_value(&resp)
                .map_err(|e| format!("encoding {OP_PRACTICE_EDIT} reply: {e}"))?;
            Ok(Some(raw))
        }
        OP_PRACTICE_PROPOSE => {
            let slice = if payload_bytes.is_empty() {
                b"{}".as_slice()
            } else {
                payload_bytes
            };
            let req: PracticeProposeRequest = serde_json::from_slice(slice)
                .map_err(|e| format!("malformed {OP_PRACTICE_PROPOSE} request: {e}"))?;
            let task_bus = super::task_route::TaskBusContext {
                nc: &shared.nc,
                bus_ctx: ctx,
                own_host: &shared.own_host,
                serves_tasks: shared.serves_tasks,
            };
            let caller = peer_caller.resolve(shared);
            let resp =
                super::practice::exec_practice_propose(&qctx, "", req, Some(task_bus), caller)
                    .map_err(|e| format!("{e:#}"))?;
            let raw = serde_json::value::to_raw_value(&resp)
                .map_err(|e| format!("encoding {OP_PRACTICE_PROPOSE} reply: {e}"))?;
            Ok(Some(raw))
        }
        OP_PRACTICE_PROPOSAL_ANSWER => {
            let slice = if payload_bytes.is_empty() {
                b"{}".as_slice()
            } else {
                payload_bytes
            };
            let req: PracticeProposalAnswerRequest = serde_json::from_slice(slice)
                .map_err(|e| format!("malformed {OP_PRACTICE_PROPOSAL_ANSWER} request: {e}"))?;
            let task_bus = super::task_route::TaskBusContext {
                nc: &shared.nc,
                bus_ctx: ctx,
                own_host: &shared.own_host,
                serves_tasks: shared.serves_tasks,
            };
            let caller = peer_caller.resolve(shared);
            let resp = super::practice::exec_practice_proposal_answer(
                &qctx,
                "",
                &req,
                Some(task_bus),
                caller,
            )
            .map_err(|e| format!("{e:#}"))?;
            let raw = serde_json::value::to_raw_value(&resp)
                .map_err(|e| format!("encoding {OP_PRACTICE_PROPOSAL_ANSWER} reply: {e}"))?;
            Ok(Some(raw))
        }
        other => Err(format!("unknown local-only RPC op {}", quote(other)).into()),
    }
}

fn mark_practice_view_read_only(view: &mut agent_wire::PracticeView) {
    view.editable = false;
    for item in &mut view.items {
        item.editable = false;
    }
}

/// For direct local `OP_MANAGE` calls over `control.sock` that asked for
/// `Slice::Practice`, reflects the per-connection caller identity in
/// `PracticeView.editable` / `PracticeItem.editable` (keeping `editable: false`
/// for agent, AI-session, and unknown callers without resolving `peer_caller`
/// on non-practice reads).
///
/// Fails closed on decode or re-encode errors for non-person callers: strips
/// `"practice"` from any decodable JSON object or returns `Err(...)`, never
/// returning an unmodified payload that could carry `editable: true`.
fn apply_peer_practice_editable_raw(
    shared: &ControlShared,
    peer_caller: &ConnPeerCaller,
    rpc: &str,
    payload_bytes: &[u8],
    data: Option<Box<serde_json::value::RawValue>>,
) -> Result<Option<Box<serde_json::value::RawValue>>, String> {
    if rpc != agent_bus::OP_MANAGE {
        return Ok(data);
    }
    let wants_practice = !payload_bytes.is_empty()
        && serde_json::from_slice::<agent_wire::ManageRequest>(payload_bytes)
            .is_ok_and(|r| r.wants(agent_wire::Slice::Practice));
    if !wants_practice {
        return Ok(data);
    }
    let Some(raw) = data else {
        return Ok(None);
    };
    if matches!(
        peer_caller.resolve(shared),
        super::practice::PeerCaller::Person
    ) {
        return Ok(Some(raw));
    }
    match serde_json::from_str::<agent_wire::HostView>(raw.get()) {
        Ok(mut hv) => {
            if let Some(p) = hv.practice.as_mut() {
                mark_practice_view_read_only(p);
                let reencoded = serde_json::value::to_raw_value(&hv)
                    .map_err(|e| format!("re-encoding read-only practice host view: {e}"))?;
                Ok(Some(reencoded))
            } else {
                Ok(Some(raw))
            }
        }
        Err(decode_err) => {
            // Fail closed: strip `practice` from any JSON object payload or
            // return an error — never return raw `editable: true`.
            let Ok(mut val) = serde_json::from_str::<serde_json::Value>(raw.get()) else {
                return Err(format!(
                    "decoding practice host view for read-only gate: {decode_err}"
                ));
            };
            let Some(obj) = val.as_object_mut() else {
                return Err(format!(
                    "decoding practice host view for read-only gate: {decode_err}"
                ));
            };
            obj.remove("practice");
            let reencoded = serde_json::value::to_raw_value(&val)
                .map_err(|e| format!("re-encoding practice-stripped host view: {e}"))?;
            Ok(Some(reencoded))
        }
    }
}

fn dispatch_local_response(
    id: u64,
    shared: &ControlShared,
    peer_caller: &ConnPeerCaller,
    ctx: &Context,
    rpc: &str,
    payload_bytes: &[u8],
) -> ControlResponse {
    let (bus_instance, host_ver) = shared.host_ver.snapshot();
    match shared
        .rpc
        .dispatch_local(ctx, rpc, payload_bytes)
        .and_then(|data| {
            apply_peer_practice_editable_raw(shared, peer_caller, rpc, payload_bytes, data)
        }) {
        Ok(data) => ControlResponse {
            id,
            ok: true,
            bus_instance,
            host_ver,
            error: String::new(),
            data,
        },
        Err(err) => ControlResponse {
            id,
            ok: false,
            bus_instance,
            host_ver,
            error: sanitize_terminal(&err),
            data: None,
        },
    }
}

fn dispatch_remote_response(
    id: u64,
    shared: &ControlShared,
    ctx: &Context,
    host: &str,
    rpc: &str,
    payload_bytes: &[u8],
) -> ControlResponse {
    let client = RpcClient::new(shared.nc.clone(), Duration::ZERO);
    // Remote replies omit envelope `(bus_instance, host_ver)` so local and
    // remote versions are never conflated; each host body carries its own stamp
    // where the op has one.
    match client.call_raw(ctx, host, rpc, payload_bytes) {
        Ok(data) => ControlResponse {
            id,
            ok: true,
            bus_instance: String::new(),
            host_ver: 0,
            error: String::new(),
            data,
        },
        Err(e) => ControlResponse {
            id,
            ok: false,
            bus_instance: String::new(),
            host_ver: 0,
            error: sanitize_terminal(&format!("{e:#}")),
            data: None,
        },
    }
}

fn resolve_tasks_target(
    shared: &ControlShared,
    ctx: &Context,
    payload: Option<&serde_json::Value>,
) -> anyhow::Result<String> {
    let hosts = task_store_hosts_ctx(&shared.nc, ctx)?;
    match hosts.as_slice() {
        [] => anyhow::bail!(
            "no host currently advertises serves/{OP_TASKS}: start a task store (`agent bus start --task-store on` or `agent bus restart --task-store on`) and ensure its bus/settings.json includes {OP_TASKS}"
        ),
        [only] => Ok(only.clone()),
        many => {
            let maybe_id = payload
                .and_then(|v| v.as_object())
                .and_then(|obj| {
                    obj.get("id")
                        .or_else(|| obj.get("task_id"))
                        .or_else(|| obj.get("decision_id"))
                })
                .and_then(|v| v.as_str())
                .filter(|s| !s.is_empty());
            if let Some(item_id) = maybe_id {
                let client = RpcClient::new(shared.nc.clone(), Duration::ZERO);
                client.resolve_task_store_for_id(ctx, item_id, Some(many))
            } else {
                anyhow::bail!(
                    "more than one host advertises serves/{OP_TASKS} ({}): pass a specific target host",
                    many.join(", ")
                )
            }
        }
    }
}

fn dispatch_all_response(
    id: u64,
    shared: &ControlShared,
    peer_caller: &ConnPeerCaller,
    ctx: &Context,
    rpc: &str,
    payload_bytes: &[u8],
) -> ControlResponse {
    // Union of trusted peers + currently alive peers (excluding own host),
    // deduplicated by canonical host name.
    let mut peer_set: BTreeSet<String> = BTreeSet::new();
    if let Ok(trusted) = load_peers(&shared.bus_dir) {
        for p in trusted {
            let h = canonical_host(&shared.bus_dir, &shared.own_host, &p.host);
            if !h.eq_ignore_ascii_case(&shared.own_host) {
                peer_set.insert(h);
            }
        }
    }
    for h in shared.remote_hub.alive_hosts_snapshot() {
        let h = canonical_host(&shared.bus_dir, &shared.own_host, &h);
        if !h.eq_ignore_ascii_case(&shared.own_host) {
            peer_set.insert(h);
        }
    }
    let peers: Vec<String> = peer_set.into_iter().collect();
    let client = RpcClient::new(shared.nc.clone(), Duration::ZERO);
    let local_timeout = match rpc {
        OP_FLEET | OP_ROSTER => FLEET_TIMEOUT,
        _ => DEFAULT_RPC_TIMEOUT,
    };

    let peer_idx = AtomicUsize::new(0);
    let results_mu: Mutex<BTreeMap<String, ControlHostResult>> = Mutex::new(BTreeMap::new());
    let worker_count = peers.len().min(MAX_ALL_FANOUT_PARALLELISM);

    std::thread::scope(|s| {
        let local_handle = s.spawn(|| {
            let (local_ctx, local_cancel) = Context::with_timeout(ctx, local_timeout);
            let res = shared.rpc.dispatch_local(&local_ctx, rpc, payload_bytes);
            local_cancel.cancel();
            res
        });

        for _ in 0..worker_count {
            let peers_ref = &peers;
            let idx_ref = &peer_idx;
            let client_ref = &client;
            let results_ref = &results_mu;
            s.spawn(move || {
                loop {
                    let i = idx_ref.fetch_add(1, Ordering::Relaxed);
                    let Some(host) = peers_ref.get(i) else {
                        break;
                    };
                    let entry = match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                        client_ref.call_raw(ctx, host, rpc, payload_bytes)
                    })) {
                        Ok(Ok(data)) => ControlHostResult {
                            ok: true,
                            error: String::new(),
                            data,
                        },
                        Ok(Err(e)) => ControlHostResult {
                            ok: false,
                            error: sanitize_terminal(&format!("{e:#}")),
                            data: None,
                        },
                        Err(_) => ControlHostResult {
                            ok: false,
                            error: "remote dispatch panicked".to_string(),
                            data: None,
                        },
                    };
                    results_ref
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .insert(host.clone(), entry);
                }
            });
        }

        let local_res = match local_handle.join() {
            Ok(Ok(data)) => match apply_peer_practice_editable_raw(
                shared,
                peer_caller,
                rpc,
                payload_bytes,
                data,
            ) {
                Ok(data) => ControlHostResult {
                    ok: true,
                    error: String::new(),
                    data,
                },
                Err(err) => ControlHostResult {
                    ok: false,
                    error: sanitize_terminal(&err),
                    data: None,
                },
            },
            Ok(Err(err)) => ControlHostResult {
                ok: false,
                error: sanitize_terminal(&err),
                data: None,
            },
            Err(_) => ControlHostResult {
                ok: false,
                error: "local dispatch panicked".to_string(),
                data: None,
            },
        };
        results_mu
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(shared.own_host.clone(), local_res);
    });
    let results = results_mu.into_inner().unwrap_or_else(|e| e.into_inner());

    match serde_json::value::to_raw_value(&results) {
        Ok(raw) => ControlResponse {
            id,
            ok: true,
            bus_instance: String::new(),
            host_ver: 0,
            error: String::new(),
            data: Some(raw),
        },
        Err(e) => ControlResponse {
            id,
            ok: false,
            bus_instance: String::new(),
            host_ver: 0,
            error: sanitize_terminal(&format!("encoding all-host response: {e}")),
            data: None,
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{BufRead, BufReader, Write};
    use std::os::unix::fs::PermissionsExt;
    use std::sync::atomic::AtomicUsize;

    use agent_bus::{
        AGENT_CHANGE_SPAWNED, ALL_OPS, AgentChangeEvent, CHANGED_FRICTION, Caller, CaptureRequest,
        CaptureResponse, ChangedEvent, CleanupRequest, CleanupResponse, Daemon, DaemonConfig,
        DeliverResponse, FleetHost, FleetRequest, FocusEvent, FrictionRequest, FrictionResponse,
        Handler, HostVersionFunnel, KeysRequest, LINE_MESSAGE, ListRequest, ListResponse,
        LogsRequest, LogsResponse, MESSAGE_TYPED, MessageLine, OP_FLEET, OP_LIST, OP_MANAGE,
        OP_STATUS, OP_TASKS, RespondRequest, ResumeRequest, ResumeResponse, SendRequest,
        SendResponse, SessionEvent, SpawnRequest, SpawnResponse, StatusEvent, StatusRequest,
        StatusResponse, TaskAction, TaskReply, TaskRequest, TaskStoreInfo, TaskWhereReply,
        VIA_LOCAL, connect_local, init_identity, installed_busd, publish_agent_change,
        publish_changed, publish_client_focus, publish_focus, publish_message_line,
        publish_session, publish_status, serve_rpc, start_daemon, subject_alive, subject_serves,
        time_now, trust_peer,
    };

    const TEST_TIMEOUT: Duration = Duration::from_secs(10);

    fn require_busd() -> PathBuf {
        installed_busd().expect(
            "agent-busd binary not found; build it first (`cargo build -p agent-busd` or `make test`)",
        )
    }

    fn shrink_rcvbuf(sock: &UnixStream, bytes: libc::c_int) {
        // Best-effort kernel receive-buffer cap to trigger real mid-line
        // WouldBlock faster on both Linux and macOS.
        // SAFETY: valid setsockopt on owned UnixStream fd.
        unsafe {
            libc::setsockopt(
                sock.as_raw_fd(),
                libc::SOL_SOCKET,
                libc::SO_RCVBUF,
                (&raw const bytes).cast(),
                std::mem::size_of::<libc::c_int>() as libc::socklen_t,
            );
        }
    }

    fn short_tempdir() -> tempfile::TempDir {
        tempfile::Builder::new()
            .prefix("rmux-ctl-")
            .permissions(std::fs::Permissions::from_mode(0o700))
            .tempdir()
            .unwrap()
    }

    struct TestRpcHandler {
        host: String,
        host_ver: Arc<HostVersionState>,
        dirty_reply: bool,
        task_prefix: String,
        held_task_id: String,
        manage_calls: AtomicUsize,
        last_manage_req: Mutex<Option<agent_wire::ManageRequest>>,
        friction_resolves: AtomicUsize,
        last_caller: Mutex<Option<Caller>>,
        last_deadline: Mutex<Option<std::time::Instant>>,
    }

    impl Handler for TestRpcHandler {
        fn list(&self, ctx: &Context, _req: ListRequest) -> anyhow::Result<ListResponse> {
            *self.last_caller.lock().unwrap() = ctx.caller().cloned();
            *self.last_deadline.lock().unwrap() = ctx.deadline();
            Ok(ListResponse {
                agents: vec![agent_bus::AgentInfo {
                    name: if self.dirty_reply {
                        format!("worker\x1b]0;pwn\x07-{}", self.host)
                    } else {
                        format!("worker-{}", self.host)
                    },
                    ..Default::default()
                }],
                ..Default::default()
            })
        }

        fn status(&self, ctx: &Context, _req: StatusRequest) -> anyhow::Result<StatusResponse> {
            *self.last_caller.lock().unwrap() = ctx.caller().cloned();
            Ok(StatusResponse {
                status: if self.dirty_reply {
                    "idle\x1b[31m".into()
                } else {
                    "idle".into()
                },
                tool_input: if self.dirty_reply {
                    r#"{"cmd":"echo \u001b]52;c;bad\u0007ok"}"#.into()
                } else {
                    String::new()
                },
                ..Default::default()
            })
        }

        fn capture(&self, _: &Context, _: CaptureRequest) -> anyhow::Result<CaptureResponse> {
            Ok(CaptureResponse::default())
        }

        fn send(&self, ctx: &Context, req: SendRequest) -> anyhow::Result<Option<SendResponse>> {
            *self.last_caller.lock().unwrap() = ctx.caller().cloned();
            Ok(Some(SendResponse {
                status: "typed".into(),
                detail: req.message,
                ..Default::default()
            }))
        }

        fn respond(&self, _: &Context, _: RespondRequest) -> anyhow::Result<()> {
            Ok(())
        }

        fn deliver(&self, _: &Context, _: RespondRequest) -> anyhow::Result<DeliverResponse> {
            Ok(DeliverResponse::default())
        }

        fn keys(&self, _: &Context, _: KeysRequest) -> anyhow::Result<()> {
            Ok(())
        }

        fn spawn(&self, _: &Context, _: SpawnRequest) -> anyhow::Result<SpawnResponse> {
            anyhow::bail!("unused")
        }

        fn friction(
            &self,
            ctx: &Context,
            req: FrictionRequest,
        ) -> anyhow::Result<FrictionResponse> {
            *self.last_caller.lock().unwrap() = ctx.caller().cloned();
            if req.action == agent_bus::FRICTION_RESOLVE {
                self.friction_resolves.fetch_add(1, Ordering::SeqCst);
                return Ok(FrictionResponse {
                    resolved: true,
                    entries: vec![agent_bus::FrictionEntry {
                        id: req.id,
                        uid: req.uid,
                        host: self.host.clone(),
                        status: req.status,
                        resolution: req.note,
                        resolved_by: req.by,
                        ..Default::default()
                    }],
                    ..Default::default()
                });
            }
            anyhow::bail!("unused")
        }

        fn logs(&self, _: &Context, _: LogsRequest) -> anyhow::Result<LogsResponse> {
            anyhow::bail!("unused")
        }

        fn resume(&self, _: &Context, _: ResumeRequest) -> anyhow::Result<ResumeResponse> {
            anyhow::bail!("unused")
        }

        fn cleanup(&self, _: &Context, _: CleanupRequest) -> anyhow::Result<CleanupResponse> {
            anyhow::bail!("unused")
        }

        fn fleet(&self, ctx: &Context, _: FleetRequest) -> anyhow::Result<FleetHost> {
            *self.last_caller.lock().unwrap() = ctx.caller().cloned();
            *self.last_deadline.lock().unwrap() = ctx.deadline();
            let (bus_instance, host_ver) = self.host_ver.snapshot();
            Ok(FleetHost {
                host: self.host.clone(),
                bus_instance,
                host_ver,
                reachable: true,
                ..Default::default()
            })
        }

        fn manage(
            &self,
            ctx: &Context,
            req: agent_wire::ManageRequest,
        ) -> anyhow::Result<agent_wire::HostView> {
            *self.last_caller.lock().unwrap() = ctx.caller().cloned();
            *self.last_manage_req.lock().unwrap() = Some(req);
            self.manage_calls.fetch_add(1, Ordering::SeqCst);
            let (bus_instance, host_ver) = self.host_ver.snapshot();
            Ok(agent_wire::HostView {
                host: self.host.clone(),
                bus_instance,
                host_ver,
                reachable: true,
                agents: vec![agent_wire::AgentRow {
                    name: format!("worker-{}", self.host),
                    status: "idle".into(),
                    ..Default::default()
                }],
                history: vec![agent_wire::HistoryRow {
                    args: vec!["echo".into(), self.host.clone()],
                    ..Default::default()
                }],
                ..Default::default()
            })
        }

        fn tasks(&self, ctx: &Context, req: TaskRequest) -> anyhow::Result<TaskReply> {
            *self.last_caller.lock().unwrap() = ctx.caller().cloned();
            match req.action {
                TaskAction::Info => Ok(TaskReply::Info(TaskStoreInfo {
                    store_host: self.host.clone(),
                    prefixes: vec![self.task_prefix.clone()],
                    schema_version: agent_bus::TASK_SCHEMA_VERSION,
                    ..Default::default()
                })),
                TaskAction::List(_) => Ok(TaskReply::Items(vec![agent_bus::TaskItem {
                    id: self.held_task_id.clone(),
                    title: format!("task on {}", self.host),
                    state: agent_bus::TaskState::Open,
                    ..Default::default()
                }])),
                TaskAction::DecideList(_) => Ok(TaskReply::Decisions(vec![agent_bus::Decision {
                    id: format!("{}-d1", self.task_prefix),
                    question: format!("decide on {}", self.host),
                    status: agent_bus::DecisionStatus::Open,
                    ..Default::default()
                }])),
                TaskAction::Where { id } => Ok(TaskReply::Where(TaskWhereReply {
                    found: id == self.held_task_id,
                    kind: if id == self.held_task_id {
                        "task".into()
                    } else {
                        String::new()
                    },
                    id,
                    store_host: self.host.clone(),
                })),
                TaskAction::Show { id } => Ok(TaskReply::Where(TaskWhereReply {
                    found: id == self.held_task_id,
                    kind: format!("served-by-{}", self.host),
                    id,
                    store_host: self.host.clone(),
                })),
                _ => Ok(TaskReply::Info(TaskStoreInfo {
                    store_host: self.host.clone(),
                    prefixes: vec![self.task_prefix.clone()],
                    ..Default::default()
                })),
            }
        }
    }

    struct ControlTestNode {
        _dir: tempfile::TempDir,
        bus_dir: PathBuf,
        daemon: Daemon,
        nc: Conn,
        store: Arc<Store>,
        host_ver: Arc<HostVersionState>,
        funnel: HostVersionFunnel,
        handler: Arc<TestRpcHandler>,
        rpc: Arc<RpcServer>,
        _alive: agent_bus::AliveToken,
    }

    impl ControlTestNode {
        fn start_single(host: &str, busd: PathBuf) -> Self {
            let dir = short_tempdir();
            let bus_dir = dir.path().join("bus");
            std::fs::create_dir_all(&bus_dir).unwrap();
            std::fs::set_permissions(&bus_dir, std::fs::Permissions::from_mode(0o700)).unwrap();
            init_identity(&bus_dir, host).unwrap();
            let daemon = start_daemon(DaemonConfig {
                dir: bus_dir.clone(),
                host: host.into(),
                leaf_listen: String::new(),
                remote_ops: None,
                busd_path: Some(busd),
            })
            .unwrap();
            Self::finish(dir, bus_dir, daemon, host, ALL_OPS, false)
        }

        fn finish(
            dir: tempfile::TempDir,
            bus_dir: PathBuf,
            daemon: Daemon,
            host: &str,
            ops: &[&str],
            dirty_reply: bool,
        ) -> Self {
            let nc = connect_local(&bus_dir, host).unwrap();
            let store = Arc::new(Store::open(dir.path().join("rmuxai.db")).unwrap());
            let host_ver = Arc::new(HostVersionState::new());
            let funnel = HostVersionFunnel::start(&nc, host, Arc::clone(&host_ver), None).unwrap();
            let mut h = TestRpcHandler {
                host: host.to_string(),
                host_ver: Arc::clone(&host_ver),
                dirty_reply,
                task_prefix: host.to_string(),
                held_task_id: format!("{host}-t1"),
                manage_calls: AtomicUsize::new(0),
                last_manage_req: Mutex::new(None),
                friction_resolves: AtomicUsize::new(0),
                last_caller: Mutex::new(None),
                last_deadline: Mutex::new(None),
            };
            h.dirty_reply = dirty_reply;
            let handler = Arc::new(h);
            let rpc = Arc::new(serve_rpc(&nc, host, handler.clone(), ops).unwrap());
            let alive = nc.declare_alive(&subject_alive(host)).unwrap();
            nc.flush().unwrap();
            Self {
                _dir: dir,
                bus_dir,
                daemon,
                nc,
                store,
                host_ver,
                funnel,
                handler,
                rpc,
                _alive: alive,
            }
        }

        fn control_cfg(&self, max_event_out_bytes: usize) -> ControlServerConfig {
            ControlServerConfig {
                own_host: self.handler.host.clone(),
                bus_dir: self.bus_dir.clone(),
                default_termd_namespace: "agents".into(),
                stream_socket: self
                    .bus_dir
                    .join("stream.sock")
                    .to_string_lossy()
                    .into_owned(),
                nc: self.nc.clone(),
                rpc: Arc::clone(&self.rpc),
                host_ver: Arc::clone(&self.host_ver),
                funnel_fanout: self.funnel.fanout(),
                store: Arc::clone(&self.store),
                service: None,
                ctx_share: None,
                serves_tasks: false,
                max_event_out_bytes,
                sock_sndbuf: None,
            }
        }
    }

    impl Drop for ControlTestNode {
        fn drop(&mut self) {
            self.rpc.stop();
            self.funnel.stop();
            self.nc.close();
            self.daemon.shutdown();
        }
    }

    fn connect_client(sock_path: &Path) -> (UnixStream, BufReader<UnixStream>) {
        let s = UnixStream::connect(sock_path).unwrap();
        s.set_read_timeout(Some(TEST_TIMEOUT)).unwrap();
        let r = BufReader::new(s.try_clone().unwrap());
        (s, r)
    }

    fn send_req(w: &mut UnixStream, req: &ControlRequest) {
        let mut bytes = serde_json::to_vec(req).unwrap();
        bytes.push(b'\n');
        w.write_all(&bytes).unwrap();
        w.flush().unwrap();
    }

    fn read_json(r: &mut BufReader<UnixStream>, desc: &str) -> serde_json::Value {
        let mut line = String::new();
        let n = r
            .read_line(&mut line)
            .unwrap_or_else(|e| panic!("reading {desc}: {e}"));
        assert!(n > 0, "unexpected EOF reading {desc}");
        serde_json::from_str(line.trim())
            .unwrap_or_else(|e| panic!("bad JSON ({desc}) {line:?}: {e}"))
    }

    fn read_response(r: &mut BufReader<UnixStream>, desc: &str) -> ControlResponse {
        let v = read_json(r, desc);
        serde_json::from_value(v.clone())
            .unwrap_or_else(|e| panic!("not a ControlResponse ({desc}) {v}: {e}"))
    }

    fn read_event(r: &mut BufReader<UnixStream>, desc: &str) -> ControlEvent {
        let v = read_json(r, desc);
        serde_json::from_value(v.clone())
            .unwrap_or_else(|e| panic!("not a ControlEvent ({desc}) {v}: {e}"))
    }

    fn wait_bus_event(
        r: &mut BufReader<UnixStream>,
        pred: impl Fn(&ControlEvent) -> bool,
        desc: &str,
    ) -> ControlEvent {
        loop {
            let v = read_json(r, desc);
            if v.get("ev").and_then(|x| x.as_str()) == Some(CONTROL_EV_BUS) {
                let ev: ControlEvent = serde_json::from_value(v.clone())
                    .unwrap_or_else(|e| panic!("bad ControlEvent ({desc}) {v}: {e}"));
                if pred(&ev) {
                    return ev;
                }
            }
        }
    }

    fn start_two_node_pair(busd: PathBuf) -> (ControlTestNode, ControlTestNode) {
        let hub_dir = short_tempdir();
        let hub_bus = hub_dir.path().join("bus");
        std::fs::create_dir_all(&hub_bus).unwrap();
        std::fs::set_permissions(&hub_bus, std::fs::Permissions::from_mode(0o700)).unwrap();

        let leaf_dir = short_tempdir();
        let leaf_bus = leaf_dir.path().join("bus");
        std::fs::create_dir_all(&leaf_bus).unwrap();
        std::fs::set_permissions(&leaf_bus, std::fs::Permissions::from_mode(0o700)).unwrap();

        let hub_id = init_identity(&hub_bus, "hub").unwrap();
        let leaf_id = init_identity(&leaf_bus, "laptop").unwrap();
        // Add an offline peer too so `target: "all"` tests per-host errors.
        let offline_dir = short_tempdir();
        let offline_id = init_identity(offline_dir.path(), "offline").unwrap();
        trust_peer(&hub_bus, leaf_id.public_bundle("")).unwrap();
        trust_peer(&hub_bus, offline_id.public_bundle("")).unwrap();

        let hub_d = start_daemon(DaemonConfig {
            dir: hub_bus.clone(),
            host: "hub".into(),
            leaf_listen: "127.0.0.1:0".into(),
            remote_ops: None,
            busd_path: Some(busd.clone()),
        })
        .unwrap();
        trust_peer(
            &leaf_bus,
            hub_id.public_bundle(&format!("tls://{}", hub_d.leaf_addr())),
        )
        .unwrap();
        let leaf_d = start_daemon(DaemonConfig {
            dir: leaf_bus.clone(),
            host: "laptop".into(),
            leaf_listen: String::new(),
            remote_ops: None,
            busd_path: Some(busd),
        })
        .unwrap();

        let hub = ControlTestNode::finish(hub_dir, hub_bus, hub_d, "hub", ALL_OPS, false);
        let leaf = ControlTestNode::finish(leaf_dir, leaf_bus, leaf_d, "laptop", ALL_OPS, true);

        // Event-driven wait for laptop's RPC queryable & alive token to reach hub.
        hub.nc
            .wait_queryable(
                &agent_bus::subject_rpc_from("laptop", OP_LIST, "hub"),
                TEST_TIMEOUT,
            )
            .expect("laptop queryable on hub");
        let mut alive_sub = hub.nc.follow_alive(&subject_alive("laptop")).unwrap();
        let (ctx, _cancel) = Context::with_timeout(&Context::background(), TEST_TIMEOUT);
        loop {
            let msg = alive_sub.next_msg_ctx(&ctx).expect("laptop alive on hub");
            if !msg.is_delete() {
                break;
            }
        }
        let _ = alive_sub.unsubscribe();
        (hub, leaf)
    }

    #[test]
    fn control_sock_hello_perms_and_lock_handoff() {
        let busd = require_busd();
        let node = ControlTestNode::start_single("hub", busd);
        let sock_path = control_socket_path(&node.bus_dir);
        let lock_path = control_lock_path(&node.bus_dir);

        // Mode 0755 dir must be refused.
        let bad_dir = tempfile::Builder::new()
            .prefix("rmux-bad-")
            .tempdir()
            .unwrap();
        std::fs::set_permissions(bad_dir.path(), std::fs::Permissions::from_mode(0o755)).unwrap();
        let bad_err = ControlServer::start_with_lock(
            &control_socket_path(bad_dir.path()),
            None,
            node.control_cfg(DEFAULT_MAX_CONTROL_EVENT_OUT_BYTES),
        )
        .err()
        .expect("non-0700 dir must be refused");
        assert!(format!("{bad_err:#}").contains("0700"), "{bad_err:#}");

        let mut srv1 = ControlServer::start_with_lock(
            &sock_path,
            Some(&lock_path),
            node.control_cfg(DEFAULT_MAX_CONTROL_EVENT_OUT_BYTES),
        )
        .unwrap();
        assert!(srv1.status_handle().is_serving());
        let mode = std::fs::symlink_metadata(&sock_path)
            .unwrap()
            .permissions()
            .mode()
            & 0o777;
        assert_eq!(mode, 0o600, "control.sock must be mode 0600");

        // Hello returns identity, bus_instance, host_ver, stream_socket, and capabilities.
        let (mut w, mut r) = connect_client(&sock_path);
        send_req(
            &mut w,
            &ControlRequest {
                id: 1,
                op: ControlOp::Hello {
                    client: "wall".into(),
                },
            },
        );
        let resp = read_response(&mut r, "hello");
        assert!(resp.ok, "{resp:?}");
        assert_eq!(resp.id, 1);
        assert_eq!(resp.bus_instance, node.host_ver.bus_instance());
        assert_eq!(resp.host_ver, node.host_ver.host_ver());
        let hello: ControlHelloData = serde_json::from_str(resp.data.unwrap().get()).unwrap();
        assert_eq!(hello.local_host, "hub");
        assert_eq!(hello.bus_instance, node.host_ver.bus_instance());
        assert_eq!(hello.host_ver, node.host_ver.host_ver());
        assert_eq!(
            hello.stream_socket,
            node.bus_dir.join("stream.sock").to_string_lossy()
        );
        assert_eq!(
            hello.capabilities,
            vec![
                "rpc",
                "events",
                "focus",
                "transcript",
                "view",
                "manage_ops",
                "events_unsubscribe",
                "transcript_tail",
                "transcript_session",
                "practice",
                "roster",
            ]
        );
        drop(w);
        drop(r);

        // Start a second ControlServer on the same sock + lock with a fresh
        // HostVersionState: it waits on control.lock until srv1 stops.
        let host_ver2 = Arc::new(HostVersionState::new());
        let inst2 = host_ver2.bus_instance().to_string();
        let mut cfg2 = node.control_cfg(DEFAULT_MAX_CONTROL_EVENT_OUT_BYTES);
        cfg2.host_ver = Arc::clone(&host_ver2);
        let mut srv2 = ControlServer::start_with_lock(&sock_path, Some(&lock_path), cfg2).unwrap();
        let st2 = srv2.status_handle();
        assert!(
            !st2.is_serving(),
            "contended successor must wait for control.lock before serving"
        );

        srv1.stop();
        assert!(
            st2.wait_serving(true, TEST_TIMEOUT),
            "successor never bound control.sock after predecessor released control.lock"
        );

        let (mut w2, mut r2) = connect_client(&sock_path);
        send_req(
            &mut w2,
            &ControlRequest {
                id: 2,
                op: ControlOp::Hello {
                    client: "wall".into(),
                },
            },
        );
        let resp2 = read_response(&mut r2, "hello after handoff");
        assert!(resp2.ok);
        assert_eq!(resp2.bus_instance, inst2);
        drop(w2);
        drop(r2);

        srv2.stop();
        assert!(!sock_path.exists(), "control.sock must be unlinked on stop");
    }

    #[test]
    fn control_sock_rpc_local_remote_tasks_all_and_errors() {
        let busd = require_busd();
        let (hub, leaf) = start_two_node_pair(busd);
        let sock_path = control_socket_path(&hub.bus_dir);
        let lock_path = control_lock_path(&hub.bus_dir);
        let mut srv = ControlServer::start_with_test_hooks(
            &sock_path,
            Some(&lock_path),
            hub.control_cfg(DEFAULT_MAX_CONTROL_EVENT_OUT_BYTES),
            ControlTestHooks {
                peer_caller: Some(super::super::practice::PeerCaller::Person),
                spawn_hook: None,
            },
        )
        .unwrap();

        let (mut w, mut r) = connect_client(&sock_path);

        // 1. Local OP_MANAGE (empty target & case-insensitive own host): in-process
        //    dispatch as Caller::verified("hub"), envelope stamped.
        send_req(
            &mut w,
            &ControlRequest {
                id: 1,
                op: ControlOp::Rpc {
                    target: String::new(),
                    rpc: OP_MANAGE.into(),
                    payload: Some(serde_json::json!({"only": ["agents"]})),
                },
            },
        );
        let resp = read_response(&mut r, "local manage");
        assert!(resp.ok, "{resp:?}");
        assert_eq!(resp.bus_instance, hub.host_ver.bus_instance());
        assert_eq!(resp.host_ver, hub.host_ver.host_ver());
        assert_eq!(
            *hub.handler.last_caller.lock().unwrap(),
            Some(Caller::verified("hub"))
        );
        let hv: agent_wire::HostView = serde_json::from_str(resp.data.unwrap().get()).unwrap();
        assert_eq!(hv.host, "hub");
        assert_eq!(hub.handler.manage_calls.load(Ordering::SeqCst), 1);

        // Local OP_FLEET with uppercase own-host spelling.
        send_req(
            &mut w,
            &ControlRequest {
                id: 2,
                op: ControlOp::Rpc {
                    target: "HUB".into(),
                    rpc: OP_FLEET.into(),
                    payload: None,
                },
            },
        );
        let resp = read_response(&mut r, "local fleet");
        assert!(resp.ok, "{resp:?}");
        assert_eq!(resp.bus_instance, hub.host_ver.bus_instance());
        let fh: FleetHost = serde_json::from_str(resp.data.unwrap().get()).unwrap();
        assert_eq!(fh.host, "hub");

        // 2. Remote peer RPC (`target: "laptop"`): clean_json strips control chars
        //    including nested tool_input, and envelope omits bus_instance/host_ver.
        send_req(
            &mut w,
            &ControlRequest {
                id: 3,
                op: ControlOp::Rpc {
                    target: "laptop".into(),
                    rpc: OP_STATUS.into(),
                    payload: Some(serde_json::json!({"agent": "w"})),
                },
            },
        );
        let resp = read_response(&mut r, "remote status");
        assert!(resp.ok, "{resp:?}");
        assert!(
            resp.bus_instance.is_empty() && resp.host_ver == 0,
            "remote RPC envelope must omit local bus_instance/host_ver: {resp:?}"
        );
        let st_val: serde_json::Value = serde_json::from_str(resp.data.unwrap().get()).unwrap();
        assert!(!st_val["status"].as_str().unwrap().contains('\x1b'));
        let ti: serde_json::Value =
            serde_json::from_str(st_val["tool_input"].as_str().unwrap()).unwrap();
        assert!(!ti["cmd"].as_str().unwrap().contains('\x1b'));
        assert!(!ti["cmd"].as_str().unwrap().contains('\x07'));

        // 3. `target: "tasks"` — sole remote store (`laptop`), then multi-store by ID,
        //    then sole local store (`hub`).
        let mut leaf_tasks_tok = leaf
            .nc
            .declare_alive(&subject_serves("laptop", OP_TASKS))
            .unwrap();
        leaf.nc.flush().unwrap();
        let mut serves_sub = hub
            .nc
            .follow_alive(&subject_serves("laptop", OP_TASKS))
            .unwrap();
        let (wait_ctx, _c) = Context::with_timeout(&Context::background(), TEST_TIMEOUT);
        loop {
            let m = serves_sub.next_msg_ctx(&wait_ctx).unwrap();
            if !m.is_delete() {
                break;
            }
        }
        let _ = serves_sub.unsubscribe();

        send_req(
            &mut w,
            &ControlRequest {
                id: 4,
                op: ControlOp::Rpc {
                    target: "tasks".into(),
                    rpc: OP_TASKS.into(),
                    payload: Some(serde_json::json!({"action": "info"})),
                },
            },
        );
        let resp = read_response(&mut r, "tasks sole remote");
        assert!(resp.ok, "{resp:?}");
        assert!(resp.bus_instance.is_empty() && resp.host_ver == 0);
        let reply: TaskReply = serde_json::from_str(resp.data.unwrap().get()).unwrap();
        assert!(
            matches!(reply, TaskReply::Info(ref info) if info.store_host == "laptop"),
            "{reply:?}"
        );

        // Add hub as second task store -> ID-based routing resolves laptop-t1 vs hub-t1.
        let hub_tasks_tok = hub
            .nc
            .declare_alive(&subject_serves("hub", OP_TASKS))
            .unwrap();
        hub.nc.flush().unwrap();
        send_req(
            &mut w,
            &ControlRequest {
                id: 5,
                op: ControlOp::Rpc {
                    target: "tasks".into(),
                    rpc: OP_TASKS.into(),
                    payload: Some(serde_json::json!({"action": "show", "id": "laptop-t1"})),
                },
            },
        );
        let resp = read_response(&mut r, "tasks multi-store remote id");
        assert!(resp.ok, "{resp:?}");
        assert!(resp.bus_instance.is_empty() && resp.host_ver == 0);
        let reply: TaskReply = serde_json::from_str(resp.data.unwrap().get()).unwrap();
        assert!(
            matches!(reply, TaskReply::Where(ref w) if w.store_host == "laptop" && w.found),
            "{reply:?}"
        );

        send_req(
            &mut w,
            &ControlRequest {
                id: 6,
                op: ControlOp::Rpc {
                    target: "tasks".into(),
                    rpc: OP_TASKS.into(),
                    payload: Some(serde_json::json!({"action": "show", "id": "hub-t1"})),
                },
            },
        );
        let resp = read_response(&mut r, "tasks multi-store local id");
        assert!(resp.ok, "{resp:?}");
        assert_eq!(resp.bus_instance, hub.host_ver.bus_instance());
        let reply: TaskReply = serde_json::from_str(resp.data.unwrap().get()).unwrap();
        assert!(
            matches!(reply, TaskReply::Where(ref w) if w.store_host == "hub" && w.found),
            "{reply:?}"
        );

        let _ = leaf_tasks_tok.undeclare();
        drop(hub_tasks_tok);

        // 4. `target: "all"` fans out in parallel across hub + laptop + offline peer,
        //    preserving per-host errors, leaving envelope unstamped, and giving the
        //    local leg an op-matched deadline.
        *hub.handler.last_deadline.lock().unwrap() = None;
        let before_all_list = std::time::Instant::now();
        send_req(
            &mut w,
            &ControlRequest {
                id: 7,
                op: ControlOp::Rpc {
                    target: "all".into(),
                    rpc: OP_LIST.into(),
                    payload: None,
                },
            },
        );
        let resp = read_response(&mut r, "target all list");
        assert!(resp.ok, "{resp:?}");
        assert!(
            resp.bus_instance.is_empty() && resp.host_ver == 0,
            "target:all envelope must be unstamped: {resp:?}"
        );
        let list_deadline = hub
            .handler
            .last_deadline
            .lock()
            .unwrap()
            .expect("local leg of target:all must receive a deadline");
        assert!(
            list_deadline >= before_all_list
                && list_deadline
                    <= std::time::Instant::now() + DEFAULT_RPC_TIMEOUT + Duration::from_secs(1),
            "unexpected local list deadline: {list_deadline:?}"
        );
        let map: BTreeMap<String, ControlHostResult> =
            serde_json::from_str(resp.data.unwrap().get()).unwrap();
        assert!(map["hub"].ok, "{:?}", map["hub"]);
        assert!(map["laptop"].ok, "{:?}", map["laptop"]);
        assert!(
            !map["laptop"]
                .data
                .as_deref()
                .unwrap()
                .get()
                .contains('\x1b'),
            "remote list in target:all must be sanitized"
        );
        assert!(
            !map["offline"].ok && !map["offline"].error.is_empty(),
            "offline peer must preserve per-host error: {:?}",
            map["offline"]
        );

        // `target: "all"` with `fleet` applies FLEET_TIMEOUT to the local leg.
        *hub.handler.last_deadline.lock().unwrap() = None;
        let before_all_fleet = std::time::Instant::now();
        send_req(
            &mut w,
            &ControlRequest {
                id: 71,
                op: ControlOp::Rpc {
                    target: "all".into(),
                    rpc: OP_FLEET.into(),
                    payload: None,
                },
            },
        );
        let fleet_all = read_response(&mut r, "target all fleet");
        assert!(fleet_all.ok, "{fleet_all:?}");
        let fleet_deadline = hub
            .handler
            .last_deadline
            .lock()
            .unwrap()
            .expect("local fleet leg of target:all must receive a deadline");
        assert!(
            fleet_deadline >= before_all_fleet
                && fleet_deadline
                    <= std::time::Instant::now() + FLEET_TIMEOUT + Duration::from_secs(1),
            "unexpected local fleet deadline: {fleet_deadline:?}"
        );

        // L6: `target: "tasks"` rejects non-tasks ops, and `target: "all"` rejects
        // mutating ops outside the read-only allowlist.
        send_req(
            &mut w,
            &ControlRequest {
                id: 72,
                op: ControlOp::Rpc {
                    target: "tasks".into(),
                    rpc: OP_LIST.into(),
                    payload: None,
                },
            },
        );
        let resp = read_response(&mut r, "tasks rejects list");
        assert!(
            !resp.ok && resp.error.contains("only allows RPC op \"tasks\""),
            "{resp:?}"
        );
        for refused_op in [agent_bus::OP_SEND, OP_TASKS, agent_bus::OP_SPAWN] {
            send_req(
                &mut w,
                &ControlRequest {
                    id: 73,
                    op: ControlOp::Rpc {
                        target: "all".into(),
                        rpc: refused_op.into(),
                        payload: None,
                    },
                },
            );
            let resp = read_response(&mut r, "all rejects mutating op");
            assert!(
                !resp.ok && resp.error.contains("only allows read ops"),
                "expected target:all to refuse {refused_op}, got {resp:?}"
            );
        }

        // 5. Reject OP_STREAM, unknown ops, and malformed JSON (keeping connection alive).
        send_req(
            &mut w,
            &ControlRequest {
                id: 8,
                op: ControlOp::Rpc {
                    target: "hub".into(),
                    rpc: OP_STREAM.into(),
                    payload: None,
                },
            },
        );
        let resp = read_response(&mut r, "reject stream");
        assert!(!resp.ok && resp.error.contains("stream.sock"), "{resp:?}");

        w.write_all(b"not valid json\n").unwrap();
        let resp = read_response(&mut r, "malformed json");
        assert!(
            !resp.ok && resp.error.contains("invalid control.sock request"),
            "{resp:?}"
        );

        // Connection stays usable after malformed JSON, then closes cleanly on oversized line.
        send_req(
            &mut w,
            &ControlRequest {
                id: 9,
                op: ControlOp::Hello {
                    client: String::new(),
                },
            },
        );
        assert!(read_response(&mut r, "hello after malformed").ok);

        let huge = format!(
            "{{\"id\":10,\"op\":\"hello\",\"client\":\"{}\"}}\n",
            "a".repeat(MAX_CONTROL_REQ_LINE + 64)
        );
        w.write_all(huge.as_bytes()).unwrap();
        let resp = read_response(&mut r, "oversized line");
        assert!(!resp.ok && resp.error.contains("exceeds"), "{resp:?}");
        let mut eof_line = String::new();
        assert_eq!(
            r.read_line(&mut eof_line).unwrap(),
            0,
            "expected EOF after oversized line"
        );

        drop(w);
        drop(r);
        srv.stop();
    }

    #[test]
    fn control_sock_events_subscribe_post_bump_ordering_and_remote_events() {
        let busd = require_busd();
        let (hub, leaf) = start_two_node_pair(busd);
        let sock_path = control_socket_path(&hub.bus_dir);
        let lock_path = control_lock_path(&hub.bus_dir);
        let mut srv = ControlServer::start_with_lock(
            &sock_path,
            Some(&lock_path),
            hub.control_cfg(DEFAULT_MAX_CONTROL_EVENT_OUT_BYTES),
        )
        .unwrap();

        // Wait until remote hub sees laptop's put subscriptions across the link.
        leaf.nc
            .wait_matching(&subject_changed("laptop"), TEST_TIMEOUT)
            .expect("hub subscribed to laptop events");

        let (mut w, mut r) = connect_client(&sock_path);
        send_req(
            &mut w,
            &ControlRequest {
                id: 1,
                op: ControlOp::EventsSubscribe { hosts: Vec::new() },
            },
        );
        let sub_resp = read_response(&mut r, "events_subscribe");
        assert!(sub_resp.ok, "{sub_resp:?}");
        let start_ver = sub_resp.host_ver;
        let hub_inst = hub.host_ver.bus_instance().to_string();
        assert_eq!(sub_resp.bus_instance, hub_inst);

        // Expect connected(start) right after OK reply.
        let conn_ev = wait_bus_event(
            &mut r,
            |e| matches!(e.event, KindedEvent::Connected { ref reason, .. } if reason == CONNECTED_START),
            "connected(start)",
        );
        assert!(conn_ev.bus_instance.is_empty() && conn_ev.host_ver == 0);

        // Publish rapid burst of all 7 own-host event kinds on hub.
        let at = time_now();
        publish_status(
            &hub.nc,
            &StatusEvent {
                host: "hub".into(),
                agent: "w1".into(),
                status: "processing".into(),
                at,
                ..Default::default()
            },
        )
        .unwrap();
        publish_agent_change(
            &hub.nc,
            &AgentChangeEvent {
                host: "hub".into(),
                agent: "w1".into(),
                change: AGENT_CHANGE_SPAWNED.into(),
                at,
                ..Default::default()
            },
        )
        .unwrap();
        publish_focus(
            &hub.nc,
            &FocusEvent {
                host: "hub".into(),
                agent: "w1".into(),
                session: "agent-w1".into(),
                at,
                by: "person".into(),
            },
        )
        .unwrap();
        publish_client_focus(
            &hub.nc,
            &ClientFocus {
                host: "hub".into(),
                target_host: "hub".into(),
                client: "wall".into(),
                ns: "agents".into(),
                terminal: "agent-w1".into(),
                session: "agent-w1".into(),
                agent: Some("w1".into()),
                for_bot: None,
                at,
                cleared: false,
            },
        )
        .unwrap();
        publish_message_line(
            &hub.nc,
            &MessageLine {
                r#type: LINE_MESSAGE.into(),
                id: 1,
                msg: "hub:1".into(),
                origin: "hub".into(),
                from: "person@hub".into(),
                to: "w1@hub".into(),
                at,
                state: MESSAGE_TYPED.into(),
                via: VIA_LOCAL.into(),
                preview: "hello".into(),
            },
        )
        .unwrap();
        publish_session(
            &hub.nc,
            &SessionEvent {
                host: "hub".into(),
                harness: "claude".into(),
                session_id: "s1".into(),
                event: "Stop".into(),
                status: "idle".into(),
                agent: "w1".into(),
                at,
            },
        )
        .unwrap();
        publish_changed(
            &hub.nc,
            &ChangedEvent {
                host: "hub".into(),
                what: CHANGED_FRICTION.into(),
                id: "9".into(),
                at,
            },
        )
        .unwrap();
        hub.nc.flush().unwrap();
        assert_eq!(
            hub.host_ver.wait_ver(start_ver + 7, TEST_TIMEOUT),
            start_ver + 7
        );

        let mut own_events = Vec::new();
        while own_events.len() < 7 {
            let ev = wait_bus_event(
                &mut r,
                |e| {
                    !matches!(
                        e.event,
                        KindedEvent::Alive { .. } | KindedEvent::Connected { .. }
                    )
                },
                "own-host burst event",
            );
            own_events.push(ev);
        }
        let got_vers: Vec<u64> = own_events.iter().map(|e| e.host_ver).collect();
        let want_vers: Vec<u64> = ((start_ver + 1)..=(start_ver + 7)).collect();
        assert_eq!(
            got_vers, want_vers,
            "strict monotonic post-bump host_ver required"
        );
        assert!(
            own_events.iter().all(|e| e.bus_instance == hub_inst),
            "every own-host event must stamp bus_instance"
        );
        assert!(matches!(own_events[0].event, KindedEvent::Status(_)));
        assert!(matches!(own_events[1].event, KindedEvent::Agent(_)));
        assert!(matches!(own_events[2].event, KindedEvent::Focus(_)));
        assert!(matches!(own_events[3].event, KindedEvent::ClientFocus(_)));
        assert!(matches!(own_events[4].event, KindedEvent::Message(_)));
        assert!(matches!(own_events[5].event, KindedEvent::Session(_)));
        assert!(matches!(own_events[6].event, KindedEvent::Changed(_)));

        // Publish remote focus + status + client_focus on laptop -> arrive with
        // unstamped bus_instance/host_ver, and NO duplicate own-host events intervened.
        publish_focus(
            &leaf.nc,
            &FocusEvent {
                host: "laptop".into(),
                agent: "dev".into(),
                session: "agent-dev".into(),
                at,
                by: "person".into(),
            },
        )
        .unwrap();
        publish_client_focus(
            &leaf.nc,
            &ClientFocus {
                host: "laptop".into(),
                target_host: "hub".into(),
                client: "wall-mac".into(),
                ns: "agents".into(),
                terminal: "agent-w1".into(),
                session: "agent-w1".into(),
                agent: Some("w1".into()),
                for_bot: None,
                at,
                cleared: false,
            },
        )
        .unwrap();
        leaf.nc.flush().unwrap();

        let rem_focus = wait_bus_event(
            &mut r,
            |e| matches!(e.event, KindedEvent::Focus(ref f) if f.host == "laptop"),
            "remote focus",
        );
        assert!(rem_focus.bus_instance.is_empty() && rem_focus.host_ver == 0);
        let rem_cf = wait_bus_event(
            &mut r,
            |e| matches!(e.event, KindedEvent::ClientFocus(ref c) if c.host == "laptop"),
            "remote client_focus",
        );
        assert!(rem_cf.bus_instance.is_empty() && rem_cf.host_ver == 0);

        // Host filter test: subscribe only to `laptop`; own-host hub events are filtered out.
        let (mut w2, mut r2) = connect_client(&sock_path);
        send_req(
            &mut w2,
            &ControlRequest {
                id: 1,
                op: ControlOp::EventsSubscribe {
                    hosts: vec!["laptop".into()],
                },
            },
        );
        assert!(read_response(&mut r2, "filtered subscribe").ok);
        publish_changed(
            &hub.nc,
            &ChangedEvent {
                host: "hub".into(),
                what: CHANGED_FRICTION.into(),
                id: "ignored".into(),
                at,
            },
        )
        .unwrap();
        hub.nc.flush().unwrap();
        publish_changed(
            &leaf.nc,
            &ChangedEvent {
                host: "laptop".into(),
                what: CHANGED_FRICTION.into(),
                id: "wanted".into(),
                at,
            },
        )
        .unwrap();
        leaf.nc.flush().unwrap();
        let got_filtered = wait_bus_event(
            &mut r2,
            |e| matches!(e.event, KindedEvent::Changed(_)),
            "filtered remote changed",
        );
        assert!(
            matches!(got_filtered.event, KindedEvent::Changed(ref c) if c.host == "laptop" && c.id == "wanted"),
            "own-host event leaked through laptop-only filter: {got_filtered:?}"
        );

        drop(w);
        drop(r);
        drop(w2);
        drop(r2);
        srv.stop();
    }

    #[test]
    fn control_sock_slow_subscriber_closing_notice_and_never_reading_client() {
        let busd = require_busd();
        let node = ControlTestNode::start_single("hub", busd);
        let sock_path = control_socket_path(&node.bus_dir);
        let lock_path = control_lock_path(&node.bus_dir);
        let small_limit = 4096usize;
        let mut cfg = node.control_cfg(small_limit);
        // Shrink server-side AF_UNIX SO_SNDBUF to mimic macOS's small (~8 KiB)
        // unix socket buffers on Linux as well, proving slow detection keys on
        // our bounded userspace queue rather than assuming large Linux buffers.
        cfg.sock_sndbuf = Some(4096);
        let mut srv = ControlServer::start_with_lock(&sock_path, Some(&lock_path), cfg).unwrap();
        let status = srv.status_handle();

        // Subtest A (M1 + L2): client stops reading while many small events
        // (~200 bytes each, far smaller than `small_limit`) saturate the kernel
        // socket buffer and overflow the 4096-byte outbound event queue. A
        // pipelined re-subscribe must NOT reset `slow_overflow`. When the
        // client resumes reading, every single line is complete, valid NDJSON
        // (no mid-line truncation) and the final line before EOF is
        // `ControlClosingEvent { reason: "slow_subscriber", limit_bytes: 4096 }`.
        let (mut w, mut r) = connect_client(&sock_path);
        shrink_rcvbuf(&w, 4096);
        send_req(
            &mut w,
            &ControlRequest {
                id: 1,
                op: ControlOp::EventsSubscribe { hosts: Vec::new() },
            },
        );
        assert!(read_response(&mut r, "slow subscribe").ok);
        let _ = wait_bus_event(
            &mut r,
            |e| matches!(e.event, KindedEvent::Connected { ref reason, .. } if reason == CONNECTED_START),
            "connected(start)",
        );

        let at = time_now();
        let mut ver = node.host_ver.host_ver();
        // Publish a first small batch (4 events, ~800 B << 4096) and wait via
        // poll(POLLIN) without reading so real event lines sit in the kernel
        // socket buffer ahead of overflow on both Linux and macOS.
        for i in 0..4u64 {
            publish_status(
                &node.nc,
                &StatusEvent {
                    host: "hub".into(),
                    agent: format!("w-init-{i}"),
                    status: "processing".into(),
                    detail: "small-payload-for-m1-overflow-test".into(),
                    at,
                    ..Default::default()
                },
            )
            .unwrap();
        }
        node.nc.flush().unwrap();
        ver += 4;
        assert_eq!(node.host_ver.wait_ver(ver, TEST_TIMEOUT), ver);
        if r.buffer().is_empty() {
            let mut pfd = libc::pollfd {
                fd: r.get_ref().as_raw_fd(),
                events: libc::POLLIN,
                revents: 0,
            };
            // SAFETY: valid 1-element pollfd on owned open socket fd.
            let rc = unsafe { libc::poll(&mut pfd, 1, TEST_TIMEOUT.as_millis() as libc::c_int) };
            assert!(
                rc > 0,
                "expected initial small events to reach client socket"
            );
        }

        let mut batch_idx = 0usize;
        while status.slow_closing_count() < 1 {
            assert!(
                batch_idx < 512,
                "expected many small events to trigger slow_closing within 512 batches"
            );
            let batch = 8u64;
            for i in 0..batch {
                publish_status(
                    &node.nc,
                    &StatusEvent {
                        host: "hub".into(),
                        agent: format!("w-{}", (batch_idx as u64) * batch + i),
                        status: "processing".into(),
                        detail: "small-payload-for-m1-overflow-test".into(),
                        at,
                        ..Default::default()
                    },
                )
                .unwrap();
            }
            node.nc.flush().unwrap();
            ver += batch;
            assert_eq!(node.host_ver.wait_ver(ver, TEST_TIMEOUT), ver);
            batch_idx += 1;
        }
        // L2: best-effort re-subscribe while overflowed (the server may already
        // have finished flushing ControlClosingEvent into the kernel buffer and
        // closed the socket, returning BrokenPipe here); in either case it must
        // NOT clear slow_overflow or produce a fresh subscribe OK reply.
        let mut resub = serde_json::to_vec(&ControlRequest {
            id: 99,
            op: ControlOp::EventsSubscribe { hosts: Vec::new() },
        })
        .unwrap();
        resub.push(b'\n');
        let _ = w.write_all(&resub);

        let mut bus_events = 0usize;
        let mut closing_ev: Option<ControlClosingEvent> = None;
        loop {
            let mut line = String::new();
            let n = r.read_line(&mut line).unwrap();
            if n == 0 {
                break;
            }
            assert!(
                line.ends_with('\n'),
                "slow subscriber received truncated line before EOF: {line:?}"
            );
            assert!(
                closing_ev.is_none(),
                "received extra frame after terminal ControlClosingEvent: {line:?}"
            );
            let v: serde_json::Value = serde_json::from_str(line.trim()).unwrap_or_else(|e| {
                panic!("corrupted JSON line from slow subscriber {line:?}: {e}")
            });
            if v.get("id").and_then(|x| x.as_u64()) == Some(99) {
                panic!("re-subscribe after slow_overflow must not succeed: {v}");
            }
            match v.get("ev").and_then(|x| x.as_str()) {
                Some(CONTROL_EV_BUS) => bus_events += 1,
                Some(CONTROL_EV_CLOSING) => {
                    closing_ev = Some(serde_json::from_value(v).unwrap());
                }
                other => panic!("unexpected frame kind {other:?}: {v}"),
            }
        }
        assert!(
            bus_events >= 2,
            "expected multiple small whole events ahead of closing notice, got {bus_events}"
        );
        let closing =
            closing_ev.expect("slow subscriber must receive ControlClosingEvent before EOF");
        assert_eq!(closing.ev, CONTROL_EV_CLOSING);
        assert_eq!(closing.reason, CONTROL_CLOSE_SLOW_SUBSCRIBER);
        assert_eq!(closing.limit_bytes, small_limit as u64);
        assert!(closing.message.contains("4096"), "{closing:?}");
        assert_eq!(status.wait_active_conns(0, TEST_TIMEOUT), 0);
        drop(w);
        drop(r);

        // Subtest B: a client that NEVER reads at all cannot stall a healthy
        // subscriber or hold `srv.stop()`, even when both clients run with
        // small (~4–8 KiB) macOS-sized kernel buffers. Each published batch
        // (8 small events, ~1.6 KiB) stays well below `small_limit` (4 KiB)
        // while the healthy subscriber drains every batch.
        let (mut stuck_w, stuck_r) = connect_client(&sock_path);
        shrink_rcvbuf(&stuck_w, 4096);
        send_req(
            &mut stuck_w,
            &ControlRequest {
                id: 1,
                op: ControlOp::EventsSubscribe { hosts: Vec::new() },
            },
        );
        let (mut ok_w, mut ok_r) = connect_client(&sock_path);
        shrink_rcvbuf(&ok_w, 4096);
        send_req(
            &mut ok_w,
            &ControlRequest {
                id: 2,
                op: ControlOp::EventsSubscribe { hosts: Vec::new() },
            },
        );
        assert!(read_response(&mut ok_r, "healthy subscribe").ok);
        let _ = wait_bus_event(
            &mut ok_r,
            |e| matches!(e.event, KindedEvent::Connected { ref reason, .. } if reason == CONNECTED_START),
            "healthy connected(start)",
        );

        let target_slow = status.slow_closing_count() + 1;
        let mut batch_b = 0usize;
        while status.slow_closing_count() < target_slow {
            assert!(batch_b < 512, "stuck client failed to trigger slow_closing");
            let batch = 8u64;
            for i in 0..batch {
                publish_status(
                    &node.nc,
                    &StatusEvent {
                        host: "hub".into(),
                        agent: format!("s-{}", (batch_b as u64) * batch + i),
                        status: "processing".into(),
                        detail: "small-payload-for-never-reader".into(),
                        at,
                        ..Default::default()
                    },
                )
                .unwrap();
            }
            node.nc.flush().unwrap();
            // Keep healthy reader draining each <2 KiB batch so its queue never overflows.
            ver += batch;
            assert_eq!(node.host_ver.wait_ver(ver, TEST_TIMEOUT), ver);
            let want_agent = format!("s-{}", (batch_b as u64) * batch + (batch - 1));
            let _ = wait_bus_event(
                &mut ok_r,
                |e| matches!(e.event, KindedEvent::Status(ref s) if s.agent == want_agent),
                "healthy drain",
            );
            batch_b += 1;
        }

        // Healthy client continues receiving new events with zero stall while
        // never-reading client stays open and unread.
        publish_changed(
            &node.nc,
            &ChangedEvent {
                host: "hub".into(),
                what: CHANGED_FRICTION.into(),
                id: "healthy-after-stuck".into(),
                at,
            },
        )
        .unwrap();
        node.nc.flush().unwrap();
        let _ = wait_bus_event(
            &mut ok_r,
            |e| matches!(e.event, KindedEvent::Changed(ref c) if c.id == "healthy-after-stuck"),
            "healthy sentinel after stuck",
        );

        drop(ok_w);
        drop(ok_r);
        // Keep `stuck_w`/`stuck_r` open across `srv.stop()`: server shutdown
        // wakes the poll loop immediately and joins without hanging.
        srv.stop();
        drop(stuck_w);
        drop(stuck_r);
    }

    #[test]
    fn control_sock_focus_set_clear_eof_autoclear_and_reclaim_safety() {
        let busd = require_busd();
        let node = ControlTestNode::start_single("hub", busd);
        let sock_path = control_socket_path(&node.bus_dir);
        let lock_path = control_lock_path(&node.bus_dir);
        let mut srv = ControlServer::start_with_lock(
            &sock_path,
            Some(&lock_path),
            node.control_cfg(DEFAULT_MAX_CONTROL_EVENT_OUT_BYTES),
        )
        .unwrap();

        // Observer subscribes to events so we deterministically see ClientFocus events.
        let (mut obs_w, mut obs_r) = connect_client(&sock_path);
        send_req(
            &mut obs_w,
            &ControlRequest {
                id: 1,
                op: ControlOp::EventsSubscribe { hosts: Vec::new() },
            },
        );
        assert!(read_response(&mut obs_r, "obs subscribe").ok);

        // 1. Client A sets focus -> stored + ClientFocus event emitted.
        let (mut a_w, mut a_r) = connect_client(&sock_path);
        send_req(
            &mut a_w,
            &ControlRequest {
                id: 10,
                op: ControlOp::FocusSet {
                    client: "wall-1".into(),
                    target_host: String::new(),
                    ns: "agents".into(),
                    terminal: "agent-worker".into(),
                    session: String::new(),
                    agent: Some("worker".into()),
                    for_bot: None,
                },
            },
        );
        let resp = read_response(&mut a_r, "focus_set A");
        assert!(resp.ok, "{resp:?}");
        assert_eq!(resp.bus_instance, node.host_ver.bus_instance());
        let stored = agent_fleet::client_focus::get(&node.store, "hub", "wall-1").unwrap();
        assert!(!stored.cleared && stored.agent.as_deref() == Some("worker"));
        let ev = wait_bus_event(
            &mut obs_r,
            |e| matches!(e.event, KindedEvent::ClientFocus(ref c) if c.client == "wall-1" && !c.cleared),
            "focus_set event",
        );
        assert_eq!(ev.bus_instance, node.host_ver.bus_instance());
        assert!(ev.host_ver > 1);

        // 2. Client A drops socket -> immediately auto-cleared in store + cleared event emitted.
        drop(a_w);
        drop(a_r);
        let clear_ev = wait_bus_event(
            &mut obs_r,
            |e| matches!(e.event, KindedEvent::ClientFocus(ref c) if c.client == "wall-1" && c.cleared),
            "eof auto-clear event",
        );
        assert_eq!(clear_ev.bus_instance, node.host_ver.bus_instance());
        let stored_after = agent_fleet::client_focus::get(&node.store, "hub", "wall-1").unwrap();
        assert!(stored_after.cleared, "focus must be cleared on EOF");

        // 3. Reclaim safety: A2 sets wall-1, B reclaims wall-1, A2 drops -> B's focus stays intact.
        let (mut a2_w, mut a2_r) = connect_client(&sock_path);
        send_req(
            &mut a2_w,
            &ControlRequest {
                id: 20,
                op: ControlOp::FocusSet {
                    client: "wall-1".into(),
                    target_host: "hub".into(),
                    ns: "agents".into(),
                    terminal: "term-a".into(),
                    session: "term-a".into(),
                    agent: None,
                    for_bot: None,
                },
            },
        );
        assert!(read_response(&mut a2_r, "focus_set A2").ok);
        let _ = wait_bus_event(
            &mut obs_r,
            |e| matches!(e.event, KindedEvent::ClientFocus(ref c) if c.terminal == "term-a"),
            "A2 focus event",
        );

        let (mut b_w, mut b_r) = connect_client(&sock_path);
        send_req(
            &mut b_w,
            &ControlRequest {
                id: 21,
                op: ControlOp::FocusSet {
                    client: "wall-1".into(),
                    target_host: "hub".into(),
                    ns: "agents".into(),
                    terminal: "term-b".into(),
                    session: "term-b".into(),
                    agent: None,
                    for_bot: None,
                },
            },
        );
        assert!(read_response(&mut b_r, "focus_set B").ok);
        let _ = wait_bus_event(
            &mut obs_r,
            |e| matches!(e.event, KindedEvent::ClientFocus(ref c) if c.terminal == "term-b"),
            "B reclaim focus event",
        );

        // Drop A2 and wait until active_conns drops from 3 (obs+A2+B) to 2 (obs+B).
        let status = srv.status_handle();
        drop(a2_w);
        drop(a2_r);
        assert_eq!(status.wait_active_conns(2, TEST_TIMEOUT), 2);

        // Publish a sentinel changed event to flush the FIFO funnel past A2's teardown;
        // assert no cleared ClientFocus for wall-1 arrived before the sentinel!
        publish_changed(
            &node.nc,
            &ChangedEvent {
                host: "hub".into(),
                what: CHANGED_FRICTION.into(),
                id: "reclaim-barrier".into(),
                at: time_now(),
            },
        )
        .unwrap();
        node.nc.flush().unwrap();
        loop {
            let v = read_json(&mut obs_r, "reclaim barrier check");
            if v.get("ev").and_then(|x| x.as_str()) == Some(CONTROL_EV_BUS) {
                let ev: ControlEvent = serde_json::from_value(v).unwrap();
                if let KindedEvent::ClientFocus(ref cf) = ev.event {
                    assert!(
                        !(cf.client == "wall-1" && cf.cleared),
                        "closing A2 clobbered B's reclaimed focus: {cf:?}"
                    );
                }
                if matches!(ev.event, KindedEvent::Changed(ref c) if c.id == "reclaim-barrier") {
                    break;
                }
            }
        }
        let still_b = agent_fleet::client_focus::get(&node.store, "hub", "wall-1").unwrap();
        assert!(
            !still_b.cleared && still_b.terminal == "term-b",
            "{still_b:?}"
        );

        // Now B closes -> wall-1 clears immediately.
        drop(b_w);
        drop(b_r);
        let _ = wait_bus_event(
            &mut obs_r,
            |e| matches!(e.event, KindedEvent::ClientFocus(ref c) if c.client == "wall-1" && c.cleared),
            "B close clears wall-1",
        );
        assert!(
            agent_fleet::client_focus::get(&node.store, "hub", "wall-1")
                .unwrap()
                .cleared
        );

        // 4. Explicit FocusClear removes ownership so subsequent EOF does not emit a second clear.
        let (mut c_w, mut c_r) = connect_client(&sock_path);
        send_req(
            &mut c_w,
            &ControlRequest {
                id: 30,
                op: ControlOp::FocusSet {
                    client: "wall-2".into(),
                    target_host: "hub".into(),
                    ns: "agents".into(),
                    terminal: "term-c".into(),
                    session: "term-c".into(),
                    agent: None,
                    for_bot: None,
                },
            },
        );
        assert!(read_response(&mut c_r, "focus_set C").ok);
        send_req(
            &mut c_w,
            &ControlRequest {
                id: 31,
                op: ControlOp::FocusClear {
                    client: "wall-2".into(),
                },
            },
        );
        assert!(read_response(&mut c_r, "focus_clear C").ok);
        let _ = wait_bus_event(
            &mut obs_r,
            |e| matches!(e.event, KindedEvent::ClientFocus(ref c) if c.client == "wall-2" && c.cleared),
            "explicit clear event",
        );
        drop(c_w);
        drop(c_r);
        assert_eq!(status.wait_active_conns(1, TEST_TIMEOUT), 1);
        publish_changed(
            &node.nc,
            &ChangedEvent {
                host: "hub".into(),
                what: CHANGED_FRICTION.into(),
                id: "post-explicit-clear".into(),
                at: time_now(),
            },
        )
        .unwrap();
        node.nc.flush().unwrap();
        loop {
            let v = read_json(&mut obs_r, "post explicit clear barrier");
            if v.get("ev").and_then(|x| x.as_str()) == Some(CONTROL_EV_BUS) {
                let ev: ControlEvent = serde_json::from_value(v).unwrap();
                if let KindedEvent::ClientFocus(ref cf) = ev.event {
                    assert!(
                        cf.client != "wall-2",
                        "redundant clear emitted on EOF after explicit FocusClear: {cf:?}"
                    );
                }
                if matches!(ev.event, KindedEvent::Changed(ref c) if c.id == "post-explicit-clear")
                {
                    break;
                }
            }
        }

        // 5. Low 5: an out-of-band CLI write (`agent focus --client`) replaces
        //    the row without a `control_owner` marker, so the earlier control
        //    connection's EOF must leave the CLI record intact.
        let (mut d_w, mut d_r) = connect_client(&sock_path);
        send_req(
            &mut d_w,
            &ControlRequest {
                id: 40,
                op: ControlOp::FocusSet {
                    client: "wall-cli".into(),
                    target_host: "hub".into(),
                    ns: "agents".into(),
                    terminal: "term-ctl".into(),
                    session: "term-ctl".into(),
                    agent: None,
                    for_bot: None,
                },
            },
        );
        assert!(read_response(&mut d_r, "focus_set D").ok);
        let _ = wait_bus_event(
            &mut obs_r,
            |e| matches!(e.event, KindedEvent::ClientFocus(ref c) if c.client == "wall-cli" && c.terminal == "term-ctl"),
            "D focus event",
        );
        agent_fleet::client_focus::set(
            &node.store,
            &ClientFocus {
                host: "hub".into(),
                target_host: "hub".into(),
                client: "wall-cli".into(),
                ns: "agents".into(),
                terminal: "term-cli".into(),
                session: "term-cli".into(),
                agent: None,
                for_bot: None,
                at: time_now(),
                cleared: false,
            },
        )
        .unwrap();
        drop(d_w);
        drop(d_r);
        assert_eq!(status.wait_active_conns(1, TEST_TIMEOUT), 1);
        publish_changed(
            &node.nc,
            &ChangedEvent {
                host: "hub".into(),
                what: CHANGED_FRICTION.into(),
                id: "post-cli-overwrite".into(),
                at: time_now(),
            },
        )
        .unwrap();
        node.nc.flush().unwrap();
        loop {
            let v = read_json(&mut obs_r, "post cli overwrite barrier");
            if v.get("ev").and_then(|x| x.as_str()) == Some(CONTROL_EV_BUS) {
                let ev: ControlEvent = serde_json::from_value(v).unwrap();
                if let KindedEvent::ClientFocus(ref cf) = ev.event {
                    assert!(
                        !(cf.client == "wall-cli" && cf.cleared),
                        "control EOF must not clear CLI-overwritten focus: {cf:?}"
                    );
                }
                if matches!(ev.event, KindedEvent::Changed(ref c) if c.id == "post-cli-overwrite") {
                    break;
                }
            }
        }
        let still_cli = agent_fleet::client_focus::get(&node.store, "hub", "wall-cli").unwrap();
        assert!(
            !still_cli.cleared && still_cli.terminal == "term-cli",
            "CLI focus record must survive control EOF: {still_cli:?}"
        );

        drop(obs_w);
        drop(obs_r);
        srv.stop();

        // 6. Low 5 startup cleanup: simulate a SIGKILL'd prior bus leaving a
        //    control-owned row alongside the CLI-owned `wall-cli` row. Starting
        //    a fresh ControlServer (new bus_instance) clears & publishes the
        //    stale control-owned row while leaving `wall-cli` untouched.
        agent_fleet::client_focus::set_control_owned(
            &node.store,
            &ClientFocus {
                host: "hub".into(),
                target_host: "hub".into(),
                client: "wall-stale".into(),
                ns: "agents".into(),
                terminal: "term-dead".into(),
                session: "term-dead".into(),
                agent: None,
                for_bot: None,
                at: time_now(),
                cleared: false,
            },
            "crashed-bus-instance:7",
        )
        .unwrap();
        let mut focus_sub =
            agent_bus::subscribe_client_focus(&node.nc, "hub", "wall-stale").unwrap();
        node.nc.flush().unwrap();

        let mut cfg_restart = node.control_cfg(DEFAULT_MAX_CONTROL_EVENT_OUT_BYTES);
        cfg_restart.host_ver = Arc::new(HostVersionState::new());
        let mut srv_restart =
            ControlServer::start_with_lock(&sock_path, Some(&lock_path), cfg_restart).unwrap();
        let (wait_ctx, _c) = Context::with_timeout(&Context::background(), TEST_TIMEOUT);
        let cleared_rec = focus_sub
            .next(&wait_ctx)
            .expect("stale control-owned focus clear must be published on startup");
        assert!(
            cleared_rec.client == "wall-stale" && cleared_rec.cleared,
            "{cleared_rec:?}"
        );
        drop(focus_sub);
        assert!(
            agent_fleet::client_focus::get(&node.store, "hub", "wall-stale")
                .unwrap()
                .cleared
        );
        let manual = agent_fleet::client_focus::get(&node.store, "hub", "wall-cli").unwrap();
        assert!(
            !manual.cleared && manual.terminal == "term-cli",
            "CLI focus record must survive bus restart cleanup: {manual:?}"
        );
        srv_restart.stop();
    }

    #[test]
    fn control_sock_half_close_and_close_with_unread_requests() {
        let busd = require_busd();
        let node = ControlTestNode::start_single("hub", busd);
        let sock_path = control_socket_path(&node.bus_dir);
        let lock_path = control_lock_path(&node.bus_dir);
        let mut srv = ControlServer::start_with_lock(
            &sock_path,
            Some(&lock_path),
            node.control_cfg(DEFAULT_MAX_CONTROL_EVENT_OUT_BYTES),
        )
        .unwrap();

        // 1. M2: Write pipelined sync (`hello`) + async (`rpc list`) requests,
        //    immediately half-close (`shutdown(SHUT_WR)`), then read both
        //    replies and EOF.
        {
            let mut sock = UnixStream::connect(&sock_path).unwrap();
            sock.set_read_timeout(Some(TEST_TIMEOUT)).unwrap();
            let mut payload = serde_json::to_vec(&ControlRequest {
                id: 1,
                op: ControlOp::Hello {
                    client: "half-close".into(),
                },
            })
            .unwrap();
            payload.push(b'\n');
            payload.extend(
                serde_json::to_vec(&ControlRequest {
                    id: 2,
                    op: ControlOp::Rpc {
                        target: String::new(),
                        rpc: OP_LIST.into(),
                        payload: None,
                    },
                })
                .unwrap(),
            );
            payload.push(b'\n');
            sock.write_all(&payload).unwrap();
            sock.shutdown(std::net::Shutdown::Write).unwrap();

            let mut reader = BufReader::new(sock);
            let r1 = read_response(&mut reader, "hello after SHUT_WR");
            assert!(r1.ok && r1.id == 1, "{r1:?}");
            let r2 = read_response(&mut reader, "rpc list after SHUT_WR");
            assert!(r2.ok && r2.id == 2, "{r2:?}");
            let mut eof = String::new();
            assert_eq!(
                reader.read_line(&mut eof).unwrap(),
                0,
                "server must close after flushing replies on SHUT_WR"
            );
        }

        // 2. M2: `events_subscribe` followed by `shutdown(SHUT_WR)` keeps
        //    streaming live events until client closes its read side.
        {
            let mut sock = UnixStream::connect(&sock_path).unwrap();
            sock.set_read_timeout(Some(TEST_TIMEOUT)).unwrap();
            send_req(
                &mut sock,
                &ControlRequest {
                    id: 10,
                    op: ControlOp::EventsSubscribe { hosts: Vec::new() },
                },
            );
            sock.shutdown(std::net::Shutdown::Write).unwrap();

            let mut reader = BufReader::new(sock);
            let sub_resp = read_response(&mut reader, "subscribe after SHUT_WR");
            assert!(sub_resp.ok && sub_resp.id == 10, "{sub_resp:?}");
            let _ = wait_bus_event(
                &mut reader,
                |e| matches!(e.event, KindedEvent::Connected { ref reason, .. } if reason == CONNECTED_START),
                "connected(start) after SHUT_WR",
            );
            publish_changed(
                &node.nc,
                &ChangedEvent {
                    host: "hub".into(),
                    what: CHANGED_FRICTION.into(),
                    id: "after-half-close".into(),
                    at: time_now(),
                },
            )
            .unwrap();
            node.nc.flush().unwrap();
            let ev = wait_bus_event(
                &mut reader,
                |e| matches!(e.event, KindedEvent::Changed(ref c) if c.id == "after-half-close"),
                "event after SHUT_WR",
            );
            assert_eq!(ev.bus_instance, node.host_ver.bus_instance());
        }

        // 3. M2: full `close()` on an accepted connection with unread buffered
        //    requests still processes every complete request line for its side
        //    effects even when replies cannot be written. Complete one `hello`
        //    first so `accept()` + macOS `getpeereid()` finish before peer
        //    `close()` (XNU returns `ENOTCONN` from `getpeereid` if a peer
        //    closes before `accept()`).
        {
            agent_fleet::client_focus::set(
                &node.store,
                &ClientFocus {
                    host: "hub".into(),
                    target_host: "hub".into(),
                    client: "wall-fire-forget".into(),
                    ns: "agents".into(),
                    terminal: "term-ff".into(),
                    session: "term-ff".into(),
                    agent: None,
                    for_bot: None,
                    at: time_now(),
                    cleared: false,
                },
            )
            .unwrap();
            let mut focus_sub =
                agent_bus::subscribe_client_focus(&node.nc, "hub", "wall-fire-forget").unwrap();
            node.nc.flush().unwrap();

            let (mut sock, mut reader) = connect_client(&sock_path);
            send_req(
                &mut sock,
                &ControlRequest {
                    id: 19,
                    op: ControlOp::Hello {
                        client: "fire-forget".into(),
                    },
                },
            );
            assert!(read_response(&mut reader, "handshake before full close").ok);
            drop(reader);

            let mut pipelined = serde_json::to_vec(&ControlRequest {
                id: 20,
                op: ControlOp::Hello {
                    client: "unreadable-reply".into(),
                },
            })
            .unwrap();
            pipelined.push(b'\n');
            pipelined.extend(
                serde_json::to_vec(&ControlRequest {
                    id: 21,
                    op: ControlOp::FocusClear {
                        client: "wall-fire-forget".into(),
                    },
                })
                .unwrap(),
            );
            pipelined.push(b'\n');
            sock.write_all(&pipelined).unwrap();
            // Full close immediately without reading any reply.
            drop(sock);

            let (wait_ctx, _c) = Context::with_timeout(&Context::background(), TEST_TIMEOUT);
            let cleared = focus_sub
                .next(&wait_ctx)
                .expect("focus_clear before immediate close must still be processed");
            assert!(
                cleared.client == "wall-fire-forget" && cleared.cleared,
                "{cleared:?}"
            );
            drop(focus_sub);
            assert!(
                agent_fleet::client_focus::get(&node.store, "hub", "wall-fire-forget")
                    .unwrap()
                    .cleared
            );
        }

        srv.stop();
    }

    #[test]
    fn control_sock_connection_cap_refuses_and_recovers() {
        let busd = require_busd();
        let node = ControlTestNode::start_single("hub", busd);
        let sock_path = control_socket_path(&node.bus_dir);
        let lock_path = control_lock_path(&node.bus_dir);
        let mut srv = ControlServer::start_with_lock(
            &sock_path,
            Some(&lock_path),
            node.control_cfg(DEFAULT_MAX_CONTROL_EVENT_OUT_BYTES),
        )
        .unwrap();
        let status = srv.status_handle();

        // Fill all 64 active slots.
        let mut held: Vec<UnixStream> = Vec::with_capacity(MAX_CONTROL_CONNS);
        for _ in 0..MAX_CONTROL_CONNS {
            let s = UnixStream::connect(&sock_path).unwrap();
            s.set_read_timeout(Some(TEST_TIMEOUT)).unwrap();
            held.push(s);
        }
        assert_eq!(
            status.wait_active_conns(MAX_CONTROL_CONNS, TEST_TIMEOUT),
            MAX_CONTROL_CONNS
        );

        // 65th connection receives a clear `too_many_connections` closing notice + EOF.
        let extra = UnixStream::connect(&sock_path).unwrap();
        // On macOS, setsockopt(SO_RCVTIMEO) returns EINVAL if the server
        // already accepted, wrote the refusal, and closed `extra`; in that
        // case the refusal + EOF are already buffered and read won't block.
        if let Err(e) = extra.set_read_timeout(Some(TEST_TIMEOUT)) {
            assert_eq!(
                e.kind(),
                io::ErrorKind::InvalidInput,
                "unexpected set_read_timeout error on cap-refused conn: {e}"
            );
        }
        let mut extra_r = BufReader::new(extra);
        let v = read_json(&mut extra_r, "cap refusal");
        let closing: ControlClosingEvent = serde_json::from_value(v).unwrap();
        assert_eq!(closing.ev, CONTROL_EV_CLOSING);
        assert_eq!(closing.reason, CONTROL_CLOSE_TOO_MANY_CONNECTIONS);
        assert!(closing.message.contains("64"), "{closing:?}");
        let mut eof = String::new();
        assert_eq!(
            extra_r.read_line(&mut eof).unwrap(),
            0,
            "EOF must follow connection-cap refusal"
        );
        drop(extra_r);

        // Closing one held connection frees a slot immediately.
        held.pop();
        assert_eq!(
            status.wait_active_conns(MAX_CONTROL_CONNS - 1, TEST_TIMEOUT),
            MAX_CONTROL_CONNS - 1
        );
        let (mut w, mut r) = connect_client(&sock_path);
        send_req(
            &mut w,
            &ControlRequest {
                id: 1,
                op: ControlOp::Hello {
                    client: "recovered".into(),
                },
            },
        );
        assert!(read_response(&mut r, "hello after freeing slot").ok);

        drop(w);
        drop(r);
        drop(held);
        srv.stop();
    }

    #[test]
    fn control_sock_remote_hub_failure_degrades_status_and_flood_stops_cleanly() {
        let busd = require_busd();
        let node = ControlTestNode::start_single("hub", busd);
        let sock_path = control_socket_path(&node.bus_dir);
        let lock_path = control_lock_path(&node.bus_dir);

        // Part 1 (L7): use a dedicated connection for ControlServer so closing
        // it unexpectedly fails `RemoteEventsHub`'s subscription.
        let nc_ctl = connect_local(&node.bus_dir, "hub").unwrap();
        let mut cfg = node.control_cfg(DEFAULT_MAX_CONTROL_EVENT_OUT_BYTES);
        cfg.nc = nc_ctl.clone();
        let mut srv = ControlServer::start_with_lock(&sock_path, Some(&lock_path), cfg).unwrap();
        let status = srv.status_handle();
        assert!(status.is_serving());
        assert_eq!(status.status_label(), "serving");

        let (mut w, mut r) = connect_client(&sock_path);
        send_req(
            &mut w,
            &ControlRequest {
                id: 1,
                op: ControlOp::EventsSubscribe { hosts: Vec::new() },
            },
        );
        assert!(read_response(&mut r, "l7 subscribe").ok);
        let _ = wait_bus_event(
            &mut r,
            |e| matches!(e.event, KindedEvent::Connected { ref reason, .. } if reason == CONNECTED_START),
            "l7 connected(start)",
        );

        nc_ctl.close();
        let dropped = wait_bus_event(
            &mut r,
            |e| matches!(e.event, KindedEvent::Connected { ref reason, .. } if reason == CONNECTED_DROPPED),
            "l7 connected(dropped)",
        );
        assert!(dropped.bus_instance.is_empty() && dropped.host_ver == 0);
        let reason = status
            .wait_degraded(TEST_TIMEOUT)
            .expect("status handle must record remote event hub failure");
        assert!(!reason.is_empty());
        assert!(!status.is_serving());
        let label = status.status_label();
        assert!(
            label.starts_with("degraded: remote events stopped: "),
            "unexpected status label: {label:?}"
        );
        let info = crate::cli::bus::BusInfo {
            control_serving: status.is_serving(),
            control_status: label.clone(),
            ..Default::default()
        };
        assert_eq!(crate::cli::bus::control_status_label(&info), label);

        drop(w);
        drop(r);
        srv.stop();

        // Part 2 (L8): a tight newline flood cannot hold off `ControlServer::stop`.
        let mut srv2 = ControlServer::start_with_lock(
            &sock_path,
            Some(&lock_path),
            node.control_cfg(DEFAULT_MAX_CONTROL_EVENT_OUT_BYTES),
        )
        .unwrap();
        let st2 = srv2.status_handle();
        let mut flood_sock = UnixStream::connect(&sock_path).unwrap();
        assert_eq!(st2.wait_active_conns(1, TEST_TIMEOUT), 1);
        let flooder = std::thread::spawn(move || {
            let chunk = vec![b'\n'; 4096];
            while flood_sock.write_all(&chunk).is_ok() {}
        });
        // Stopping the server while the client blasts bare newlines must return promptly.
        srv2.stop();
        flooder.join().unwrap();
    }

    #[test]
    fn control_sock_resubscribe_does_not_reset_slow_overflow() {
        let busd = require_busd();
        let node = ControlTestNode::start_single("hub", busd);
        let (stop_ctx, stop_cancel) = Context::with_cancel(&Context::background());
        let status = ControlStatusHandle::new(
            Arc::new(AtomicBool::new(true)),
            Arc::new((Mutex::new(0usize), Condvar::new())),
        );
        let remote_hub = Arc::new(
            RemoteEventsHub::start(&node.nc, "hub", stop_ctx.clone(), status.clone()).unwrap(),
        );
        let shared = Arc::new(ControlShared {
            own_host: "hub".into(),
            bus_dir: node.bus_dir.clone(),
            stream_socket: node
                .bus_dir
                .join("stream.sock")
                .to_string_lossy()
                .into_owned(),
            nc: node.nc.clone(),
            rpc: Arc::clone(&node.rpc),
            host_ver: Arc::clone(&node.host_ver),
            local_hub: LocalEventsHub::new(&node.funnel.fanout()),
            remote_hub: Arc::clone(&remote_hub),
            focus: FocusRegistry {
                owners: Mutex::new(HashMap::new()),
                bus_instance: node.host_ver.bus_instance().to_string(),
                own_host: "hub".into(),
                bus_dir: node.bus_dir.clone(),
                default_termd_namespace: "agents".into(),
                store: Arc::clone(&node.store),
                service: None,
                nc: node.nc.clone(),
            },
            ctx_share: None,
            serves_tasks: false,
            max_event_out_bytes: 512,
            next_conn_id: AtomicU64::new(1),
            spawn_tracker: Arc::new(SpawnTracker::new()),
            outbox_kick: Arc::new(std::sync::OnceLock::new()),
            stop_ctx: stop_ctx.clone(),
            status,
            sock_sndbuf: None,
            max_recv_bytes_per_iter: MAX_CONTROL_RECV_BYTES_PER_ITER,
            peer_caller_override: None,
            spawn_hook: None,
        });

        let (_wake_rd, wake_wr) = nonblocking_pipe().unwrap();
        let inbox = Arc::new(ConnInbox {
            mu: Mutex::new(ConnInboxState {
                rpc_replies: VecDeque::new(),
                events: VecDeque::new(),
                event_bytes: 0,
                slow_overflow: true,
                hosts_filter: None,
                own_host_subscribed: false,
                subscribed: false,
                closed: false,
                pending_spawns: 0,
            }),
            wake_wr: Arc::new(wake_wr),
            max_event_bytes: 512,
        });
        let rpc_workers = Arc::new((Mutex::new(0usize), Condvar::new()));
        let mut owned_focus = HashSet::new();
        let mut local_guard = None;
        let mut remote_guard = None;
        let mut drop_unsent = false;
        let mut out = Vec::new();
        let line = serde_json::to_vec(&ControlRequest {
            id: 42,
            op: ControlOp::EventsSubscribe { hosts: Vec::new() },
        })
        .unwrap();

        let person_caller = Arc::new(ConnPeerCaller::fixed(
            super::super::practice::PeerCaller::Person,
        ));
        dispatch_control_line(
            1,
            &line,
            &shared,
            &person_caller,
            &stop_ctx,
            &inbox,
            &rpc_workers,
            &mut owned_focus,
            &mut local_guard,
            &mut remote_guard,
            &mut drop_unsent,
            &mut out,
        );

        let unsub_line = serde_json::to_vec(&ControlRequest {
            id: 43,
            op: ControlOp::EventsUnsubscribe,
        })
        .unwrap();
        dispatch_control_line(
            1,
            &unsub_line,
            &shared,
            &person_caller,
            &stop_ctx,
            &inbox,
            &rpc_workers,
            &mut owned_focus,
            &mut local_guard,
            &mut remote_guard,
            &mut drop_unsent,
            &mut out,
        );
        assert!(
            !drop_unsent,
            "events_unsubscribe must not touch out_buf once slow_overflow is latched"
        );

        let st = inbox.mu.lock().unwrap();
        assert!(
            st.slow_overflow,
            "L2: re-subscribe must never clear slow_overflow"
        );
        assert!(
            !st.subscribed,
            "L2: re-subscribe while overflowed must not re-arm subscription"
        );
        drop(st);
        assert!(local_guard.is_none());
        assert!(remote_guard.is_none());
        assert!(out.is_empty());

        stop_cancel.cancel();
        remote_hub.join();
    }

    #[test]
    fn control_sock_half_close_does_not_drop_completed_async_rpc_reply() {
        // Part A (deterministic B1 state): worker finished pushing its reply
        // into `inbox.mu.rpc_replies` and decremented `rpc_workers` to 0 after
        // Step 1's drain on a half-closed socket. The exit check must keep the
        // connection open until `rpc_replies` is drained and flushed.
        let (server_sock, peer_sock) = UnixStream::pair().unwrap();
        configure_nosigpipe(&server_sock).unwrap();
        peer_sock.shutdown(std::net::Shutdown::Write).unwrap();

        let (_wake_rd, wake_wr) = nonblocking_pipe().unwrap();
        let inbox = ConnInbox {
            mu: Mutex::new(ConnInboxState {
                rpc_replies: VecDeque::new(),
                events: VecDeque::new(),
                event_bytes: 0,
                slow_overflow: false,
                hosts_filter: None,
                own_host_subscribed: false,
                subscribed: false,
                closed: false,
                pending_spawns: 0,
            }),
            wake_wr: Arc::new(wake_wr),
            max_event_bytes: 1024,
        };
        let rpc_workers = (Mutex::new(0usize), Condvar::new());

        inbox.push_rpc_reply(br#"{"id":2,"ok":true}"#.to_vec());
        assert!(
            !should_exit_on_read_eof(&rpc_workers, &inbox, &server_sock, false),
            "B1: must not exit on half-close while an async RPC reply sits undrained in inbox"
        );
        inbox.mu.lock().unwrap().rpc_replies.clear();
        assert!(
            should_exit_on_read_eof(&rpc_workers, &inbox, &server_sock, false),
            "may exit on half-close once in_flight == 0 and inbox rpc_replies is empty"
        );
        drop(peer_sock);
        drop(server_sock);

        // Part B (end-to-end pipelined half-close): interleave sync `hello`
        // replies with async `rpc list` calls ahead of `shutdown(SHUT_WR)`
        // across 16 connections and assert zero replies are dropped.
        let busd = require_busd();
        let node = ControlTestNode::start_single("hub", busd);
        let sock_path = control_socket_path(&node.bus_dir);
        let lock_path = control_lock_path(&node.bus_dir);
        let mut srv = ControlServer::start_with_lock(
            &sock_path,
            Some(&lock_path),
            node.control_cfg(DEFAULT_MAX_CONTROL_EVENT_OUT_BYTES),
        )
        .unwrap();

        for _ in 0..16 {
            let mut sock = UnixStream::connect(&sock_path).unwrap();
            sock.set_read_timeout(Some(TEST_TIMEOUT)).unwrap();
            let mut batch = Vec::new();
            for id in 1..=8u64 {
                let req = if id % 2 == 1 {
                    ControlRequest {
                        id,
                        op: ControlOp::Hello {
                            client: "b1".into(),
                        },
                    }
                } else {
                    ControlRequest {
                        id,
                        op: ControlOp::Rpc {
                            target: String::new(),
                            rpc: OP_LIST.into(),
                            payload: None,
                        },
                    }
                };
                batch.extend(serde_json::to_vec(&req).unwrap());
                batch.push(b'\n');
            }
            sock.write_all(&batch).unwrap();
            sock.shutdown(std::net::Shutdown::Write).unwrap();

            let mut reader = BufReader::new(sock);
            let mut seen_ids = BTreeSet::new();
            loop {
                let mut line = String::new();
                let n = reader.read_line(&mut line).unwrap();
                if n == 0 {
                    break;
                }
                let resp: ControlResponse = serde_json::from_str(line.trim()).unwrap();
                assert!(resp.ok, "{resp:?}");
                assert!(seen_ids.insert(resp.id), "duplicate reply id {}", resp.id);
            }
            let want: BTreeSet<u64> = (1..=8).collect();
            assert_eq!(seen_ids, want, "dropped async reply on half-close");
        }

        srv.stop();
    }

    #[test]
    fn control_sock_stop_wake_before_drain_does_not_park() {
        // Deterministic M2 test: trigger `stop = true` + `stop_cancel.cancel()`
        // right before `drain_fd(conn_wake_rd)` runs so `drain_fd` eats the
        // one-shot stop wake byte on a completely silent open socket. Checking
        // `stop` after `drain_fd` ensures the loop exits immediately instead
        // of parking forever in `poll(..., -1)`.
        let busd = require_busd();
        let node = ControlTestNode::start_single("hub", busd);
        let stop = Arc::new(AtomicBool::new(false));
        let (stop_ctx, stop_cancel) = Context::with_cancel(&Context::background());
        let status = ControlStatusHandle::new(
            Arc::new(AtomicBool::new(true)),
            Arc::new((Mutex::new(0usize), Condvar::new())),
        );
        let remote_hub = Arc::new(
            RemoteEventsHub::start(&node.nc, "hub", stop_ctx.clone(), status.clone()).unwrap(),
        );
        let shared = Arc::new(ControlShared {
            own_host: "hub".into(),
            bus_dir: node.bus_dir.clone(),
            stream_socket: node
                .bus_dir
                .join("stream.sock")
                .to_string_lossy()
                .into_owned(),
            nc: node.nc.clone(),
            rpc: Arc::clone(&node.rpc),
            host_ver: Arc::clone(&node.host_ver),
            local_hub: LocalEventsHub::new(&node.funnel.fanout()),
            remote_hub: Arc::clone(&remote_hub),
            focus: FocusRegistry {
                owners: Mutex::new(HashMap::new()),
                bus_instance: node.host_ver.bus_instance().to_string(),
                own_host: "hub".into(),
                bus_dir: node.bus_dir.clone(),
                default_termd_namespace: "agents".into(),
                store: Arc::clone(&node.store),
                service: None,
                nc: node.nc.clone(),
            },
            ctx_share: None,
            serves_tasks: false,
            max_event_out_bytes: DEFAULT_MAX_CONTROL_EVENT_OUT_BYTES,
            next_conn_id: AtomicU64::new(1),
            spawn_tracker: Arc::new(SpawnTracker::new()),
            outbox_kick: Arc::new(std::sync::OnceLock::new()),
            stop_ctx: stop_ctx.clone(),
            status,
            sock_sndbuf: None,
            max_recv_bytes_per_iter: MAX_CONTROL_RECV_BYTES_PER_ITER,
            peer_caller_override: None,
            spawn_hook: None,
        });

        let (server_sock, _silent_client) = UnixStream::pair().unwrap();
        let (done_tx, done_rx) = std::sync::mpsc::channel();
        let stop_hook = Arc::clone(&stop);
        let cancel_hook = stop_cancel.clone();
        let stop_conn = Arc::clone(&stop);
        let ctx_conn = stop_ctx.clone();
        let th = std::thread::spawn(move || {
            let mut fired = false;
            handle_control_conn_with_hook(1, server_sock, shared, stop_conn, ctx_conn, move || {
                if !fired {
                    fired = true;
                    stop_hook.store(true, Ordering::SeqCst);
                    cancel_hook.cancel();
                }
            });
            let _ = done_tx.send(());
        });

        done_rx
            .recv_timeout(TEST_TIMEOUT)
            .expect("M2: connection thread hung after drain_fd consumed stop wake byte");
        th.join().unwrap();
        stop_cancel.cancel();
        remote_hub.join();
    }

    #[test]
    fn control_sock_all_fanout_handles_more_than_worker_cap_peers() {
        let busd = require_busd();
        let node = ControlTestNode::start_single("hub", busd);
        let peer_count = MAX_ALL_FANOUT_PARALLELISM + 4;
        let peer_tmp = short_tempdir();
        let mut expected_peers = Vec::with_capacity(peer_count);
        for i in 1..=peer_count {
            let name = format!("peer-{i:02}");
            let pdir = peer_tmp.path().join(&name);
            std::fs::create_dir_all(&pdir).unwrap();
            let id = init_identity(&pdir, &name).unwrap();
            trust_peer(&node.bus_dir, id.public_bundle("")).unwrap();
            expected_peers.push(name);
        }

        let sock_path = control_socket_path(&node.bus_dir);
        let lock_path = control_lock_path(&node.bus_dir);
        let mut srv = ControlServer::start_with_lock(
            &sock_path,
            Some(&lock_path),
            node.control_cfg(DEFAULT_MAX_CONTROL_EVENT_OUT_BYTES),
        )
        .unwrap();

        let (mut w, mut r) = connect_client(&sock_path);
        send_req(
            &mut w,
            &ControlRequest {
                id: 1,
                op: ControlOp::Rpc {
                    target: "all".into(),
                    rpc: OP_LIST.into(),
                    payload: None,
                },
            },
        );
        let resp = read_response(&mut r, "target all >8 peers");
        assert!(resp.ok, "{resp:?}");
        let map: BTreeMap<String, ControlHostResult> =
            serde_json::from_str(resp.data.unwrap().get()).unwrap();
        assert_eq!(map.len(), peer_count + 1, "all peers + own host expected");
        assert!(map["hub"].ok, "{:?}", map["hub"]);
        for peer in &expected_peers {
            let entry = map
                .get(peer)
                .unwrap_or_else(|| panic!("missing peer {peer} in target:all map"));
            assert!(
                !entry.ok && !entry.error.is_empty(),
                "offline peer {peer} should report per-host error: {entry:?}"
            );
        }

        drop(w);
        drop(r);
        srv.stop();
    }

    #[test]
    fn control_sock_close_with_unread_requests_survives_epipe_across_chunks() {
        // Deterministically tests both close-with-unread-data states on Linux
        // and macOS with `max_recv_bytes_per_iter = 64`:
        // - Case A: peer closes BEFORE `handle_control_conn_with_hook` starts
        //   (exercises `configure_control_sock` returning `Ok(false)` on macOS
        //   `SO_NOSIGPIPE` `EINVAL`, and `EPIPE` on Linux, draining chunk 1 +
        //   chunk 2 cleanly).
        // - Case B: peer stays OPEN through setup and chunk 1 partial read,
        //   then closes right before Iteration 2 flushes `req1`'s reply
        //   (deterministically forcing a real mid-loop `EPIPE` between chunk 1
        //   and chunk 2 on both Linux and macOS).
        struct StopHubOnDrop {
            cancel: Option<CancelFn>,
            hub: Arc<RemoteEventsHub>,
        }
        impl Drop for StopHubOnDrop {
            fn drop(&mut self) {
                if let Some(c) = self.cancel.take() {
                    c.cancel();
                }
                self.hub.join();
            }
        }

        let busd = require_busd();
        let node = ControlTestNode::start_single("hub", busd);
        let stop = Arc::new(AtomicBool::new(false));
        let (stop_ctx, stop_cancel) = Context::with_cancel(&Context::background());
        let status = ControlStatusHandle::new(
            Arc::new(AtomicBool::new(true)),
            Arc::new((Mutex::new(0usize), Condvar::new())),
        );
        let remote_hub = Arc::new(
            RemoteEventsHub::start(&node.nc, "hub", stop_ctx.clone(), status.clone()).unwrap(),
        );
        let _hub_guard = StopHubOnDrop {
            cancel: Some(stop_cancel),
            hub: Arc::clone(&remote_hub),
        };
        let shared = Arc::new(ControlShared {
            own_host: "hub".into(),
            bus_dir: node.bus_dir.clone(),
            stream_socket: node
                .bus_dir
                .join("stream.sock")
                .to_string_lossy()
                .into_owned(),
            nc: node.nc.clone(),
            rpc: Arc::clone(&node.rpc),
            host_ver: Arc::clone(&node.host_ver),
            local_hub: LocalEventsHub::new(&node.funnel.fanout()),
            remote_hub: Arc::clone(&remote_hub),
            focus: FocusRegistry {
                owners: Mutex::new(HashMap::new()),
                bus_instance: node.host_ver.bus_instance().to_string(),
                own_host: "hub".into(),
                bus_dir: node.bus_dir.clone(),
                default_termd_namespace: "agents".into(),
                store: Arc::clone(&node.store),
                service: None,
                nc: node.nc.clone(),
            },
            ctx_share: None,
            serves_tasks: false,
            max_event_out_bytes: DEFAULT_MAX_CONTROL_EVENT_OUT_BYTES,
            next_conn_id: AtomicU64::new(1),
            spawn_tracker: Arc::new(SpawnTracker::new()),
            outbox_kick: Arc::new(std::sync::OnceLock::new()),
            stop_ctx: stop_ctx.clone(),
            status,
            sock_sndbuf: None,
            max_recv_bytes_per_iter: 64,
            peer_caller_override: None,
            spawn_hook: None,
        });

        let seed_focus = |client: &str| {
            agent_fleet::client_focus::set(
                &node.store,
                &ClientFocus {
                    host: "hub".into(),
                    target_host: "hub".into(),
                    client: client.into(),
                    ns: "agents".into(),
                    terminal: "term-epipe".into(),
                    session: "term-epipe".into(),
                    agent: None,
                    for_bot: None,
                    at: time_now(),
                    cleared: false,
                },
            )
            .unwrap();
        };
        let build_two_chunks = |client: &str| -> (Vec<u8>, Vec<u8>) {
            let mut req1 = serde_json::to_vec(&ControlRequest {
                id: 1,
                op: ControlOp::Hello {
                    client: "epipe-test".into(),
                },
            })
            .unwrap();
            req1.push(b'\n');
            assert!(req1.len() < 64, "req1 must fit in first 64-byte chunk");
            let mut req2 = serde_json::to_vec(&ControlRequest {
                id: 2,
                op: ControlOp::FocusClear {
                    client: client.into(),
                },
            })
            .unwrap();
            req2.push(b'\n');
            assert!(
                req1.len() + req2.len() > 64,
                "req2 must spill into second recv chunk after EPIPE on req1 reply"
            );
            (req1, req2)
        };

        // Case A: peer closes before `handle_control_conn_with_hook` starts.
        {
            seed_focus("wall-epipe-pre");
            let (req1, req2) = build_two_chunks("wall-epipe-pre");
            let (server_sock, mut client_sock) = UnixStream::pair().unwrap();
            client_sock.write_all(&req1).unwrap();
            client_sock.write_all(&req2).unwrap();
            drop(client_sock);

            let mut focus_sub =
                agent_bus::subscribe_client_focus(&node.nc, "hub", "wall-epipe-pre").unwrap();
            node.nc.flush().unwrap();

            handle_control_conn_with_hook(
                1,
                server_sock,
                Arc::clone(&shared),
                Arc::clone(&stop),
                stop_ctx.clone(),
                || {},
            );

            let (wait_ctx, _c) = Context::with_timeout(&Context::background(), TEST_TIMEOUT);
            let cleared = focus_sub
                .next(&wait_ctx)
                .expect("Case A: focus_clear after pre-start peer close must execute");
            assert!(
                cleared.client == "wall-epipe-pre" && cleared.cleared,
                "{cleared:?}"
            );
            drop(focus_sub);
            assert!(
                agent_fleet::client_focus::get(&node.store, "hub", "wall-epipe-pre")
                    .unwrap()
                    .cleared
            );
        }

        // Case B: peer stays open through setup + chunk 1 partial read, then
        // closes right before Iteration 2 flushes `req1`'s reply -> real EPIPE
        // between chunk 1 and chunk 2 on both Linux and macOS.
        {
            seed_focus("wall-epipe-mid");
            let (req1, req2) = build_two_chunks("wall-epipe-mid");
            let (server_sock, mut client_sock) = UnixStream::pair().unwrap();
            client_sock.write_all(&req1).unwrap();
            client_sock.write_all(&req2).unwrap();

            let mut focus_sub =
                agent_bus::subscribe_client_focus(&node.nc, "hub", "wall-epipe-mid").unwrap();
            node.nc.flush().unwrap();

            let mut held_client = Some(client_sock);
            let mut iter = 0usize;
            handle_control_conn_with_hook(
                2,
                server_sock,
                Arc::clone(&shared),
                Arc::clone(&stop),
                stop_ctx.clone(),
                move || {
                    iter += 1;
                    // Iter 1: client stays open while setup + poll + 64-byte chunk 1 run.
                    // Iter 2: drop client right before pre-flush tries to send req1's reply.
                    if iter == 2 {
                        held_client.take();
                    }
                },
            );

            let (wait_ctx, _c) = Context::with_timeout(&Context::background(), TEST_TIMEOUT);
            let cleared = focus_sub
                .next(&wait_ctx)
                .expect("Case B: focus_clear in second chunk after mid-loop EPIPE must execute");
            assert!(
                cleared.client == "wall-epipe-mid" && cleared.cleared,
                "{cleared:?}"
            );
            drop(focus_sub);
            assert!(
                agent_fleet::client_focus::get(&node.store, "hub", "wall-epipe-mid")
                    .unwrap()
                    .cleared
            );
        }
    }

    /// Builds a [`CtxShare`] bound to `node`'s isolated temp dir, host name,
    /// and store, with `bus_connect` explicitly forbidden so tests prove that
    /// local-only `control.sock` ops never dial `bus.sock`.
    fn node_ctx_share(node: &ControlTestNode) -> CtxShare {
        super::super::testenv::isolate();
        let mut cfg = super::super::testenv::test_config(node._dir.path());
        cfg.host = node.handler.host.clone();
        let mut ctx =
            super::super::root::Ctx::new(Box::new(std::io::sink()), Box::new(std::io::sink()));
        ctx.base_cfg = Some(cfg.clone());
        ctx.set_cfg(cfg);
        ctx.set_store(Arc::clone(&node.store));
        ctx.set_termd(Arc::new(
            crate::cli::testenv::NoTerm,
        ));
        ctx.set_bus_connect(|| {
            anyhow::bail!("bus_connect forbidden: control.sock view must borrow shared nc")
        });
        ctx.share().unwrap()
    }

    #[test]
    fn control_sock_view_returns_full_manage_view_with_peer_tasks_decisions_and_version_stamp() {
        let busd = require_busd();
        let (hub, _leaf) = start_two_node_pair(busd);

        // Seed one local agent, one local task, and one local decision on hub.
        hub.store
            .create_agent(&agent_store::Agent {
                name: "hub-lead".into(),
                session_name: "rpc-cli-hub-lead".into(),
                namespace: "agents".into(),
                backend: "claude".into(),
                ..Default::default()
            })
            .unwrap();
        let share = node_ctx_share(&hub);
        let qctx = share.quiet_ctx();
        let svc = qctx.service().unwrap();
        let caller = agent_service::TaskCaller::local("hub", "", None);
        let created = svc
            .tasks(
                &caller,
                TaskRequest::new(TaskAction::Create(agent_bus::TaskCreateRequest {
                    title: "ship view op".into(),
                    ..Default::default()
                })),
            )
            .unwrap();
        let task_id = match created {
            TaskReply::Item(it) => it.id,
            other => panic!("unexpected create reply: {other:?}"),
        };
        let asked = svc
            .tasks(
                &caller,
                TaskRequest::new(TaskAction::DecideAsk(agent_bus::DecisionAskRequest {
                    item_id: task_id.clone(),
                    question: "use control.sock view?".into(),
                    ..Default::default()
                })),
            )
            .unwrap();
        let decision_id = match asked {
            TaskReply::Decision(d) => d.id,
            other => panic!("unexpected decide ask reply: {other:?}"),
        };

        // Bump hub's host_ver so the stamped version is non-default.
        hub.host_ver.bump();
        let expected_inst = hub.host_ver.bus_instance().to_string();
        let expected_ver = hub.host_ver.host_ver();

        // Replace hub's stub RpcServer with the real bus_handler so local
        // HostView runs through RpcServer::dispatch_local_with_slot(OP_MANAGE)
        // + ReplyCache + local_host_with_version, matching production serve_bus.
        hub.rpc.stop();
        let real_handler = Arc::new(
            super::super::remote_ops::bus_handler_with_restart_and_version(
                &qctx,
                None,
                Some(Arc::clone(&hub.host_ver)),
            )
            .unwrap(),
        );
        let real_rpc = Arc::new(serve_rpc(&hub.nc, "hub", real_handler, ALL_OPS).unwrap());

        let sock_path = control_socket_path(&hub.bus_dir);
        let lock_path = control_lock_path(&hub.bus_dir);
        let mut cfg = hub.control_cfg(DEFAULT_MAX_CONTROL_EVENT_OUT_BYTES);
        cfg.rpc = Arc::clone(&real_rpc);
        cfg.ctx_share = Some(share);
        cfg.serves_tasks = true;
        let mut srv = ControlServer::start_with_lock(&sock_path, Some(&lock_path), cfg).unwrap();

        let (mut w, mut r) = connect_client(&sock_path);

        // 1. Full view with sliced host + fleet slices (`agents, tasks, decisions`).
        let view_req = ManageViewRequest {
            manage: agent_wire::ManageRequest {
                only: vec![
                    agent_wire::Slice::Agents,
                    agent_wire::Slice::Tasks,
                    agent_wire::Slice::Decisions,
                ],
                ..Default::default()
            },
            hosts: Vec::new(),
            local: false,
        };
        send_req(
            &mut w,
            &ControlRequest {
                id: 1,
                op: ControlOp::Rpc {
                    target: String::new(),
                    rpc: OP_VIEW.into(),
                    payload: Some(serde_json::to_value(&view_req).unwrap()),
                },
            },
        );
        let resp = read_response(&mut r, "full view");
        assert!(resp.ok, "{resp:?}");
        assert_eq!(resp.bus_instance, expected_inst);
        assert_eq!(resp.host_ver, expected_ver);
        let view: agent_wire::ManageView = serde_json::from_str(resp.data.unwrap().get()).unwrap();
        assert_eq!(view.host, "hub");
        assert_eq!(
            view.hosts.len(),
            3,
            "expected hub + laptop + offline: {:?}",
            view.hosts
        );
        let hub_hv = view.hosts.iter().find(|h| h.host == "hub").unwrap();
        assert!(hub_hv.reachable);
        assert_eq!(hub_hv.bus_instance, expected_inst);
        assert_eq!(hub_hv.host_ver, expected_ver);
        assert!(hub_hv.agents.iter().any(|a| a.name == "hub-lead"));
        let leaf_hv = view.hosts.iter().find(|h| h.host == "laptop").unwrap();
        assert!(leaf_hv.reachable, "{leaf_hv:?}");
        assert!(leaf_hv.agents.iter().any(|a| a.name == "worker-laptop"));
        assert!(
            leaf_hv.history.is_empty(),
            "retain_slices must trim unrequested peer slices: {:?}",
            leaf_hv.history
        );
        assert_eq!(leaf_hv.slices, vec![agent_wire::Slice::Agents]);
        let offline_hv = view.hosts.iter().find(|h| h.host == "offline").unwrap();
        assert!(!offline_hv.reachable && !offline_hv.error.is_empty());
        assert_eq!(view.tasks_host, "hub");
        assert!(view.tasks_error.is_empty(), "{}", view.tasks_error);
        assert!(view.decisions_error.is_empty(), "{}", view.decisions_error);
        assert!(view.tasks.iter().any(|t| t.id == task_id));
        assert!(view.decisions.iter().any(|d| d.id == decision_id));

        // 2. Per-host re-read (`hosts: ["laptop"]`, `only: [Agents]`) covers Effect::ReadHosts.
        let peer_only_req = ManageViewRequest {
            manage: agent_wire::ManageRequest {
                only: vec![agent_wire::Slice::Agents],
                ..Default::default()
            },
            hosts: vec!["laptop".into()],
            local: false,
        };
        send_req(
            &mut w,
            &ControlRequest {
                id: 2,
                op: ControlOp::Rpc {
                    target: "HUB".into(), // explicit local host spelling allowed
                    rpc: OP_VIEW.into(),
                    payload: Some(serde_json::to_value(&peer_only_req).unwrap()),
                },
            },
        );
        let resp = read_response(&mut r, "peer-only view");
        assert!(resp.ok, "{resp:?}");
        let view: agent_wire::ManageView = serde_json::from_str(resp.data.unwrap().get()).unwrap();
        assert_eq!(view.hosts.len(), 1);
        assert_eq!(view.hosts[0].host, "laptop");
        assert!(view.tasks.is_empty() && view.tasks_host.is_empty());

        // 3. `local: true` skips peers and fleet queries when `only` is empty.
        let local_req = ManageViewRequest {
            manage: agent_wire::ManageRequest::default(),
            hosts: Vec::new(),
            local: true,
        };
        send_req(
            &mut w,
            &ControlRequest {
                id: 3,
                op: ControlOp::Rpc {
                    target: String::new(),
                    rpc: OP_VIEW.into(),
                    payload: Some(serde_json::to_value(&local_req).unwrap()),
                },
            },
        );
        let resp = read_response(&mut r, "local-only view");
        assert!(resp.ok, "{resp:?}");
        let view: agent_wire::ManageView = serde_json::from_str(resp.data.unwrap().get()).unwrap();
        assert_eq!(view.hosts.len(), 1);
        assert_eq!(view.hosts[0].host, "hub");
        assert!(view.tasks_host.is_empty());

        // 4. `local: true` with non-empty `hosts` fails cleanly.
        send_req(
            &mut w,
            &ControlRequest {
                id: 4,
                op: ControlOp::Rpc {
                    target: String::new(),
                    rpc: OP_VIEW.into(),
                    payload: Some(serde_json::json!({"local": true, "hosts": ["laptop"]})),
                },
            },
        );
        let resp = read_response(&mut r, "local+hosts conflict");
        assert!(!resp.ok);
        assert!(
            resp.error.contains("local") && resp.error.contains("hosts"),
            "{}",
            resp.error
        );

        // 5. Non-local targets ("all", "tasks", "laptop") are rejected as local-only.
        for (req_id, bad_target) in [(5, "all"), (6, "tasks"), (7, "laptop")] {
            send_req(
                &mut w,
                &ControlRequest {
                    id: req_id,
                    op: ControlOp::Rpc {
                        target: bad_target.into(),
                        rpc: OP_VIEW.into(),
                        payload: None,
                    },
                },
            );
            let resp = read_response(&mut r, "reject non-local target");
            assert!(!resp.ok, "target {bad_target:?} must be rejected");
            assert!(
                resp.error.contains("local-only"),
                "expected local-only error for {bad_target:?}: {}",
                resp.error
            );
        }

        // 6. L4 equivalence: CLI `assemble_view(..., live_bus: None)` on the
        //    same fixture produces an identical ManageView (ignoring `at` and
        //    the control.sock-only local version stamp).
        let eq_req = ManageViewRequest {
            manage: agent_wire::ManageRequest {
                sessions: DEFAULT_VIEW_SESSIONS,
                usage_budget_ms: DEFAULT_VIEW_USAGE_BUDGET_MS,
                only: vec![
                    agent_wire::Slice::Agents,
                    agent_wire::Slice::Tasks,
                    agent_wire::Slice::Decisions,
                ],
                ..Default::default()
            },
            hosts: Vec::new(),
            local: false,
        };
        send_req(
            &mut w,
            &ControlRequest {
                id: 8,
                op: ControlOp::Rpc {
                    target: String::new(),
                    rpc: OP_VIEW.into(),
                    payload: Some(serde_json::to_value(&eq_req).unwrap()),
                },
            },
        );
        let op_resp = read_response(&mut r, "equivalence op view");
        assert!(op_resp.ok, "{op_resp:?}");
        let mut op_view: agent_wire::ManageView =
            serde_json::from_str(op_resp.data.unwrap().get()).unwrap();

        let mut cli_cfg = super::super::testenv::test_config(hub._dir.path());
        cli_cfg.host = "hub".into();
        let mut cli_ctx =
            super::super::root::Ctx::new(Box::new(std::io::sink()), Box::new(std::io::sink()));
        cli_ctx.base_cfg = Some(cli_cfg.clone());
        cli_ctx.set_cfg(cli_cfg);
        cli_ctx.set_store(Arc::clone(&hub.store));
        cli_ctx.set_termd(Arc::new(
            crate::cli::testenv::NoTerm,
        ));
        let hub_bus_dir = hub.bus_dir.clone();
        cli_ctx.set_bus_connect(move || connect_local(&hub_bus_dir, "hub"));
        // Seed bus settings so CLI `local_holds_task_store` sees hub as task store.
        std::fs::write(
            hub.bus_dir.join("settings.json"),
            serde_json::json!({
                "task_store": true,
                "remote_ops": ALL_OPS,
            })
            .to_string(),
        )
        .unwrap();
        let mut cli_view = super::super::manage::assemble_view(&cli_ctx, &eq_req, None, None)
            .expect("CLI assemble_view");
        assert_eq!(op_view.hosts[0].bus_instance, expected_inst);
        assert_eq!(op_view.hosts[0].host_ver, expected_ver);
        op_view.at.clear();
        cli_view.at.clear();
        op_view.hosts[0].bus_instance.clear();
        op_view.hosts[0].host_ver = 0;
        assert_eq!(
            cli_view, op_view,
            "CLI assemble_view and control.sock view must match structurally"
        );

        // 7. L1: whitespace-only `--host` is NOT trimmed and still fails validate_host.
        let ws_err = super::super::manage::assemble_view(
            &cli_ctx,
            &ManageViewRequest::default(),
            Some("   "),
            None,
        )
        .unwrap_err();
        assert!(
            format!("{ws_err:#}").contains("invalid host")
                || format!("{ws_err:#}").contains("host"),
            "unexpected whitespace --host error: {ws_err:#}"
        );

        drop(w);
        drop(r);
        srv.stop();
        real_rpc.stop();
    }

    #[test]
    fn control_sock_view_leaf_merges_remote_task_stores_and_preserves_live_conn() {
        let busd = require_busd();
        let (hub, leaf) = start_two_node_pair(busd);

        // First: no host advertises serves/tasks -> leaf view succeeds with
        // tasks_error and decisions_error populated.
        let leaf_share = node_ctx_share(&leaf);
        let sock_path = control_socket_path(&leaf.bus_dir);
        let lock_path = control_lock_path(&leaf.bus_dir);
        let mut cfg = leaf.control_cfg(DEFAULT_MAX_CONTROL_EVENT_OUT_BYTES);
        cfg.ctx_share = Some(leaf_share);
        cfg.serves_tasks = false;
        let mut srv = ControlServer::start_with_lock(&sock_path, Some(&lock_path), cfg).unwrap();

        let (mut w, mut r) = connect_client(&sock_path);
        send_req(
            &mut w,
            &ControlRequest {
                id: 1,
                op: ControlOp::Rpc {
                    target: String::new(),
                    rpc: OP_VIEW.into(),
                    payload: Some(serde_json::json!({"only": ["tasks", "decisions"]})),
                },
            },
        );
        let resp = read_response(&mut r, "view without task store");
        assert!(resp.ok, "{resp:?}");
        let view: agent_wire::ManageView = serde_json::from_str(resp.data.unwrap().get()).unwrap();
        assert!(view.tasks_host.is_empty());
        assert!(!view.tasks_error.is_empty(), "expected tasks_error");
        assert!(!view.decisions_error.is_empty(), "expected decisions_error");

        // Now advertise serves/tasks on hub, and wait deterministically on leaf's
        // liveliness subscription before calling view.
        let mut serves_sub = leaf
            .nc
            .follow_alive(&subject_serves("hub", OP_TASKS))
            .unwrap();
        leaf.nc.flush().unwrap();
        let _hub_serves_tasks = hub
            .nc
            .declare_alive(&subject_serves("hub", OP_TASKS))
            .unwrap();
        hub.nc.flush().unwrap();
        let (wait_ctx, _wc) = Context::with_timeout(&Context::background(), TEST_TIMEOUT);
        loop {
            let m = serves_sub
                .next_msg_ctx(&wait_ctx)
                .expect("leaf must see hub serves/tasks liveliness");
            if !m.is_delete() {
                break;
            }
        }
        drop(serves_sub);

        // Leaf calls `view` (borrowing shared `nc`, zero `bus.sock` reconnects).
        send_req(
            &mut w,
            &ControlRequest {
                id: 2,
                op: ControlOp::Rpc {
                    target: String::new(),
                    rpc: OP_VIEW.into(),
                    payload: Some(serde_json::json!({"only": ["agents", "tasks", "decisions"]})),
                },
            },
        );
        let resp = read_response(&mut r, "leaf view with remote task store");
        assert!(resp.ok, "{resp:?}");
        let view: agent_wire::ManageView = serde_json::from_str(resp.data.unwrap().get()).unwrap();
        assert_eq!(view.host, "laptop");
        assert_eq!(view.tasks_host, "hub");
        assert!(view.tasks_error.is_empty(), "{}", view.tasks_error);
        assert!(view.decisions_error.is_empty(), "{}", view.decisions_error);
        assert!(view.tasks.iter().any(|t| t.id == "hub-t1"));
        assert!(view.decisions.iter().any(|d| d.id == "hub-d1"));

        // Subsequent remote RPC over the same control server MUST still succeed,
        // proving `assemble_view` never called `Conn::close()` on borrowed `nc`.
        send_req(
            &mut w,
            &ControlRequest {
                id: 3,
                op: ControlOp::Rpc {
                    target: "hub".into(),
                    rpc: OP_LIST.into(),
                    payload: None,
                },
            },
        );
        let resp = read_response(&mut r, "post-view remote RPC on shared nc");
        assert!(resp.ok, "shared nc must remain alive after view: {resp:?}");

        drop(w);
        drop(r);
        srv.stop();
    }

    #[test]
    fn control_sock_view_is_strictly_local_not_in_all_ops_acls_or_remote_rpc() {
        // Zenoh hub & leaf ACLs never allow any local-only op.
        let peer = agent_bus::zconfig::LinkPeer {
            host: "laptop-2".into(),
            cn: "laptop-2".into(),
            cert_pem: String::new(),
        };
        let all_ops_vec: Vec<String> = ALL_OPS.iter().map(|s| (*s).to_string()).collect();
        let hub_acl_json = serde_json::to_string(&agent_bus::zconfig::hub_acl(
            "workstation",
            std::slice::from_ref(&peer),
            &all_ops_vec,
        ))
        .unwrap();
        let leaf_acl_json = serde_json::to_string(&agent_bus::zconfig::leaf_acl(
            "laptop-2",
            &peer,
            &all_ops_vec,
        ))
        .unwrap();
        for &op in LOCAL_ONLY_OPS {
            assert!(!ALL_OPS.contains(&op), "{op} must not be in ALL_OPS");
            assert!(
                !agent_bus::DEFAULT_REMOTE_OPS.contains(&op),
                "{op} must not be in DEFAULT_REMOTE_OPS"
            );
            assert!(
                !CONTROL_ALL_TARGET_OPS.contains(&op),
                "{op} must not be in CONTROL_ALL_TARGET_OPS"
            );
            assert!(
                !agent_bus::is_registered_rpc_op(op),
                "{op} must not be in RPC_OPS"
            );
            let needle = format!("/rpc/{op}");
            assert!(
                !hub_acl_json.contains(&needle),
                "hub_acl must not contain {needle}: {hub_acl_json}"
            );
            assert!(
                !leaf_acl_json.contains(&needle),
                "leaf_acl must not contain {needle}: {leaf_acl_json}"
            );
        }

        // Live two-node proof (L3): a remote peer sending a Zenoh RPC query for
        // every local-only op fails IMMEDIATELY (unanswered / ACL-denied, NOT a
        // 10s deadline timeout).
        let busd = require_busd();
        let (hub, leaf) = start_two_node_pair(busd);
        let sock_path = control_socket_path(&hub.bus_dir);
        let lock_path = control_lock_path(&hub.bus_dir);
        let mut cfg = hub.control_cfg(DEFAULT_MAX_CONTROL_EVENT_OUT_BYTES);
        cfg.ctx_share = Some(node_ctx_share(&hub));
        cfg.serves_tasks = true;
        let mut srv = ControlServer::start_with_lock(&sock_path, Some(&lock_path), cfg).unwrap();

        let (mut w, mut r) = connect_client(&sock_path);
        let mut next_id = 1u64;
        for &op in LOCAL_ONLY_OPS {
            for bad_target in ["all", "tasks", "laptop"] {
                send_req(
                    &mut w,
                    &ControlRequest {
                        id: next_id,
                        op: ControlOp::Rpc {
                            target: bad_target.into(),
                            rpc: op.into(),
                            payload: None,
                        },
                    },
                );
                let resp = read_response(&mut r, "reject non-local target");
                assert!(!resp.ok, "{op} with target {bad_target:?} must fail");
                assert!(
                    resp.error.contains("local-only"),
                    "{op} with target {bad_target:?}: {}",
                    resp.error
                );
                next_id += 1;
            }
        }
        drop(w);
        drop(r);

        let client = RpcClient::new(leaf.nc.clone(), Duration::from_secs(10));
        for &op in LOCAL_ONLY_OPS {
            let (bctx, _cancel) =
                Context::with_timeout(&Context::background(), Duration::from_secs(10));
            let t0 = std::time::Instant::now();
            let remote_res = client.call_raw(&bctx, "hub", op, b"{}");
            let elapsed = t0.elapsed();
            let err = remote_res.expect_err(&format!(
                "remote peer Zenoh query for local-only op {op} must fail"
            ));
            assert!(
                agent_bus::is_unanswered(&err),
                "expected immediate unanswered refusal for {op}, got: {err:#}"
            );
            assert!(
                !agent_bus::is_deadline_exceeded(&err) && elapsed < Duration::from_secs(5),
                "local-only op {op} timed out ({elapsed:?}) instead of immediate refusal: {err:#}"
            );
        }

        srv.stop();
    }

    #[test]
    fn control_sock_view_bounds_hosts_pool_shared_local_budget_defaults_and_reply_cap() {
        let busd = require_busd();
        let node = ControlTestNode::start_single("hub", busd);

        // M3: `RpcServer::acquire_local_slot()` and `dispatch_local` share the
        // exact same `MAX_LOCAL_IN_FLIGHT` (32) budget.
        {
            let mut guards = Vec::with_capacity(agent_bus::MAX_LOCAL_IN_FLIGHT);
            for _ in 0..agent_bus::MAX_LOCAL_IN_FLIGHT {
                guards.push(node.rpc.acquire_local_slot().unwrap());
            }
            let slot_err = node
                .rpc
                .acquire_local_slot()
                .err()
                .expect("33rd slot must fail");
            assert!(slot_err.contains("busy"), "{slot_err}");
            let dispatch_err = node
                .rpc
                .dispatch_local(&Context::background(), OP_LIST, b"{}")
                .unwrap_err();
            assert!(dispatch_err.contains("busy"), "{dispatch_err}");
            drop(guards);
            // After releasing guards, local dispatch succeeds again.
            assert!(
                node.rpc
                    .dispatch_local(&Context::background(), OP_LIST, b"{}")
                    .is_ok()
            );
        }

        // M4 reply cap helper advises narrowing `only`, `sessions`, or `history`.
        assert!(check_view_reply_limit(1024, MAX_CONTROL_RESP_LINE).is_ok());
        let cap_err =
            check_view_reply_limit(MAX_CONTROL_RESP_LINE, MAX_CONTROL_RESP_LINE).unwrap_err();
        assert!(
            cap_err.contains("only") && cap_err.contains("sessions") && cap_err.contains("history"),
            "{cap_err}"
        );

        let sock_path = control_socket_path(&node.bus_dir);
        let lock_path = control_lock_path(&node.bus_dir);
        let mut cfg = node.control_cfg(DEFAULT_MAX_CONTROL_EVENT_OUT_BYTES);
        cfg.ctx_share = Some(node_ctx_share(&node));
        let mut srv = ControlServer::start_with_lock(&sock_path, Some(&lock_path), cfg).unwrap();

        let (mut w, mut r) = connect_client(&sock_path);

        // M4 + L5 + M3 cache: calling `view` with `{}` defaults `sessions` to 200
        // and `usage_budget_ms` to 2000, routes local HostView through
        // `RpcServer::dispatch_local_with_slot(OP_MANAGE)`, and hits the cache
        // on the second identical call.
        send_req(
            &mut w,
            &ControlRequest {
                id: 1,
                op: ControlOp::Rpc {
                    target: String::new(),
                    rpc: OP_VIEW.into(),
                    payload: Some(serde_json::json!({"local": true})),
                },
            },
        );
        let r1 = read_response(&mut r, "view defaults + cache miss");
        assert!(r1.ok, "{r1:?}");
        assert_eq!(node.handler.manage_calls.load(Ordering::SeqCst), 1);
        let seen_req = node
            .handler
            .last_manage_req
            .lock()
            .unwrap()
            .clone()
            .unwrap();
        assert_eq!(seen_req.sessions, DEFAULT_VIEW_SESSIONS);
        assert_eq!(seen_req.usage_budget_ms, DEFAULT_VIEW_USAGE_BUDGET_MS);
        assert_eq!(seen_req.history, agent_wire::DEFAULT_HISTORY);
        assert_eq!(seen_req.stale_days, agent_wire::DEFAULT_STALE_DAYS);

        // Repeat identical call -> served from OP_MANAGE ReplyCache (no 2nd call).
        send_req(
            &mut w,
            &ControlRequest {
                id: 2,
                op: ControlOp::Rpc {
                    target: String::new(),
                    rpc: OP_VIEW.into(),
                    payload: Some(serde_json::json!({"local": true})),
                },
            },
        );
        let r2 = read_response(&mut r, "view cache hit");
        assert!(r2.ok, "{r2:?}");
        assert_eq!(
            node.handler.manage_calls.load(Ordering::SeqCst),
            1,
            "second identical view must hit OP_MANAGE ReplyCache"
        );

        // `fresh: true` bypasses cache.
        send_req(
            &mut w,
            &ControlRequest {
                id: 3,
                op: ControlOp::Rpc {
                    target: String::new(),
                    rpc: OP_VIEW.into(),
                    payload: Some(serde_json::json!({"local": true, "fresh": true})),
                },
            },
        );
        let r3 = read_response(&mut r, "view fresh bypass");
        assert!(r3.ok, "{r3:?}");
        assert_eq!(node.handler.manage_calls.load(Ordering::SeqCst), 2);

        // M2: `hosts.len() > MAX_VIEW_HOSTS` (65) is refused clearly.
        let too_many: Vec<String> = (1..=super::super::manage::MAX_VIEW_HOSTS + 1)
            .map(|i| format!("peer-{i:02}"))
            .collect();
        send_req(
            &mut w,
            &ControlRequest {
                id: 4,
                op: ControlOp::Rpc {
                    target: String::new(),
                    rpc: OP_VIEW.into(),
                    payload: Some(serde_json::json!({"hosts": too_many, "only": ["agents"]})),
                },
            },
        );
        let r4 = read_response(&mut r, "view too many hosts");
        assert!(!r4.ok);
        assert!(
            r4.error.contains("too many hosts") && r4.error.contains("64"),
            "{}",
            r4.error
        );

        // M2: `hosts` with >8 peers runs through the bounded worker pool and
        // preserves exact requested order.
        let twelve: Vec<String> = (1..=12).map(|i| format!("peer-{i:02}")).collect();
        send_req(
            &mut w,
            &ControlRequest {
                id: 5,
                op: ControlOp::Rpc {
                    target: String::new(),
                    rpc: OP_VIEW.into(),
                    payload: Some(serde_json::json!({"hosts": twelve, "only": ["agents"]})),
                },
            },
        );
        let r5 = read_response(&mut r, "view 12 peers pooled");
        assert!(r5.ok, "{r5:?}");
        let view: agent_wire::ManageView = serde_json::from_str(r5.data.unwrap().get()).unwrap();
        let got_hosts: Vec<String> = view.hosts.into_iter().map(|h| h.host).collect();
        assert_eq!(
            got_hosts, twelve,
            "bounded worker pool must preserve host order"
        );

        drop(w);
        drop(r);
        srv.stop();
    }

    #[test]
    fn control_sock_manage_backup_and_prune_round_trip_and_bump_host_ver() {
        let busd = require_busd();
        let node = ControlTestNode::start_single("hub", busd);

        // Seed one old command_log record (>60d ago) so prune has real rows to delete.
        let old_dt = chrono::Utc::now() - chrono::Duration::days(60);
        let old_ts = agent_store::Time::parse_rfc3339(&old_dt.to_rfc3339()).unwrap();
        let mut old_cmd = agent_store::CommandRecord {
            id: 0,
            started_at: old_ts,
            duration_ms: 5,
            host: "hub".into(),
            agent: String::new(),
            parent: String::new(),
            cwd: "/tmp".into(),
            args: vec!["list".into()],
            exit_code: 0,
            error: String::new(),
            build: String::new(),
        };
        node.store.log_command(&mut old_cmd).unwrap();
        assert_eq!(
            node.store
                .list_commands(&agent_store::CommandFilter::default())
                .unwrap()
                .len(),
            1
        );

        let sock_path = control_socket_path(&node.bus_dir);
        let lock_path = control_lock_path(&node.bus_dir);
        let mut cfg = node.control_cfg(DEFAULT_MAX_CONTROL_EVENT_OUT_BYTES);
        cfg.ctx_share = Some(node_ctx_share(&node));
        let mut srv = ControlServer::start_with_lock(&sock_path, Some(&lock_path), cfg).unwrap();

        let (mut w, mut r) = connect_client(&sock_path);
        send_req(
            &mut w,
            &ControlRequest {
                id: 1,
                op: ControlOp::EventsSubscribe {
                    hosts: vec!["hub".into()],
                },
            },
        );
        let sub_resp = read_response(&mut r, "events_subscribe");
        assert!(sub_resp.ok);
        let ver0 = sub_resp.host_ver;

        // Prime OP_MANAGE cache once before mutations.
        send_req(
            &mut w,
            &ControlRequest {
                id: 2,
                op: ControlOp::Rpc {
                    target: String::new(),
                    rpc: OP_MANAGE.into(),
                    payload: Some(serde_json::json!({})),
                },
            },
        );
        let m1 = loop {
            let v = read_json(&mut r, "prime manage cache");
            if v.get("id").and_then(|x| x.as_u64()) == Some(2) {
                break serde_json::from_value::<ControlResponse>(v).unwrap();
            }
        };
        assert!(m1.ok);
        assert_eq!(node.handler.manage_calls.load(Ordering::SeqCst), 1);

        // 1. manage_backup creates backup file, returns structured Backup, bumps host_ver.
        send_req(
            &mut w,
            &ControlRequest {
                id: 3,
                op: ControlOp::Rpc {
                    target: String::new(),
                    rpc: OP_MANAGE_BACKUP.into(),
                    payload: Some(serde_json::json!({"keep": 0})),
                },
            },
        );
        let mut backup_resp: Option<ControlResponse> = None;
        let mut backup_ev: Option<ControlEvent> = None;
        while backup_resp.is_none() || backup_ev.is_none() {
            let v = read_json(&mut r, "backup resp/event");
            if v.get("ev").and_then(|x| x.as_str()) == Some(CONTROL_EV_BUS) {
                let ev: ControlEvent = serde_json::from_value(v).unwrap();
                if matches!(&ev.event, KindedEvent::Changed(c) if c.what == agent_bus::CHANGED_DATA)
                {
                    backup_ev = Some(ev);
                }
            } else if v.get("id").and_then(|x| x.as_u64()) == Some(3) {
                backup_resp = Some(serde_json::from_value(v).unwrap());
            }
        }
        let resp = backup_resp.unwrap();
        assert!(resp.ok, "{resp:?}");
        let b: agent_wire::ManageBackupResponse =
            serde_json::from_str(resp.data.unwrap().get()).unwrap();
        assert!(
            Path::new(&b.backup.path).exists(),
            "backup file missing: {}",
            b.backup.path
        );
        assert!(b.backup.bytes > 0);
        assert!(b.output.contains("Backed up to"), "{}", b.output);
        let ver1 = backup_ev.unwrap().host_ver;
        assert!(ver1 > ver0, "expected host_ver bump: {ver0} -> {ver1}");

        // 1b. L3: manage_prune omitting `dry_run` (or omitting payload) is refused.
        for (req_id, payload) in [
            (40u64, Some(serde_json::json!({"older_than": "30d"}))),
            (41u64, None),
        ] {
            send_req(
                &mut w,
                &ControlRequest {
                    id: req_id,
                    op: ControlOp::Rpc {
                        target: String::new(),
                        rpc: OP_MANAGE_PRUNE.into(),
                        payload,
                    },
                },
            );
            let bad = loop {
                let v = read_json(&mut r, "prune missing dry_run");
                if v.get("id").and_then(|x| x.as_u64()) == Some(req_id) {
                    break serde_json::from_value::<ControlResponse>(v).unwrap();
                }
            };
            assert!(!bad.ok, "omitted dry_run must be refused: {bad:?}");
            assert!(
                bad.error.contains("dry_run"),
                "expected dry_run error, got: {}",
                bad.error
            );
        }

        // 2. manage_prune dry_run previews without deleting rows or bumping host_ver.
        send_req(
            &mut w,
            &ControlRequest {
                id: 4,
                op: ControlOp::Rpc {
                    target: String::new(),
                    rpc: OP_MANAGE_PRUNE.into(),
                    payload: Some(serde_json::json!({"older_than": "30d", "dry_run": true})),
                },
            },
        );
        let dry_resp = loop {
            let v = read_json(&mut r, "prune dry_run");
            if v.get("id").and_then(|x| x.as_u64()) == Some(4) {
                break serde_json::from_value::<ControlResponse>(v).unwrap();
            }
        };
        assert!(dry_resp.ok, "{dry_resp:?}");
        let dry: agent_wire::ManagePruneResponse =
            serde_json::from_str(dry_resp.data.unwrap().get()).unwrap();
        assert!(dry.dry_run);
        assert_eq!(dry.total_rows, 1);
        assert!(dry.backup.is_none());
        assert!(dry.output.contains("Would delete"), "{}", dry.output);
        assert_eq!(
            node.store
                .list_commands(&agent_store::CommandFilter::default())
                .unwrap()
                .len(),
            1,
            "dry_run must not delete rows"
        );
        assert_eq!(
            node.host_ver.host_ver(),
            ver1,
            "dry_run must not bump host_ver"
        );

        // Prime manage cache again before real prune so we can prove invalidation.
        send_req(
            &mut w,
            &ControlRequest {
                id: 5,
                op: ControlOp::Rpc {
                    target: String::new(),
                    rpc: OP_MANAGE.into(),
                    payload: Some(serde_json::json!({})),
                },
            },
        );
        let _ = loop {
            let v = read_json(&mut r, "manage cache pre-prune");
            if v.get("id").and_then(|x| x.as_u64()) == Some(5) {
                break serde_json::from_value::<ControlResponse>(v).unwrap();
            }
        };
        let calls_before_prune = node.handler.manage_calls.load(Ordering::SeqCst);

        // 3. Real manage_prune deletes old row, creates pre-prune backup,
        //    invalidates manage cache, and publishes CHANGED_DATA.
        send_req(
            &mut w,
            &ControlRequest {
                id: 6,
                op: ControlOp::Rpc {
                    target: String::new(),
                    rpc: OP_MANAGE_PRUNE.into(),
                    payload: Some(serde_json::json!({"older_than": "30d", "dry_run": false})),
                },
            },
        );
        let mut prune_resp: Option<ControlResponse> = None;
        let mut prune_ev: Option<ControlEvent> = None;
        while prune_resp.is_none() || prune_ev.is_none() {
            let v = read_json(&mut r, "prune real resp/event");
            if v.get("ev").and_then(|x| x.as_str()) == Some(CONTROL_EV_BUS) {
                let ev: ControlEvent = serde_json::from_value(v).unwrap();
                if matches!(&ev.event, KindedEvent::Changed(c) if c.what == agent_bus::CHANGED_DATA)
                    && ev.host_ver > ver1
                {
                    prune_ev = Some(ev);
                }
            } else if v.get("id").and_then(|x| x.as_u64()) == Some(6) {
                prune_resp = Some(serde_json::from_value(v).unwrap());
            }
        }
        let resp = prune_resp.unwrap();
        assert!(resp.ok, "{resp:?}");
        let pruned: agent_wire::ManagePruneResponse =
            serde_json::from_str(resp.data.unwrap().get()).unwrap();
        assert!(!pruned.dry_run);
        assert_eq!(pruned.total_rows, 1);
        assert!(pruned.backup.is_some(), "pre-prune backup expected");
        assert!(
            pruned.output.contains("Deleted 1 record"),
            "{}",
            pruned.output
        );
        assert!(
            node.store
                .list_commands(&agent_store::CommandFilter::default())
                .unwrap()
                .is_empty()
        );
        assert!(prune_ev.unwrap().host_ver > ver1);

        // Next OP_MANAGE misses the invalidated cache.
        send_req(
            &mut w,
            &ControlRequest {
                id: 7,
                op: ControlOp::Rpc {
                    target: String::new(),
                    rpc: OP_MANAGE.into(),
                    payload: Some(serde_json::json!({})),
                },
            },
        );
        let _ = loop {
            let v = read_json(&mut r, "manage cache post-prune");
            if v.get("id").and_then(|x| x.as_u64()) == Some(7) {
                break serde_json::from_value::<ControlResponse>(v).unwrap();
            }
        };
        assert!(
            node.handler.manage_calls.load(Ordering::SeqCst) > calls_before_prune,
            "manage_prune must invalidate OP_MANAGE cache"
        );

        drop(w);
        drop(r);
        srv.stop();
    }

    #[test]
    fn control_sock_manage_untrack_and_track_enforce_force_and_publish_sessions_changed() {
        let busd = require_busd();
        let node = ControlTestNode::start_single("hub", busd);

        // Seed a running session recorded in SQLite (session_report status "idle")
        // with a transcript file inside the isolated claude config dir. Hold the
        // shared env read lock so parallel `cargo test` runs that swap HOME /
        // CLAUDE_CONFIG_DIR cannot race this discovery scan.
        let _env_guard = super::super::testenv::TestEnv::reads_env();
        let share = node_ctx_share(&node);
        let iso = super::super::testenv::isolate();
        let proj_dir = iso
            .claude_config_dir
            .join("projects")
            .join("-tmp-ctl-untrack");
        std::fs::create_dir_all(&proj_dir).unwrap();
        let sess_id = format!("ctl-run-{}", std::process::id());
        let transcript_path = proj_dir.join(format!("{sess_id}.jsonl"));
        std::fs::write(
            &transcript_path,
            format!(
                "{{\"type\":\"user\",\"sessionId\":\"{sess_id}\",\"cwd\":\"/tmp\",\"message\":{{\"role\":\"user\",\"content\":\"hello\"}}}}\n"
            ),
        )
        .unwrap();
        // Register this session as live via the per-DB `set_claude_sessions`
        // test seam so `live_now` classifies it as `SessionState::Running`.
        let db_path = node
            ._dir
            .path()
            .join("rmuxai.db")
            .to_string_lossy()
            .into_owned();
        let live_id = sess_id.clone();
        super::super::sessions::set_claude_sessions(
            &db_path,
            Arc::new(move || {
                Ok(HashMap::from([(
                    live_id.clone(),
                    agent_base::types::Status::Idle,
                )]))
            }),
        );
        node.store
            .record_session_report(&agent_store::SessionReport {
                session_id: sess_id.clone(),
                harness: "claude".into(),
                status: "idle".into(),
                end_reason: String::new(),
                event: "Stop".into(),
                detail: String::new(),
                transcript: transcript_path.to_string_lossy().into_owned(),
                at: agent_store::Time::now(),
            })
            .unwrap();
        let sess_key = format!("claude:{sess_id}");

        let sock_path = control_socket_path(&node.bus_dir);
        let lock_path = control_lock_path(&node.bus_dir);
        let mut cfg = node.control_cfg(DEFAULT_MAX_CONTROL_EVENT_OUT_BYTES);
        cfg.ctx_share = Some(share);
        let mut srv = ControlServer::start_with_lock(&sock_path, Some(&lock_path), cfg).unwrap();

        let (mut w, mut r) = connect_client(&sock_path);
        send_req(
            &mut w,
            &ControlRequest {
                id: 1,
                op: ControlOp::EventsSubscribe {
                    hosts: vec!["hub".into()],
                },
            },
        );
        let sub_resp = read_response(&mut r, "events_subscribe");
        assert!(sub_resp.ok);
        let ver0 = sub_resp.host_ver;

        // 0. L3: manage_untrack omitting `dry_run` (or payload) is refused.
        for (req_id, payload) in [
            (
                20u64,
                Some(serde_json::json!({"keys": [&sess_key], "force": true})),
            ),
            (21u64, None),
        ] {
            send_req(
                &mut w,
                &ControlRequest {
                    id: req_id,
                    op: ControlOp::Rpc {
                        target: String::new(),
                        rpc: OP_MANAGE_UNTRACK.into(),
                        payload,
                    },
                },
            );
            let bad = loop {
                let v = read_json(&mut r, "untrack missing dry_run");
                if v.get("id").and_then(|x| x.as_u64()) == Some(req_id) {
                    break serde_json::from_value::<ControlResponse>(v).unwrap();
                }
            };
            assert!(!bad.ok, "omitted dry_run must be refused: {bad:?}");
            assert!(
                bad.error.contains("dry_run"),
                "expected dry_run error, got: {}",
                bad.error
            );
        }

        // 0b. L7: manage_untrack dry_run previews without modifying store or bumping host_ver.
        send_req(
            &mut w,
            &ControlRequest {
                id: 22,
                op: ControlOp::Rpc {
                    target: String::new(),
                    rpc: OP_MANAGE_UNTRACK.into(),
                    payload: Some(serde_json::json!({
                        "keys": [&sess_key],
                        "force": true,
                        "dry_run": true
                    })),
                },
            },
        );
        let dry_resp = loop {
            let v = read_json(&mut r, "untrack dry_run");
            if v.get("id").and_then(|x| x.as_u64()) == Some(22) {
                break serde_json::from_value::<ControlResponse>(v).unwrap();
            }
        };
        assert!(dry_resp.ok, "{dry_resp:?}");
        let dry_ur: agent_wire::ManageUntrackResponse =
            serde_json::from_str(dry_resp.data.unwrap().get()).unwrap();
        assert!(dry_ur.dry_run);
        assert_eq!(dry_ur.untracked, 1);
        assert!(dry_ur.output.contains("Would untrack"), "{}", dry_ur.output);
        assert!(
            node.store.untracked_sessions().unwrap().is_empty(),
            "dry_run untrack must leave store unchanged"
        );
        assert_eq!(
            node.host_ver.host_ver(),
            ver0,
            "dry_run untrack must not bump host_ver"
        );

        // 1. Running session refused without force: true.
        send_req(
            &mut w,
            &ControlRequest {
                id: 2,
                op: ControlOp::Rpc {
                    target: String::new(),
                    rpc: OP_MANAGE_UNTRACK.into(),
                    payload: Some(serde_json::json!({
                        "keys": [&sess_key],
                        "force": false,
                        "dry_run": false
                    })),
                },
            },
        );
        let resp = loop {
            let v = read_json(&mut r, "untrack running without force");
            if v.get("id").and_then(|x| x.as_u64()) == Some(2) {
                break serde_json::from_value::<ControlResponse>(v).unwrap();
            }
        };
        assert!(!resp.ok, "running session must be refused without force");
        assert!(resp.error.contains("--force"), "{}", resp.error);

        // 2. Running session untracked with force: true; publishes CHANGED_SESSIONS.
        send_req(
            &mut w,
            &ControlRequest {
                id: 3,
                op: ControlOp::Rpc {
                    target: String::new(),
                    rpc: OP_MANAGE_UNTRACK.into(),
                    payload: Some(serde_json::json!({
                        "keys": [&sess_key],
                        "force": true,
                        "dry_run": false
                    })),
                },
            },
        );
        let mut untrack_resp: Option<ControlResponse> = None;
        let mut untrack_ev: Option<ControlEvent> = None;
        while untrack_resp.is_none() || untrack_ev.is_none() {
            let v = read_json(&mut r, "untrack force resp/event");
            if v.get("ev").and_then(|x| x.as_str()) == Some(CONTROL_EV_BUS) {
                let ev: ControlEvent = serde_json::from_value(v).unwrap();
                if matches!(&ev.event, KindedEvent::Changed(c) if c.what == agent_bus::CHANGED_SESSIONS)
                    && ev.host_ver > ver0
                {
                    untrack_ev = Some(ev);
                }
            } else if v.get("id").and_then(|x| x.as_u64()) == Some(3) {
                untrack_resp = Some(serde_json::from_value(v).unwrap());
            }
        }
        let resp = untrack_resp.unwrap();
        assert!(resp.ok, "{resp:?}");
        let ur: agent_wire::ManageUntrackResponse =
            serde_json::from_str(resp.data.unwrap().get()).unwrap();
        assert_eq!(ur.untracked, 1);
        let untracked_rows = node.store.untracked_sessions().unwrap();
        assert_eq!(untracked_rows.len(), 1);
        assert_eq!(untracked_rows[0].by, "a person");
        let ver1 = untrack_ev.unwrap().host_ver;
        assert!(ver1 > ver0);

        // 3. manage_track restores it and publishes CHANGED_SESSIONS.
        send_req(
            &mut w,
            &ControlRequest {
                id: 4,
                op: ControlOp::Rpc {
                    target: String::new(),
                    rpc: OP_MANAGE_TRACK.into(),
                    payload: Some(serde_json::json!({"keys": [sess_key]})),
                },
            },
        );
        let mut track_resp: Option<ControlResponse> = None;
        let mut track_ev: Option<ControlEvent> = None;
        while track_resp.is_none() || track_ev.is_none() {
            let v = read_json(&mut r, "track resp/event");
            if v.get("ev").and_then(|x| x.as_str()) == Some(CONTROL_EV_BUS) {
                let ev: ControlEvent = serde_json::from_value(v).unwrap();
                if matches!(&ev.event, KindedEvent::Changed(c) if c.what == agent_bus::CHANGED_SESSIONS)
                    && ev.host_ver > ver1
                {
                    track_ev = Some(ev);
                }
            } else if v.get("id").and_then(|x| x.as_u64()) == Some(4) {
                track_resp = Some(serde_json::from_value(v).unwrap());
            }
        }
        let resp = track_resp.unwrap();
        assert!(resp.ok, "{resp:?}");
        let tr: agent_wire::ManageTrackResponse =
            serde_json::from_str(resp.data.unwrap().get()).unwrap();
        assert_eq!(tr.tracked, 1);
        assert!(node.store.untracked_sessions().unwrap().is_empty());
        assert!(track_ev.unwrap().host_ver > ver1);

        let _ = std::fs::remove_file(&transcript_path);
        drop(w);
        drop(r);
        srv.stop();
    }

    #[test]
    fn control_sock_friction_resolve_resolves_local_and_propagates_to_linked_peer() {
        let busd = require_busd();
        let (hub, leaf) = start_two_node_pair(busd);

        // Seed a local friction entry on hub linked to #9@laptop.
        let now = agent_store::Time::now();
        let mut f = agent_store::Friction {
            uid: "hub-f001".into(),
            host: "hub".into(),
            filed_by: "user".into(),
            cwd: "/tmp".into(),
            build: "dev".into(),
            created_at: now,
            updated_at: now,
            kind: "bug".into(),
            summary: "local friction with peer link".into(),
            status: agent_store::FRICTION_OPEN.into(),
            votes: 1,
            ..Default::default()
        };
        hub.store.add_friction(&mut f).unwrap();
        let mut link = agent_store::FrictionLink {
            friction_id: f.id,
            peer_host: "laptop".into(),
            peer_id: 9,
            peer_uid: "laptop-f009".into(),
            linked_by: "user".into(),
            linked_at: now,
            confirmed_at: now,
            peer_status: agent_store::FRICTION_OPEN.into(),
            peer_summary: "same bug on laptop".into(),
            peer_votes: 1,
            peer_checked_at: now,
            ..Default::default()
        };
        hub.store.add_friction_link(&mut link).unwrap();

        let sock_path = control_socket_path(&hub.bus_dir);
        let lock_path = control_lock_path(&hub.bus_dir);
        let mut cfg = hub.control_cfg(DEFAULT_MAX_CONTROL_EVENT_OUT_BYTES);
        cfg.ctx_share = Some(node_ctx_share(&hub));
        let mut srv = ControlServer::start_with_lock(&sock_path, Some(&lock_path), cfg).unwrap();

        let (mut w, mut r) = connect_client(&sock_path);
        send_req(
            &mut w,
            &ControlRequest {
                id: 1,
                op: ControlOp::EventsSubscribe {
                    hosts: vec!["hub".into()],
                },
            },
        );
        let sub_resp = read_response(&mut r, "events_subscribe");
        assert!(sub_resp.ok);
        let ver0 = sub_resp.host_ver;

        // Resolve over hub's control.sock (with bus_connect forbidden): must
        // resolve locally AND propagate over borrowed nc to laptop#9.
        send_req(
            &mut w,
            &ControlRequest {
                id: 2,
                op: ControlOp::Rpc {
                    target: String::new(),
                    rpc: OP_FRICTION_RESOLVE.into(),
                    payload: Some(serde_json::json!({
                        "id": f.id,
                        "note": "fixed in stage 5c",
                    })),
                },
            },
        );
        let mut res_resp: Option<ControlResponse> = None;
        let mut res_ev: Option<ControlEvent> = None;
        while res_resp.is_none() || res_ev.is_none() {
            let v = read_json(&mut r, "friction_resolve resp/event");
            if v.get("ev").and_then(|x| x.as_str()) == Some(CONTROL_EV_BUS) {
                let ev: ControlEvent = serde_json::from_value(v).unwrap();
                if matches!(&ev.event, KindedEvent::Changed(c) if c.what == CHANGED_FRICTION)
                    && ev.host_ver > ver0
                {
                    res_ev = Some(ev);
                }
            } else if v.get("id").and_then(|x| x.as_u64()) == Some(2) {
                res_resp = Some(serde_json::from_value(v).unwrap());
            }
        }
        let resp = res_resp.unwrap();
        assert!(resp.ok, "{resp:?}");
        let fr: agent_wire::FrictionResolveResponse =
            serde_json::from_str(resp.data.unwrap().get()).unwrap();
        assert_eq!(fr.entry.id, f.id);
        assert_eq!(fr.entry.status, agent_store::FRICTION_RESOLVED);
        assert_eq!(fr.entry.resolution, "fixed in stage 5c");
        assert_eq!(fr.entry.resolved_by, "user");
        assert_eq!(
            fr.peers,
            vec![agent_wire::FrictionPeerResult {
                host: "laptop".into(),
                id: 9,
                outcome: agent_wire::FrictionPeerOutcome::Resolved,
                detail: String::new(),
            }]
        );
        assert!(fr.left.is_empty(), "expected no left peers: {:?}", fr.left);
        assert!(fr.error.is_empty());
        assert!(
            fr.output.contains("Resolved #9@laptop too."),
            "linked peer resolution missing from output: {}",
            fr.output
        );
        assert_eq!(
            leaf.handler.friction_resolves.load(Ordering::SeqCst),
            1,
            "linked peer must receive FRICTION_RESOLVE over live bus"
        );
        assert!(res_ev.unwrap().host_ver > ver0);

        let stored = hub.store.get_friction(f.id).unwrap().unwrap();
        assert_eq!(stored.status, agent_store::FRICTION_RESOLVED);
        assert_eq!(stored.resolved_by, "user");

        drop(w);
        drop(r);
        srv.stop();
    }

    #[test]
    fn control_sock_manage_backup_uses_dedicated_store_while_serving_concurrent_reads() {
        let busd = require_busd();
        let node = ControlTestNode::start_single("hub", busd);

        let sock_path = control_socket_path(&node.bus_dir);
        let lock_path = control_lock_path(&node.bus_dir);
        let mut cfg = node.control_cfg(DEFAULT_MAX_CONTROL_EVENT_OUT_BYTES);
        cfg.ctx_share = Some(node_ctx_share(&node));
        let mut srv = ControlServer::start_with_lock(&sock_path, Some(&lock_path), cfg).unwrap();

        // Install a barrier inside `Store::backup_to` (invoked while the backup
        // store's SQLite connection mutex is held). If `manage_backup` mistakenly
        // used the bus's single shared `Store`, concurrent reads below would block
        // on that mutex and never complete before release.
        let (entered_tx, entered_rx) = std::sync::mpsc::channel::<()>();
        let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
        let release_rx = Arc::new(Mutex::new(release_rx));
        let _hook = agent_store::manage::test_seams::set_backup_hook(move || {
            let _ = entered_tx.send(());
            let _ = release_rx
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .recv_timeout(TEST_TIMEOUT);
        });

        let (mut bw, mut br) = connect_client(&sock_path);
        let (mut cw, mut cr) = connect_client(&sock_path);

        // Start `manage_backup` on client A and wait deterministically until
        // it is inside `Store::backup_to` holding its SQLite connection.
        send_req(
            &mut bw,
            &ControlRequest {
                id: 1,
                op: ControlOp::Rpc {
                    target: String::new(),
                    rpc: OP_MANAGE_BACKUP.into(),
                    payload: Some(serde_json::json!({})),
                },
            },
        );
        entered_rx
            .recv_timeout(TEST_TIMEOUT)
            .expect("backup must reach Store::backup_to barrier");

        // While backup is parked holding its connection mutex, client B must
        // still be served both `list` and `view` on the bus's main Store.
        send_req(
            &mut cw,
            &ControlRequest {
                id: 2,
                op: ControlOp::Rpc {
                    target: String::new(),
                    rpc: OP_LIST.into(),
                    payload: Some(serde_json::json!({})),
                },
            },
        );
        let list_resp = read_response(&mut cr, "concurrent list during backup");
        assert!(list_resp.ok, "{list_resp:?}");

        send_req(
            &mut cw,
            &ControlRequest {
                id: 3,
                op: ControlOp::Rpc {
                    target: String::new(),
                    rpc: OP_VIEW.into(),
                    payload: Some(serde_json::json!({"local": true, "only": ["agents"]})),
                },
            },
        );
        let view_resp = read_response(&mut cr, "concurrent view during backup");
        assert!(view_resp.ok, "{view_resp:?}");

        // Release the backup barrier and verify backup succeeds cleanly.
        release_tx.send(()).unwrap();
        let backup_resp = read_response(&mut br, "backup after release");
        assert!(backup_resp.ok, "{backup_resp:?}");
        let br_data: agent_wire::ManageBackupResponse =
            serde_json::from_str(backup_resp.data.unwrap().get()).unwrap();
        assert!(std::path::Path::new(&br_data.backup.path).exists());

        drop(_hook);
        drop(cw);
        drop(cr);
        drop(bw);
        drop(br);
        srv.stop();
    }

    #[test]
    fn control_sock_friction_resolve_edge_cases_peer_down_linked_retry_and_partial_error() {
        let busd = require_busd();
        let hub_dir = short_tempdir();
        let hub_bus = hub_dir.path().join("bus");
        std::fs::create_dir_all(&hub_bus).unwrap();
        std::fs::set_permissions(&hub_bus, std::fs::Permissions::from_mode(0o700)).unwrap();

        let leaf_dir = short_tempdir();
        let leaf_bus = leaf_dir.path().join("bus");
        std::fs::create_dir_all(&leaf_bus).unwrap();
        std::fs::set_permissions(&leaf_bus, std::fs::Permissions::from_mode(0o700)).unwrap();

        let hub_id = init_identity(&hub_bus, "hub").unwrap();
        let leaf_id = init_identity(&leaf_bus, "laptop").unwrap();
        trust_peer(&hub_bus, leaf_id.public_bundle("")).unwrap();

        let hub_d = start_daemon(DaemonConfig {
            dir: hub_bus.clone(),
            host: "hub".into(),
            leaf_listen: "127.0.0.1:0".into(),
            remote_ops: None,
            busd_path: Some(busd.clone()),
        })
        .unwrap();
        let hub_leaf_addr = hub_d.leaf_addr().to_string();
        let hub = ControlTestNode::finish(hub_dir, hub_bus, hub_d, "hub", ALL_OPS, false);

        let now = agent_store::Time::now();
        let seed_entry = |uid: &str, summary: &str, with_laptop_link: bool| -> i64 {
            let mut f = agent_store::Friction {
                uid: uid.into(),
                host: "hub".into(),
                filed_by: "user".into(),
                cwd: "/tmp".into(),
                build: "dev".into(),
                created_at: now,
                updated_at: now,
                kind: "bug".into(),
                summary: summary.into(),
                status: agent_store::FRICTION_OPEN.into(),
                votes: 1,
                ..Default::default()
            };
            hub.store.add_friction(&mut f).unwrap();
            if with_laptop_link {
                let mut link = agent_store::FrictionLink {
                    friction_id: f.id,
                    peer_host: "laptop".into(),
                    peer_id: 9,
                    peer_uid: "laptop-f009".into(),
                    linked_by: "user".into(),
                    linked_at: now,
                    confirmed_at: now,
                    peer_status: agent_store::FRICTION_OPEN.into(),
                    peer_summary: "same bug on laptop".into(),
                    peer_votes: 1,
                    peer_checked_at: now,
                    ..Default::default()
                };
                hub.store.add_friction_link(&mut link).unwrap();
            }
            f.id
        };

        let id_only = seed_entry("hub-f101", "only local", true);
        let id_wontfix = seed_entry("hub-f102", "wontfix item", false);
        let id_partial = seed_entry("hub-f103", "partial propagation error", true);
        let id_retry = seed_entry("hub-f104", "peer down then retry", true);

        let sock_path = control_socket_path(&hub.bus_dir);
        let lock_path = control_lock_path(&hub.bus_dir);
        let mut cfg = hub.control_cfg(DEFAULT_MAX_CONTROL_EVENT_OUT_BYTES);
        cfg.ctx_share = Some(node_ctx_share(&hub));
        let mut srv = ControlServer::start_with_lock(&sock_path, Some(&lock_path), cfg).unwrap();

        let (mut w, mut r) = connect_client(&sock_path);

        // 1. L7: empty note is refused.
        send_req(
            &mut w,
            &ControlRequest {
                id: 1,
                op: ControlOp::Rpc {
                    target: String::new(),
                    rpc: OP_FRICTION_RESOLVE.into(),
                    payload: Some(serde_json::json!({"id": id_only, "note": "   "})),
                },
            },
        );
        let resp = read_response(&mut r, "empty note");
        assert!(!resp.ok);
        assert!(resp.error.contains("--note"), "{}", resp.error);

        // 2. L7: `only: true` resolves locally without contacting linked peers.
        send_req(
            &mut w,
            &ControlRequest {
                id: 2,
                op: ControlOp::Rpc {
                    target: String::new(),
                    rpc: OP_FRICTION_RESOLVE.into(),
                    payload: Some(serde_json::json!({
                        "id": id_only,
                        "note": "local only",
                        "only": true
                    })),
                },
            },
        );
        let resp = read_response(&mut r, "only: true");
        assert!(resp.ok, "{resp:?}");
        let fr: agent_wire::FrictionResolveResponse =
            serde_json::from_str(resp.data.unwrap().get()).unwrap();
        assert_eq!(fr.entry.status, agent_store::FRICTION_RESOLVED);
        assert!(fr.peers.is_empty());
        assert!(fr.left.is_empty());

        // 3. L7: already closed entry is refused.
        send_req(
            &mut w,
            &ControlRequest {
                id: 3,
                op: ControlOp::Rpc {
                    target: String::new(),
                    rpc: OP_FRICTION_RESOLVE.into(),
                    payload: Some(serde_json::json!({"id": id_only, "note": "again"})),
                },
            },
        );
        let resp = read_response(&mut r, "already closed");
        assert!(!resp.ok);
        assert!(resp.error.contains("already closed"), "{}", resp.error);

        // 4. L7: `wontfix: true` closes as wontfix.
        send_req(
            &mut w,
            &ControlRequest {
                id: 4,
                op: ControlOp::Rpc {
                    target: String::new(),
                    rpc: OP_FRICTION_RESOLVE.into(),
                    payload: Some(serde_json::json!({
                        "id": id_wontfix,
                        "note": "not a bug",
                        "wontfix": true
                    })),
                },
            },
        );
        let resp = read_response(&mut r, "wontfix");
        assert!(resp.ok, "{resp:?}");
        let fr: agent_wire::FrictionResolveResponse =
            serde_json::from_str(resp.data.unwrap().get()).unwrap();
        assert_eq!(fr.entry.status, agent_store::FRICTION_WONTFIX);
        assert!(fr.output.contains("as wontfix"), "{}", fr.output);

        // 5. L1: propagation error after local resolve returns ok: false + error
        //    AND data carrying the partial structured FrictionResolveResponse.
        super::super::friction_links::set_resolve_linked_test_err(Some(
            "simulated propagation failure".into(),
        ));
        send_req(
            &mut w,
            &ControlRequest {
                id: 5,
                op: ControlOp::Rpc {
                    target: String::new(),
                    rpc: OP_FRICTION_RESOLVE.into(),
                    payload: Some(serde_json::json!({
                        "id": id_partial,
                        "note": "fixed locally before failure"
                    })),
                },
            },
        );
        let resp = read_response(&mut r, "partial propagation error");
        assert!(!resp.ok, "propagation error must set ok: false");
        assert!(
            resp.error.contains("simulated propagation failure"),
            "{}",
            resp.error
        );
        let partial: agent_wire::FrictionResolveResponse =
            serde_json::from_str(resp.data.expect("partial data must be preserved").get()).unwrap();
        assert_eq!(partial.entry.id, id_partial);
        assert_eq!(partial.entry.status, agent_store::FRICTION_RESOLVED);
        assert!(partial.error.contains("simulated propagation failure"));
        assert!(partial.output.contains("Resolved friction #"));
        assert_eq!(
            hub.store.get_friction(id_partial).unwrap().unwrap().status,
            agent_store::FRICTION_RESOLVED
        );

        // 6. M2: peer down -> returns Unreachable in `peers` and peer in `left`.
        send_req(
            &mut w,
            &ControlRequest {
                id: 6,
                op: ControlOp::Rpc {
                    target: String::new(),
                    rpc: OP_FRICTION_RESOLVE.into(),
                    payload: Some(serde_json::json!({
                        "id": id_retry,
                        "note": "fixed while laptop offline"
                    })),
                },
            },
        );
        let resp = read_response(&mut r, "peer down resolve");
        assert!(resp.ok, "{resp:?}");
        let fr: agent_wire::FrictionResolveResponse =
            serde_json::from_str(resp.data.unwrap().get()).unwrap();
        assert_eq!(fr.entry.status, agent_store::FRICTION_RESOLVED);
        assert_eq!(fr.peers.len(), 1);
        assert_eq!(fr.peers[0].host, "laptop");
        assert_eq!(fr.peers[0].id, 9);
        assert_eq!(
            fr.peers[0].outcome,
            agent_wire::FrictionPeerOutcome::Unreachable
        );
        assert_eq!(
            fr.left,
            vec![agent_wire::FrictionRef {
                host: "laptop".into(),
                id: 9,
                uid: "laptop-f009".into(),
            }]
        );

        // `linked: true` with note is rejected.
        send_req(
            &mut w,
            &ControlRequest {
                id: 7,
                op: ControlOp::Rpc {
                    target: String::new(),
                    rpc: OP_FRICTION_RESOLVE.into(),
                    payload: Some(serde_json::json!({
                        "id": id_retry,
                        "note": "not allowed",
                        "linked": true
                    })),
                },
            },
        );
        let resp = read_response(&mut r, "linked with note");
        assert!(!resp.ok);
        assert!(resp.error.contains("--linked"), "{}", resp.error);

        // Now bring `laptop` online and wait deterministically for its OP_FRICTION
        // queryable to reach `hub`.
        trust_peer(
            &leaf_bus,
            hub_id.public_bundle(&format!("tls://{hub_leaf_addr}")),
        )
        .unwrap();
        let leaf_d = start_daemon(DaemonConfig {
            dir: leaf_bus.clone(),
            host: "laptop".into(),
            leaf_listen: String::new(),
            remote_ops: None,
            busd_path: Some(busd),
        })
        .unwrap();
        let leaf = ControlTestNode::finish(leaf_dir, leaf_bus, leaf_d, "laptop", ALL_OPS, true);
        hub.nc
            .wait_queryable(
                &agent_bus::subject_rpc_from("laptop", agent_wire::OP_FRICTION, "hub"),
                TEST_TIMEOUT,
            )
            .expect("laptop friction queryable on hub");

        // Retry with `linked: true` -> resolves laptop#9 and clears `left`.
        send_req(
            &mut w,
            &ControlRequest {
                id: 8,
                op: ControlOp::Rpc {
                    target: String::new(),
                    rpc: OP_FRICTION_RESOLVE.into(),
                    payload: Some(serde_json::json!({
                        "id": id_retry,
                        "linked": true
                    })),
                },
            },
        );
        let resp = read_response(&mut r, "linked retry");
        assert!(resp.ok, "{resp:?}");
        let fr: agent_wire::FrictionResolveResponse =
            serde_json::from_str(resp.data.unwrap().get()).unwrap();
        assert_eq!(fr.entry.id, id_retry);
        assert_eq!(
            fr.peers,
            vec![agent_wire::FrictionPeerResult {
                host: "laptop".into(),
                id: 9,
                outcome: agent_wire::FrictionPeerOutcome::Resolved,
                detail: String::new(),
            }]
        );
        assert!(
            fr.left.is_empty(),
            "left must be empty after retry: {:?}",
            fr.left
        );
        assert_eq!(leaf.handler.friction_resolves.load(Ordering::SeqCst), 1);

        drop(w);
        drop(r);
        srv.stop();
    }

    #[test]
    fn control_sock_events_unsubscribe_stops_events_preserves_focus_and_allows_resubscribe() {
        let busd = require_busd();
        let node = ControlTestNode::start_single("hub", busd);

        let sock_path = control_socket_path(&node.bus_dir);
        let lock_path = control_lock_path(&node.bus_dir);
        let cfg = node.control_cfg(DEFAULT_MAX_CONTROL_EVENT_OUT_BYTES);
        let mut srv = ControlServer::start_with_lock(&sock_path, Some(&lock_path), cfg).unwrap();

        let (mut w, mut r) = connect_client(&sock_path);

        // 1. Set client focus owned by this connection.
        send_req(
            &mut w,
            &ControlRequest {
                id: 1,
                op: ControlOp::FocusSet {
                    client: "wall".into(),
                    target_host: "hub".into(),
                    ns: "agents".into(),
                    terminal: "agent-lead".into(),
                    session: "agent-lead".into(),
                    agent: Some("lead".into()),
                    for_bot: None,
                },
            },
        );
        let focus_resp = read_response(&mut r, "focus_set");
        assert!(focus_resp.ok, "{focus_resp:?}");
        assert!(
            node.store.get_host_state("focus/wall").unwrap().is_some(),
            "focus/wall should be persisted before unsubscribe"
        );

        // 2. Subscribe to own-host events and verify live events arrive.
        send_req(
            &mut w,
            &ControlRequest {
                id: 2,
                op: ControlOp::EventsSubscribe {
                    hosts: vec!["hub".into()],
                },
            },
        );
        let sub_resp = read_response(&mut r, "events_subscribe");
        assert!(sub_resp.ok, "{sub_resp:?}");
        let start_ev = read_event(&mut r, "connected start");
        assert!(matches!(
            start_ev.event,
            KindedEvent::Connected { ref reason, .. } if reason == CONNECTED_START
        ));

        let ver_before = node.host_ver.host_ver();
        publish_changed(
            &node.nc,
            &ChangedEvent {
                host: "hub".into(),
                what: CHANGED_FRICTION.into(),
                id: "1".into(),
                at: agent_bus::time_now(),
            },
        )
        .unwrap();
        let ev1 = wait_bus_event(
            &mut r,
            |ev| matches!(&ev.event, KindedEvent::Changed(c) if c.what == CHANGED_FRICTION && c.id == "1"),
            "live changed while subscribed",
        );
        assert!(ev1.host_ver > ver_before);

        // 3. Unsubscribe -> OK reply stamped with local (bus_instance, host_ver),
        //    connection stays open, owned focus stays intact.
        send_req(
            &mut w,
            &ControlRequest {
                id: 3,
                op: ControlOp::EventsUnsubscribe,
            },
        );
        let unsub_resp = read_response(&mut r, "events_unsubscribe");
        assert!(unsub_resp.ok, "{unsub_resp:?}");
        assert_eq!(unsub_resp.id, 3);
        assert_eq!(unsub_resp.bus_instance, node.host_ver.bus_instance());
        assert!(unsub_resp.host_ver >= ev1.host_ver);

        // Owned focus record is NOT cleared by events_unsubscribe.
        assert!(
            node.store.get_host_state("focus/wall").unwrap().is_some(),
            "events_unsubscribe must preserve owned focus records"
        );

        // Idempotent when already unsubscribed.
        send_req(
            &mut w,
            &ControlRequest {
                id: 4,
                op: ControlOp::EventsUnsubscribe,
            },
        );
        let unsub2 = read_response(&mut r, "events_unsubscribe idempotent");
        assert!(unsub2.ok, "{unsub2:?}");

        // Publish a changed event and wait deterministically on HostVersionState
        // until the funnel has processed it, then run a synchronous OP_LIST RPC
        // barrier on the same connection: the very next frame on the socket MUST
        // be the OP_LIST reply, with zero bus event frames delivered.
        let target_ver = node.host_ver.host_ver() + 1;
        publish_changed(
            &node.nc,
            &ChangedEvent {
                host: "hub".into(),
                what: CHANGED_FRICTION.into(),
                id: "2".into(),
                at: agent_bus::time_now(),
            },
        )
        .unwrap();
        assert!(
            node.host_ver.wait_ver(target_ver, TEST_TIMEOUT) >= target_ver,
            "funnel should process published changed event"
        );
        send_req(
            &mut w,
            &ControlRequest {
                id: 5,
                op: ControlOp::Rpc {
                    target: String::new(),
                    rpc: OP_LIST.into(),
                    payload: Some(serde_json::json!({})),
                },
            },
        );
        let next_frame = read_json(&mut r, "rpc reply after unsubscribe");
        assert_eq!(
            next_frame.get("id").and_then(|v| v.as_u64()),
            Some(5),
            "expected OP_LIST reply with zero events delivered after unsubscribe, got: {next_frame}"
        );
        let list_resp: ControlResponse = serde_json::from_value(next_frame).unwrap();
        assert!(list_resp.ok, "{list_resp:?}");

        // 4. Re-subscribe on the SAME connection -> receives connected(start)
        //    and subsequent live events again.
        send_req(
            &mut w,
            &ControlRequest {
                id: 6,
                op: ControlOp::EventsSubscribe {
                    hosts: vec!["hub".into()],
                },
            },
        );
        let resub_resp = read_response(&mut r, "events_subscribe again");
        assert!(resub_resp.ok, "{resub_resp:?}");
        let restart_ev = read_event(&mut r, "connected start after resubscribe");
        assert!(matches!(
            restart_ev.event,
            KindedEvent::Connected { ref reason, .. } if reason == CONNECTED_START
        ));

        publish_changed(
            &node.nc,
            &ChangedEvent {
                host: "hub".into(),
                what: CHANGED_FRICTION.into(),
                id: "3".into(),
                at: agent_bus::time_now(),
            },
        )
        .unwrap();
        let ev3 = wait_bus_event(
            &mut r,
            |ev| matches!(&ev.event, KindedEvent::Changed(c) if c.what == CHANGED_FRICTION && c.id == "3"),
            "live changed after resubscribe",
        );
        assert!(ev3.host_ver >= target_ver);

        drop(w);
        drop(r);
        srv.stop();
    }

    #[test]
    fn initial_alive_hosts_from_check_keeps_partial_keys_on_timeout() {
        let timeout_err = Err(agent_bus::AliveTimeoutError {
            key: subject_alive("*"),
            detail: "Timeout".into(),
            partial_keys: vec![subject_alive("hub"), subject_alive("leaf")],
        }
        .into());
        assert_eq!(
            initial_alive_hosts_from_check(timeout_err),
            BTreeSet::from(["hub".to_string(), "leaf".to_string()])
        );

        assert!(initial_alive_hosts_from_check(Err(anyhow::anyhow!("session closed"))).is_empty());
    }

    #[test]
    fn control_sock_encoders_match_agent_wire_goldens() {
        for g in agent_wire::golden::control_events() {
            let ev = match agent_wire::parse_control_line(g.json) {
                agent_wire::ControlLine::Event(ev) => ev,
                other => panic!("{}: expected Event, got {other:?}", g.name),
            };
            let encoded = encode_event_line(&ev).expect("encode_event_line");
            let mut want = g.json.as_bytes().to_vec();
            want.push(b'\n');
            assert_eq!(
                encoded, want,
                "encode_event_line diverged from agent_wire::golden {}",
                g.name
            );
        }
        for g in agent_wire::golden::control_closings() {
            let closing = match agent_wire::parse_control_line(g.json) {
                agent_wire::ControlLine::Closing(c) => c,
                other => panic!("{}: expected Closing, got {other:?}", g.name),
            };
            let encoded = encode_closing_line(&closing).expect("encode_closing_line");
            let mut want = g.json.as_bytes().to_vec();
            want.push(b'\n');
            assert_eq!(
                encoded, want,
                "encode_closing_line diverged from agent_wire::golden {}",
                g.name
            );
        }
        // Raw EMFILE reserve-FD reply must parse as a valid Closing frame and
        // match `encode_closing_line` byte for byte.
        match agent_wire::parse_control_line_bytes(CONTROL_EMFILE_REPLY) {
            agent_wire::ControlLine::Closing(c) => {
                assert_eq!(c.ev, CONTROL_EV_CLOSING);
                assert_eq!(c.reason, "too_many_open_files");
                let encoded = encode_closing_line(&c).expect("encode CONTROL_EMFILE_REPLY");
                let mut want = CONTROL_EMFILE_REPLY.to_vec();
                want.push(b'\n');
                assert_eq!(
                    encoded, want,
                    "CONTROL_EMFILE_REPLY drifted from serializer"
                );
            }
            other => panic!("CONTROL_EMFILE_REPLY: expected Closing, got {other:?}"),
        }
        for g in agent_wire::golden::control_replies() {
            let resp = match agent_wire::parse_control_line(g.json) {
                agent_wire::ControlLine::Reply(r) => r,
                other => panic!("{}: expected Reply, got {other:?}", g.name),
            };
            if g.name == "reply_hello" {
                let raw = resp.data.as_ref().expect("reply_hello data");
                let hello: ControlHelloData = serde_json::from_str(raw.get()).unwrap();
                let caps: Vec<&str> = hello.capabilities.iter().map(String::as_str).collect();
                assert_eq!(
                    caps, CONTROL_CAPABILITIES,
                    "reply_hello golden capabilities must stay in step with CONTROL_CAPABILITIES"
                );
            }
            let encoded = encode_response_line(&resp);
            let mut want = g.json.as_bytes().to_vec();
            want.push(b'\n');
            assert_eq!(
                encoded, want,
                "encode_response_line diverged from agent_wire::golden {}",
                g.name
            );
        }
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn unreadable_peer_environ_fails_closed() {
        // Nonexistent PID cannot have its /proc/<pid>/environ read; must fail
        // closed as Err rather than silently returning empty env (which would
        // fall through to PeerCaller::Person).
        let err = read_peer_agent_env(i32::MAX)
            .expect_err("unreadable /proc/<pid>/environ must fail closed");
        assert!(err.contains("environ"), "{err}");

        // Current process always succeeds (reads live std::env::var).
        assert!(read_peer_agent_env(std::process::id() as i32).is_ok());
    }

    #[test]
    fn peer_chain_from_tree_fails_closed_for_dead_pid() {
        let tree = agent_base::util::parse_proc_tree("  1 0\n 10 1\n 20 10\n 30 20\n");
        // Dead / missing peer pid must fail closed (so macOS resolves it as
        // PeerCaller::Unknown rather than falling open to PeerCaller::Person).
        let err = peer_chain_from_tree(&tree, 99999)
            .expect_err("dead peer pid absent from ProcTree must fail closed");
        assert!(err.contains("not found in process tree"), "{err}");

        // Live pid prepends itself ahead of its parent chain.
        assert_eq!(peer_chain_from_tree(&tree, 30).unwrap(), vec![30, 20, 10]);
        // Live orphan (parent == 1) is still present in the tree and succeeds.
        assert_eq!(peer_chain_from_tree(&tree, 10).unwrap(), vec![10]);
    }

    #[test]
    fn unknown_caller_gets_editable_false_and_dead_pid_resolves_unknown() {
        use crate::cli::practice::PeerCaller;
        let busd = require_busd();
        let node = ControlTestNode::start_single("hub", busd);

        let mut env = crate::cli::testenv::TestEnv::new();
        env.ctx.set_termd(Arc::new(
            crate::cli::testenv::NoTerm,
        ));
        env.change_cfg(|c| {
            c.host = "hub".into();
        });
        let store_tmp = tempfile::tempdir().unwrap();
        let store_dir = store_tmp.path().join("practice-store");
        std::fs::create_dir_all(store_dir.join("rules")).unwrap();
        std::fs::write(
            store_dir.join("practice.toml"),
            "schema_version = 1\nstore_id = \"test-unknown\"\n",
        )
        .unwrap();
        std::fs::write(
            store_dir.join("INDEX.md"),
            "# Index\n\n- `rules/10-work.md`\n",
        )
        .unwrap();
        std::fs::write(
            store_dir.join("rules/10-work.md"),
            "---\nid: work\ntitle: Work\nscope: global\ntrigger: always\nharnesses: [claude]\npriority: 10\nsummary: Work\n---\n\n# Work\n\nBody.\n",
        )
        .unwrap();
        std::fs::write(store_dir.join("CHANGELOG.md"), "# Changelog\n").unwrap();
        let store_str = store_dir.to_string_lossy().into_owned();
        crate::cli::root::run_words(&mut env.ctx, &["practice", "set-source", &store_str]).unwrap();

        let bus_dir_str = node.bus_dir.to_string_lossy().into_owned();
        env.ctx
            .set_bus_connect(move || connect_local(&bus_dir_str, "hub"));
        let handler = Arc::new(
            crate::cli::remote_ops::bus_handler_with_restart_and_version(
                &env.ctx,
                None,
                Some(Arc::clone(&node.host_ver)),
            )
            .unwrap(),
        );
        let rpc = Arc::new(serve_rpc(&node.nc, "hub", handler, ALL_OPS).unwrap());
        let (stop_ctx, stop_cancel) = Context::with_cancel(&Context::background());
        let status = ControlStatusHandle::new(
            Arc::new(AtomicBool::new(true)),
            Arc::new((Mutex::new(0usize), Condvar::new())),
        );
        let remote_hub = Arc::new(
            RemoteEventsHub::start(&node.nc, "hub", stop_ctx.clone(), status.clone()).unwrap(),
        );
        let shared = ControlShared {
            own_host: "hub".into(),
            bus_dir: node.bus_dir.clone(),
            stream_socket: node
                .bus_dir
                .join("stream.sock")
                .to_string_lossy()
                .into_owned(),
            nc: node.nc.clone(),
            rpc: Arc::clone(&rpc),
            host_ver: Arc::clone(&node.host_ver),
            local_hub: LocalEventsHub::new(&node.funnel.fanout()),
            remote_hub: Arc::clone(&remote_hub),
            focus: FocusRegistry {
                owners: Mutex::new(HashMap::new()),
                bus_instance: node.host_ver.bus_instance().to_string(),
                own_host: "hub".into(),
                bus_dir: node.bus_dir.clone(),
                default_termd_namespace: "agents".into(),
                store: Arc::clone(env.ctx.store().unwrap()),
                service: Some(Arc::clone(env.ctx.service().unwrap())),
                nc: node.nc.clone(),
            },
            ctx_share: env.ctx.share().ok(),
            serves_tasks: true,
            max_event_out_bytes: DEFAULT_MAX_CONTROL_EVENT_OUT_BYTES,
            next_conn_id: AtomicU64::new(1),
            spawn_tracker: Arc::new(SpawnTracker::new()),
            outbox_kick: Arc::new(std::sync::OnceLock::new()),
            stop_ctx: stop_ctx.clone(),
            status,
            sock_sndbuf: None,
            max_recv_bytes_per_iter: MAX_CONTROL_RECV_BYTES_PER_ITER,
            peer_caller_override: None,
            spawn_hook: None,
        };

        let unknown =
            ConnPeerCaller::fixed(PeerCaller::Unknown("peer identity unavailable".into()));
        let person = ConnPeerCaller::fixed(PeerCaller::Person);

        // 1. L1: PeerCaller::Unknown receives editable:false on OP_VIEW, OP_MANAGE
        //    (local), and OP_MANAGE (target: "all"); Person receives editable:true.
        let view_payload = serde_json::to_value(ManageViewRequest {
            manage: agent_manage::Request {
                only: vec![agent_wire::Slice::Practice],
                ..Default::default()
            },
            local: true,
            ..Default::default()
        })
        .unwrap();
        let manage_payload = serde_json::to_value(agent_manage::Request {
            only: vec![agent_wire::Slice::Practice],
            ..Default::default()
        })
        .unwrap();

        let view_unknown = execute_control_rpc(
            1,
            &shared,
            &unknown,
            &stop_ctx,
            "hub",
            OP_VIEW,
            Some(&view_payload),
        );
        assert!(view_unknown.ok, "{}", view_unknown.error);
        let mv: agent_manage::View =
            serde_json::from_str(view_unknown.data.unwrap().get()).unwrap();
        let pv = mv.hosts[0].practice.as_ref().expect("OP_VIEW practice");
        assert!(
            !pv.editable,
            "Unknown caller must see editable:false on OP_VIEW"
        );
        assert!(pv.items.iter().all(|i| !i.editable));

        let view_person = execute_control_rpc(
            2,
            &shared,
            &person,
            &stop_ctx,
            "hub",
            OP_VIEW,
            Some(&view_payload),
        );
        assert!(view_person.ok, "{}", view_person.error);
        let mv_p: agent_manage::View =
            serde_json::from_str(view_person.data.unwrap().get()).unwrap();
        let pv_p = mv_p.hosts[0].practice.as_ref().expect("OP_VIEW practice");
        assert!(
            pv_p.editable,
            "Person caller must see editable:true on OP_VIEW"
        );

        let manage_unknown = execute_control_rpc(
            3,
            &shared,
            &unknown,
            &stop_ctx,
            "hub",
            agent_bus::OP_MANAGE,
            Some(&manage_payload),
        );
        assert!(manage_unknown.ok, "{}", manage_unknown.error);
        let hv: agent_wire::HostView =
            serde_json::from_str(manage_unknown.data.unwrap().get()).unwrap();
        let pv_m = hv.practice.as_ref().expect("OP_MANAGE practice");
        assert!(
            !pv_m.editable,
            "Unknown caller must see editable:false on OP_MANAGE"
        );
        assert!(pv_m.items.iter().all(|i| !i.editable));

        let all_unknown = execute_control_rpc(
            4,
            &shared,
            &unknown,
            &stop_ctx,
            "all",
            agent_bus::OP_MANAGE,
            Some(&manage_payload),
        );
        assert!(all_unknown.ok, "{}", all_unknown.error);
        let all_map: BTreeMap<String, ControlHostResult> =
            serde_json::from_str(all_unknown.data.unwrap().get()).unwrap();
        let local_hv: agent_wire::HostView =
            serde_json::from_str(all_map["hub"].data.as_ref().expect("hub data").get()).unwrap();
        let pv_all = local_hv.practice.as_ref().expect("all OP_MANAGE practice");
        assert!(
            !pv_all.editable,
            "Unknown caller must see editable:false on target=all OP_MANAGE"
        );
        assert!(pv_all.items.iter().all(|i| !i.editable));

        // 2. L2: apply_peer_practice_editable_raw fails closed on malformed payloads
        //    (strips `practice` from partial JSON objects, returns Err on non-objects;
        //    never leaks raw `editable: true`).
        let manage_bytes = serde_json::to_vec(&manage_payload).unwrap();
        let bad_hv_obj = serde_json::value::RawValue::from_string(
            r#"{"host":123,"practice":{"editable":true,"items":[{"editable":true}]}}"#.to_string(),
        )
        .unwrap();
        let stripped = apply_peer_practice_editable_raw(
            &shared,
            &unknown,
            agent_bus::OP_MANAGE,
            &manage_bytes,
            Some(bad_hv_obj),
        )
        .expect("partial JSON object should strip practice cleanly")
        .expect("stripped JSON object");
        assert!(
            !stripped.get().contains("practice") && !stripped.get().contains("editable"),
            "malformed HostView object must have practice stripped: {}",
            stripped.get()
        );

        let non_obj =
            serde_json::value::RawValue::from_string(r#"["editable",true]"#.to_string()).unwrap();
        let err = apply_peer_practice_editable_raw(
            &shared,
            &unknown,
            agent_bus::OP_MANAGE,
            &manage_bytes,
            Some(non_obj),
        )
        .expect_err("non-object malformed payload must return Err (fail closed)");
        assert!(err.contains("decoding practice host view"), "{err}");

        // 3. Opus t228: resolve_peer_caller_for_pid with a genuinely exited child
        //    process PID (and None / nonexistent PID) resolves as PeerCaller::Unknown.
        let mut child = std::process::Command::new("true").spawn().unwrap();
        let dead_pid = child.id() as i32;
        let _ = child.wait().unwrap();
        // The dead pid must be Unknown for the dead-pid reason (no environ on
        // Linux, missing from the process tree on macOS), not because the test's
        // service context is missing or the agent walk errored.
        assert!(
            shared.ctx_share.is_some(),
            "test needs a service context share"
        );
        match resolve_peer_caller_for_pid(Some(dead_pid), &shared) {
            PeerCaller::Unknown(reason) => {
                for setup in [
                    "no local service context",
                    "opening local service",
                    "caller_agent(",
                ] {
                    assert!(
                        !reason.contains(setup),
                        "dead pid was Unknown for a setup reason: {reason}"
                    );
                }
            }
            other => panic!("dead pid must resolve Unknown, got {other:?}"),
        }
        assert!(matches!(
            resolve_peer_caller_for_pid(Some(i32::MAX), &shared),
            PeerCaller::Unknown(_)
        ));
        assert!(matches!(
            resolve_peer_caller_for_pid(None, &shared),
            PeerCaller::Unknown(_)
        ));

        stop_cancel.cancel();
        rpc.stop();
        drop(shared);
        drop(remote_hub);
    }
}
