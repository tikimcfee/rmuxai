//! `ControlServer` lifecycle, flock handoff, `ControlStatusHandle`, and the
//! `control.sock` accept loop.

use std::os::fd::{AsRawFd, OwnedFd};
use std::os::unix::net::UnixListener;
use std::path::{Path, PathBuf};
#[cfg(test)]
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::thread::JoinHandle;
#[cfg(test)]
use std::time::Duration;

use agent_bus::{CancelFn, Conn, Context, FunnelFanout, HostVersionState, RpcServer};
use agent_service::AgentService;
use agent_store::Store;

use super::super::bus_sock::{
    AcceptLoopConfig, AcceptLoopHooks, ActiveConns, LockAttempt, bind_socket_labeled,
    check_socket_dir_labeled, open_lock_file, run_accept_loop, try_flock_nonblocking,
    wait_for_contended_lock, wake_fd,
};
use super::super::root::CtxShare;
use super::super::signals::nonblocking_pipe;
use super::conn::spawn_control_conn;
use super::events::{LocalEventsHub, RemoteEventsHub};
use super::focus::FocusRegistry;
use super::spawn::SpawnTracker;
use super::{CONTROL_EMFILE_REPLY, ControlShared};
#[cfg(test)]
use super::{ControlTestHooks, ControlTestRuntime, MAX_CONTROL_RECV_BYTES_PER_ITER};

/// Configuration for [`ControlServer`].
pub(crate) struct ControlServerConfig {
    pub own_host: String,
    pub bus_dir: PathBuf,
    pub default_termd_namespace: String,
    pub stream_socket: String,
    pub data_socket: Option<PathBuf>,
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
    pub(super) rpc_workers_active: Arc<AtomicUsize>,
}

impl ControlStatusHandle {
    pub(super) fn new(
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

    pub(super) fn set_remote_events_err(&self, reason: String) {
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
    pub(super) fn note_slow_closing(&self) {
        let (lock, cv) = &*self.slow_closing;
        let mut g = lock.lock().unwrap_or_else(|e| e.into_inner());
        *g += 1;
        cv.notify_all();
    }

    #[cfg(test)]
    pub(super) fn slow_closing_count(&self) -> usize {
        *self
            .slow_closing
            .0
            .lock()
            .unwrap_or_else(|e| e.into_inner())
    }

    #[cfg(test)]
    pub(super) fn wait_degraded(&self, timeout: Duration) -> Option<String> {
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
    pub(super) fn wait_serving(&self, want: bool, timeout: Duration) -> bool {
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
                        run_control_server(ServerLoopArgs {
                            listener,
                            cfg,
                            remote_hub,
                            #[cfg(test)]
                            status: status_cl.clone(),
                            outbox_kick: outbox_kick_cl,
                            accept_wake_rd,
                            accept_wake_wr: accept_wake_wr_cl,
                            conn_state,
                            stop: stop_cl,
                            stop_ctx: stop_ctx_cl,
                            #[cfg(test)]
                            test_hooks,
                        });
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
                        run_control_server(ServerLoopArgs {
                            listener,
                            cfg,
                            remote_hub,
                            #[cfg(test)]
                            status: status_cl.clone(),
                            outbox_kick: outbox_kick_cl,
                            accept_wake_rd,
                            accept_wake_wr: accept_wake_wr_cl,
                            conn_state,
                            stop: stop_main,
                            stop_ctx,
                            #[cfg(test)]
                            test_hooks,
                        });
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

struct ServerLoopArgs {
    listener: UnixListener,
    cfg: ControlServerConfig,
    remote_hub: Arc<RemoteEventsHub>,
    #[cfg(test)]
    status: ControlStatusHandle,
    outbox_kick: Arc<std::sync::OnceLock<OutboxKickFn>>,
    accept_wake_rd: OwnedFd,
    accept_wake_wr: Arc<OwnedFd>,
    conn_state: Arc<(Mutex<usize>, Condvar)>,
    stop: Arc<AtomicBool>,
    stop_ctx: Context,
    #[cfg(test)]
    test_hooks: ControlTestHooks,
}

fn run_control_server(args: ServerLoopArgs) {
    let ServerLoopArgs {
        listener,
        cfg,
        remote_hub,
        #[cfg(test)]
        status,
        outbox_kick,
        accept_wake_rd,
        accept_wake_wr,
        conn_state,
        stop,
        stop_ctx,
        #[cfg(test)]
        test_hooks,
    } = args;

    let _ = listener.set_nonblocking(true);
    let bus_instance = cfg.host_ver.bus_instance().to_string();
    let local_hub = LocalEventsHub::new(&cfg.funnel_fanout);
    let shared = Arc::new(ControlShared {
        own_host: cfg.own_host.clone(),
        bus_dir: cfg.bus_dir.clone(),
        stream_socket: cfg.stream_socket,
        data_socket: cfg.data_socket,
        nc: cfg.nc.clone(),
        rpc: cfg.rpc,
        host_ver: cfg.host_ver,
        local_hub,
        remote_hub: Arc::clone(&remote_hub),
        focus: FocusRegistry::new(
            bus_instance,
            cfg.own_host,
            cfg.bus_dir,
            cfg.default_termd_namespace,
            cfg.store,
            cfg.service,
            cfg.nc,
        ),
        ctx_share: cfg.ctx_share,
        serves_tasks: cfg.serves_tasks,
        max_event_out_bytes: cfg.max_event_out_bytes.max(1),
        next_conn_id: AtomicU64::new(1),
        spawn_tracker: Arc::new(SpawnTracker::new()),
        outbox_kick,
        stop_ctx: stop_ctx.clone(),
        #[cfg(test)]
        test_runtime: ControlTestRuntime {
            status,
            sock_sndbuf: cfg.sock_sndbuf,
            max_recv_bytes_per_iter: MAX_CONTROL_RECV_BYTES_PER_ITER,
            peer_caller_override: test_hooks.peer_caller,
            spawn_hook: test_hooks.spawn_hook,
        },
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
