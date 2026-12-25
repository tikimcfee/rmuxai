//! `StreamServer` lifecycle, flock handoff, bus session/reconnect loop,
//! `StreamStatusHandle`, and the `stream.sock` accept loop.

use std::os::fd::{AsRawFd, OwnedFd};
use std::os::unix::net::UnixListener;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;
use std::time::Duration;

use agent_bus::{
    CancelFn, Conn, Context, LinkTracker, MAX_STREAMS_PER_CALLER, MAX_STREAMS_PER_HOST,
    STREAM_WINDOW, ServiceResolver, SharedStreamCaps, StreamCounts, StreamTarget,
    StreamTargetConfig,
};

use super::super::bus_dir_watch::BusDirWatcher;
use super::super::bus_sock::{
    AcceptLoopConfig, AcceptLoopHooks, ActiveConns, LockAttempt, bind_socket_labeled,
    check_socket_dir_labeled, drain_fd, open_lock_file, run_accept_loop, try_flock_nonblocking,
    wait_for_contended_lock, wake_fd,
};
use super::super::root::BusConnector;
use super::super::signals::nonblocking_pipe;
use super::STREAM_EMFILE_REPLY;
use super::conn::{StreamConnContext, spawn_conn_handler};
use super::dp::{DpBridge, StreamDpConfig};

/// Configuration for [`StreamServer`].
pub(crate) struct StreamServerConfig {
    pub own_host: String,
    pub bus_dir: PathBuf,
    pub connect: BusConnector,
    /// Whether this host serves incoming streams (`OP_STREAM` in `--remote-ops`).
    pub serve_target: bool,
    /// Target service resolver (used when `serve_target` is true for remote
    /// streams, and for direct in-process local `transcript/<agent>` dials on
    /// `stream.sock`).
    pub resolver: Option<Arc<dyn ServiceResolver>>,
    pub open_timeout: Duration,
}

struct ActiveTarget {
    target: Mutex<Option<(Arc<StreamTarget>, Conn)>>,
}

impl ActiveTarget {
    fn new() -> Self {
        Self {
            target: Mutex::new(None),
        }
    }

    fn set(&self, t: Option<(Arc<StreamTarget>, Conn)>) {
        let old = std::mem::replace(&mut *self.target.lock().unwrap(), t);
        if let Some((prev, conn)) = old {
            prev.stop();
            conn.close();
        }
    }

    fn snapshot(&self) -> Option<Arc<StreamTarget>> {
        self.target
            .lock()
            .unwrap()
            .as_ref()
            .map(|(t, _)| Arc::clone(t))
    }
}

/// Shared handle allowing `agent bus status` to query serving status and live
/// incoming/outgoing stream counts without holding [`StreamServer`].
#[derive(Clone)]
pub(crate) struct StreamStatusHandle {
    serving: Arc<AtomicBool>,
    tracker: Arc<LinkTracker>,
    target: Arc<ActiveTarget>,
}

impl StreamStatusHandle {
    pub(crate) fn is_serving(&self) -> bool {
        self.serving.load(Ordering::SeqCst)
    }

    pub(crate) fn counts(&self) -> StreamCounts {
        let target = self.target.snapshot();
        self.tracker.stream_counts(target.as_deref())
    }

    #[cfg(test)]
    pub(crate) fn wait_target_idle(&self, timeout: Duration) -> bool {
        match self.target.snapshot() {
            Some(target) => target.wait_idle(timeout),
            None => true,
        }
    }

    #[cfg(test)]
    pub(crate) fn tracker(&self) -> &Arc<LinkTracker> {
        &self.tracker
    }
}

#[cfg(test)]
#[derive(Clone, Default)]
pub(crate) struct LocalStreamTestHooks {
    pub(crate) splice_polls: Option<Arc<AtomicUsize>>,
    pub(crate) on_s2c_full: Option<Arc<dyn Fn() + Send + Sync>>,
    pub(crate) client_sndbuf: Option<libc::c_int>,
    pub(crate) svc_rcvbuf: Option<libc::c_int>,
    pub(crate) on_slot_free: Option<Arc<dyn Fn() + Send + Sync>>,
}

/// Background `<bus_dir>/stream.sock` server hosted by `agent bus run`.
pub(crate) struct StreamServer {
    status: StreamStatusHandle,
    stop: Arc<AtomicBool>,
    stop_cancel: CancelFn,
    accept_wake_wr: Arc<OwnedFd>,
    session_wake_wr: OwnedFd,
    thread: Option<JoinHandle<()>>,
}

impl StreamServer {
    #[cfg(test)]
    pub(crate) fn start_with_lock(
        sock_path: &Path,
        lock_path: Option<&Path>,
        cfg: StreamServerConfig,
    ) -> anyhow::Result<Self> {
        Self::start_with_dp(sock_path, lock_path, cfg, StreamDpConfig::default())
    }

    pub(crate) fn start_with_dp(
        sock_path: &Path,
        lock_path: Option<&Path>,
        cfg: StreamServerConfig,
        dp_cfg: StreamDpConfig,
    ) -> anyhow::Result<Self> {
        Self::start_with_lock_inner(
            sock_path,
            lock_path,
            cfg,
            dp_cfg,
            #[cfg(test)]
            LocalStreamTestHooks::default(),
        )
    }

    #[cfg(test)]
    pub(crate) fn start_with_local_hooks(
        sock_path: &Path,
        lock_path: Option<&Path>,
        cfg: StreamServerConfig,
        hooks: LocalStreamTestHooks,
    ) -> anyhow::Result<Self> {
        Self::start_with_lock_inner(sock_path, lock_path, cfg, StreamDpConfig::default(), hooks)
    }

    fn start_with_lock_inner(
        sock_path: &Path,
        lock_path: Option<&Path>,
        cfg: StreamServerConfig,
        dp_cfg: StreamDpConfig,
        #[cfg(test)] local_hooks: LocalStreamTestHooks,
    ) -> anyhow::Result<Self> {
        check_socket_dir_labeled(sock_path, "bus stream")?;

        let (accept_wake_rd, accept_wake_wr) = nonblocking_pipe()?;
        let accept_wake_wr = Arc::new(accept_wake_wr);
        let (session_wake_rd, session_wake_wr) = nonblocking_pipe()?;
        let stop = Arc::new(AtomicBool::new(false));
        let (stop_ctx, stop_cancel) = Context::with_cancel(&Context::background());
        let tracker = LinkTracker::with_options(
            cfg.own_host.clone(),
            Some(cfg.bus_dir.clone()),
            STREAM_WINDOW,
            cfg.open_timeout,
        );
        let active_target = Arc::new(ActiveTarget::new());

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
                let (listener, socket_file) = bind_socket_labeled(sock_path, "bus stream")?;
                // Perform initial synchronous bus attach if `bus.sock` is already up so
                // `StreamTarget` declares `stream/open/*` and `serves/stream` and
                // `LinkTracker` publishes `bus_up = true` before `start_with_lock` returns.
                // If the bus is not up yet, the session thread parks on `BusDirWatcher`
                // and connects when it appears.
                let dp_active = Arc::new(AtomicBool::new(false));
                let initial = OpenedSession::open(
                    &cfg,
                    &dp_cfg,
                    &active_target,
                    &tracker,
                    &dp_active,
                    &stop_ctx,
                );
                let (ready_tx, ready_rx) = if initial.is_some() {
                    let (tx, rx) = std::sync::mpsc::sync_channel::<()>(1);
                    (Some(tx), Some(rx))
                } else {
                    (None, None)
                };
                let serving = Arc::new(AtomicBool::new(true));
                let status = StreamStatusHandle {
                    serving: Arc::clone(&serving),
                    tracker: Arc::clone(&tracker),
                    target: Arc::clone(&active_target),
                };

                let stop_cl = Arc::clone(&stop);
                let serving_cl = Arc::clone(&serving);
                let tracker_cl = Arc::clone(&tracker);
                let target_cl = Arc::clone(&active_target);
                let accept_wake_wr_cl = Arc::clone(&accept_wake_wr);
                let stop_ctx_cl = stop_ctx.clone();
                let thread = std::thread::Builder::new()
                    .name("bus-stream-srv".into())
                    .spawn(move || {
                        StreamServerLoop {
                            listener,
                            cfg,
                            dp_cfg,
                            dp_active,
                            initial_session: initial,
                            initial_ready: ready_tx,
                            tracker: tracker_cl,
                            active_target: target_cl,
                            accept_wake_rd,
                            accept_wake_wr: accept_wake_wr_cl,
                            session_wake_rd,
                            stop: stop_cl,
                            stop_ctx: stop_ctx_cl,
                            #[cfg(test)]
                            local_hooks,
                        }
                        .run();
                        serving_cl.store(false, Ordering::SeqCst);
                        // Unlink stream.sock BEFORE releasing stream.lock so a waiting
                        // successor never observes our stale socket path.
                        drop(socket_file);
                        drop(lock_file);
                    })
                    .map_err(|e| {
                        active_target.set(None);
                        anyhow::anyhow!("spawning bus stream server thread: {e}")
                    })?;
                if let Some(rx) = ready_rx {
                    let _ = rx.recv();
                }
                Ok(Self {
                    status,
                    stop,
                    stop_cancel,
                    accept_wake_wr,
                    session_wake_wr,
                    thread: Some(thread),
                })
            }
            Some((lp, LockAttempt::Contended(lock_file))) => {
                eprintln!(
                    "agent bus: waiting for previous stream server on {} to release {}",
                    sock_path.display(),
                    lp.display()
                );
                let serving = Arc::new(AtomicBool::new(false));
                let status = StreamStatusHandle {
                    serving: Arc::clone(&serving),
                    tracker: Arc::clone(&tracker),
                    target: Arc::clone(&active_target),
                };
                let stop_main = Arc::clone(&stop);
                let serving_cl = Arc::clone(&serving);
                let tracker_cl = Arc::clone(&tracker);
                let target_cl = Arc::clone(&active_target);
                let sock_owned = sock_path.to_path_buf();
                let accept_wake_wr_cl = Arc::clone(&accept_wake_wr);

                let thread = std::thread::Builder::new()
                    .name("bus-stream-srv".into())
                    .spawn(move || {
                        let lock_file = match wait_for_contended_lock(
                            lock_file,
                            "bus-stream-lock",
                            accept_wake_rd.as_raw_fd(),
                            &stop_main,
                        ) {
                            Ok(Some(f)) => f,
                            Ok(None) => {
                                drop(accept_wake_rd);
                                drop(session_wake_rd);
                                return;
                            }
                            Err(e) => {
                                eprintln!(
                                    "agent bus: stream lock wait failed on {}: {e:#}",
                                    sock_owned.display()
                                );
                                drop(accept_wake_rd);
                                drop(session_wake_rd);
                                return;
                            }
                        };
                        let (listener, socket_file) =
                            match bind_socket_labeled(&sock_owned, "bus stream") {
                                Ok(pair) => pair,
                                Err(e) => {
                                    eprintln!(
                                        "agent bus: stream server not started on {}: {e:#}",
                                        sock_owned.display()
                                    );
                                    drop(lock_file);
                                    return;
                                }
                            };
                        let dp_active = Arc::new(AtomicBool::new(false));
                        let initial = OpenedSession::open(
                            &cfg,
                            &dp_cfg,
                            &target_cl,
                            &tracker_cl,
                            &dp_active,
                            &stop_ctx,
                        );
                        serving_cl.store(true, Ordering::SeqCst);
                        StreamServerLoop {
                            listener,
                            cfg,
                            dp_cfg,
                            dp_active,
                            initial_session: initial,
                            initial_ready: None,
                            tracker: tracker_cl,
                            active_target: target_cl,
                            accept_wake_rd,
                            accept_wake_wr: accept_wake_wr_cl,
                            session_wake_rd,
                            stop: stop_main,
                            stop_ctx,
                            #[cfg(test)]
                            local_hooks,
                        }
                        .run();
                        serving_cl.store(false, Ordering::SeqCst);
                        drop(socket_file);
                        drop(lock_file);
                    })
                    .map_err(|e| anyhow::anyhow!("spawning bus stream server thread: {e}"))?;

                Ok(Self {
                    status,
                    stop,
                    stop_cancel,
                    accept_wake_wr,
                    session_wake_wr,
                    thread: Some(thread),
                })
            }
        }
    }

    pub(crate) fn status_handle(&self) -> StreamStatusHandle {
        self.status.clone()
    }

    #[cfg(test)]
    pub(crate) fn counts(&self) -> StreamCounts {
        self.status.counts()
    }

    /// Stops `stream.sock`, undeclares `serves/stream`, aborts active streams,
    /// joins all threads, unlinks `stream.sock`, and releases `stream.lock`.
    pub(crate) fn stop(&mut self) {
        self.stop.store(true, Ordering::SeqCst);
        self.stop_cancel.cancel();
        wake_fd(self.accept_wake_wr.as_raw_fd());
        wake_fd(self.session_wake_wr.as_raw_fd());
        self.status.tracker.stop();
        if let Some(t) = self.thread.take() {
            let _ = t.join();
        }
    }
}

impl Drop for StreamServer {
    fn drop(&mut self) {
        self.stop();
    }
}

/// Live bus connections and optional Data Plane bridge for one `agent-busd`
/// session lifetime.
struct OpenedSession {
    alive_conn: Conn,
    op_conn: Conn,
    dp_bridge: Option<DpBridge>,
}

impl OpenedSession {
    fn open(
        cfg: &StreamServerConfig,
        dp_cfg: &StreamDpConfig,
        active_target: &Arc<ActiveTarget>,
        tracker: &Arc<LinkTracker>,
        dp_active: &Arc<AtomicBool>,
        stop_ctx: &Context,
    ) -> Option<Self> {
        let alive_conn = (cfg.connect)().ok()?;
        let op_conn = match (cfg.connect)() {
            Ok(c) => c,
            Err(_) => {
                alive_conn.close();
                return None;
            }
        };
        let shared_caps = dp_cfg
            .shared_caps
            .clone()
            .unwrap_or_else(|| SharedStreamCaps::new(MAX_STREAMS_PER_HOST, MAX_STREAMS_PER_CALLER));
        if cfg.serve_target
            && let Some(resolver) = &cfg.resolver
        {
            match (cfg.connect)() {
                Ok(target_conn) => {
                    let mut tcfg = StreamTargetConfig::new(cfg.own_host.clone());
                    tcfg.max_streams_per_host = MAX_STREAMS_PER_HOST;
                    tcfg.max_streams_per_caller = MAX_STREAMS_PER_CALLER;
                    tcfg.open_timeout = cfg.open_timeout;
                    tcfg.shared_caps = Some(Arc::clone(&shared_caps));
                    match StreamTarget::start(target_conn.clone(), tcfg, Arc::clone(resolver)) {
                        Ok(t) => active_target.set(Some((Arc::new(t), target_conn))),
                        Err(e) => {
                            eprintln!("agent bus: stream target not started: {e:#}");
                            target_conn.close();
                            alive_conn.close();
                            op_conn.close();
                            return None;
                        }
                    }
                }
                Err(_) => {
                    alive_conn.close();
                    op_conn.close();
                    return None;
                }
            }
        }
        let dp_bridge = DpBridge::start(
            cfg,
            dp_cfg,
            &op_conn,
            tracker,
            dp_active,
            stop_ctx,
            &shared_caps,
        );
        Some(Self {
            alive_conn,
            op_conn,
            dp_bridge,
        })
    }

    fn teardown(self, active_target: &ActiveTarget) {
        if let Some(bridge) = self.dp_bridge {
            bridge.stop();
        }
        active_target.set(None);
        self.alive_conn.close();
        self.op_conn.close();
    }
}

/// Runtime state for the `bus-stream-srv` thread driving the bus session
/// reconnect loop and the `stream.sock` accept loop.
struct StreamServerLoop {
    listener: UnixListener,
    cfg: StreamServerConfig,
    dp_cfg: StreamDpConfig,
    dp_active: Arc<AtomicBool>,
    initial_session: Option<OpenedSession>,
    initial_ready: Option<std::sync::mpsc::SyncSender<()>>,
    tracker: Arc<LinkTracker>,
    active_target: Arc<ActiveTarget>,
    accept_wake_rd: OwnedFd,
    accept_wake_wr: Arc<OwnedFd>,
    session_wake_rd: OwnedFd,
    stop: Arc<AtomicBool>,
    stop_ctx: Context,
    #[cfg(test)]
    local_hooks: LocalStreamTestHooks,
}

impl StreamServerLoop {
    fn run(self) {
        let Self {
            listener,
            cfg,
            dp_cfg,
            dp_active,
            initial_session,
            mut initial_ready,
            tracker,
            active_target,
            accept_wake_rd,
            accept_wake_wr,
            session_wake_rd,
            stop,
            stop_ctx,
            #[cfg(test)]
            local_hooks,
        } = self;

        let _ = listener.set_nonblocking(true);

        let conn_ctx = Arc::new(StreamConnContext {
            bus_dir: cfg.bus_dir.clone(),
            own_host: cfg.own_host.clone(),
            local_resolver: cfg.resolver.clone(),
            local_streams: Arc::new(AtomicUsize::new(0)),
            tracker: Arc::clone(&tracker),
            dp_cfg: dp_cfg.clone(),
            dp_active: Arc::clone(&dp_active),
            stop: Arc::clone(&stop),
            stop_ctx: stop_ctx.clone(),
            #[cfg(test)]
            local_hooks,
        });

        // 1. Spawn bus session & BusDirWatcher reconnect thread.
        let bus_dir = cfg.bus_dir.clone();
        let tracker_sess = Arc::clone(&tracker);
        let target_sess = Arc::clone(&active_target);
        let stop_sess = Arc::clone(&stop);
        let stop_ctx_sess = stop_ctx.clone();
        let dp_cfg_sess = dp_cfg;
        let dp_active_sess = dp_active;
        let session_thread = std::thread::Builder::new()
            .name("bus-stream-session".into())
            .spawn(move || {
                let mut pending = initial_session;
                let mut watcher = BusDirWatcher::open(&bus_dir);
                while !stop_sess.load(Ordering::SeqCst) {
                    let session = match pending.take() {
                        Some(p) => Some(p),
                        None => {
                            initial_ready.take();
                            drain_fd(session_wake_rd.as_raw_fd());
                            if stop_sess.load(Ordering::SeqCst) {
                                break;
                            }
                            watcher.refresh(&bus_dir);
                            OpenedSession::open(
                                &cfg,
                                &dp_cfg_sess,
                                &target_sess,
                                &tracker_sess,
                                &dp_active_sess,
                                &stop_ctx_sess,
                            )
                        }
                    };
                    if let Some(session) = session {
                        let ready = initial_ready.take();
                        let _ = tracker_sess.run_session_with_ready(
                            session.alive_conn.clone(),
                            session.op_conn.clone(),
                            &stop_ctx_sess,
                            move || {
                                if let Some(tx) = ready {
                                    let _ = tx.try_send(());
                                }
                            },
                        );
                        // Session ended (bus dropped or stopping): stop DP bridge and target cleanly.
                        session.teardown(&target_sess);
                        if stop_sess.load(Ordering::SeqCst) {
                            break;
                        }
                        watcher = BusDirWatcher::open(&bus_dir);
                        continue;
                    }
                    if stop_sess.load(Ordering::SeqCst) {
                        break;
                    }
                    watcher.wait_or_wake(session_wake_rd.as_raw_fd(), &stop_sess);
                }
                target_sess.set(None);
                drop(session_wake_rd);
            })
            .ok();

        // 2. Accept loop on `stream.sock` (event-driven poll(2), zero timers).
        // Hold one spare fd (`/dev/null`) for the EMFILE/ENFILE reserve-fd trick
        // when no active `stream.sock` connection exists to wake a paused accept.
        let conns = ActiveConns::new(accept_wake_wr);
        let mut emfile_reply = STREAM_EMFILE_REPLY.to_vec();
        emfile_reply.push(b'\n');
        run_accept_loop(
            &listener,
            &accept_wake_rd,
            &stop,
            &conns.state,
            &conns.close_seq,
            AcceptLoopConfig {
                label: "stream.sock",
                emfile_reply: &emfile_reply,
            },
            AcceptLoopHooks {
                accept_fn: |ln: &UnixListener| ln.accept(),
                open_reserve: || std::fs::File::open("/dev/null").ok(),
                on_accept: |sock| {
                    spawn_conn_handler(sock, Arc::clone(&conn_ctx), &conns);
                },
                on_poll: || {},
            },
        );

        drop(listener);
        drop(accept_wake_rd);

        // Stop tracker & target before joining connections so every dial, watch_links,
        // and active pump exits immediately.
        active_target.set(None);
        tracker.stop();
        if let Some(t) = session_thread {
            let _ = t.join();
        }
        conns.wait_zero();
    }
}
