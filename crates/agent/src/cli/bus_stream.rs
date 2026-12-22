//! Local `<bus_dir>/stream.sock` server hosted inside `agent bus run`.
//!
//! Speaks a tiny 1-line JSON selection header over a mode-0600, UID-checked
//! Unix socket (zero Zenoh dependency for local viewers):
//! - `{"op":"dial","host":"H","service":"S"}\n` -> `{"ok":true}\n` then raw
//!   bidirectional bytes (or `{"ok":false,"code":"...","message":"..."}\n` + close).
//! - `{"op":"watch_links"}\n` -> NDJSON `{"ev":"bus",...}` and
//!   `{"ev":"link","host","up","reason"?,"ver"}` events.
//! - `{"op":"probe","reason":"wake|network|manual"}\n` -> `{"ok":true}\n`.
//!
//! Bus reconnection reuses [`super::bus_dir_watch::BusDirWatcher`] (Linux
//! inotify / macOS kqueue, zero timers).

use std::io;
use std::os::fd::{AsRawFd, OwnedFd, RawFd};
use std::os::unix::net::{UnixListener, UnixStream};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;
use std::time::Duration;

use agent_bus::dp::{
    DEFAULT_DP_PORT, DpAuditHandlerFn, DpDialParams, DpIpcAuditEvent, DpIpcClient, DpIpcResp,
    dp_socket_path, peer_dp_addr,
};
use agent_bus::{
    AliveToken, CancelFn, CappedServiceResolver, Conn, Context, DEFAULT_RPC_TIMEOUT,
    DpNudgeRequest, LinkTracker, LinkTryRecv, MAX_STREAMS_PER_CALLER, MAX_STREAMS_PER_HOST,
    ResolvedService, RpcClient, STREAM_WINDOW, ServiceResolver, SharedStreamCaps, StreamCounts,
    StreamDialError, StreamErrorCode, StreamOpenReply, StreamSockReq, StreamTarget,
    StreamTargetConfig, serves_dp_key,
};
use agent_store::{CommandRecord, Store, Time};

use super::bus_dir_watch::BusDirWatcher;
use super::bus_sock::{
    AcceptLoopConfig, AcceptLoopHooks, ActiveConns, HeaderRead, LockAttempt, bind_socket_labeled,
    bus_dir_file_path, check_socket_dir_labeled, configure_nosigpipe, drain_fd,
    is_peer_write_closed, open_lock_file, read_header_line, run_accept_loop, send_nosigpipe,
    try_flock_nonblocking, wait_for_contended_lock, wake_fd, write_reply_line,
};
use super::root::BusConnector;
use super::signals::nonblocking_pipe;

/// Socket filename inside `<data dir>/bus/` served by `agent bus run`
/// (always alongside `bus.sock`).
pub(crate) const BUS_STREAM_SOCKET_FILE: &str = "stream.sock";

/// Advisory flock guarding `stream.sock` across overlapping `agent bus run`
/// restarts so a successor waits on a kernel lock event for the predecessor
/// to unlink `stream.sock` before binding.
pub(crate) const BUS_STREAM_LOCK_FILE: &str = "stream.lock";

/// Maximum byte length of the initial 1-line JSON selection header on `stream.sock`.
const MAX_HEADER_LINE: usize = 4096;

/// Maximum buffered outbound NDJSON bytes for a single `watch_links` client
/// before disconnecting it so a stalled watcher never wastes memory or blocks others.
const MAX_WATCH_OUT_BYTES: usize = 64 * 1024;

/// Reply line sent to a peer accepted via the `/dev/null` reserve FD under `EMFILE`.
const STREAM_EMFILE_REPLY: &[u8] =
    br#"{"ok":false,"code":"too_many","message":"too many open files on bus stream server"}"#;

/// Returns the absolute path `<bus_dir>/stream.sock`.
pub(crate) fn stream_socket_path(bus_dir: &Path) -> PathBuf {
    bus_dir_file_path(bus_dir, BUS_STREAM_SOCKET_FILE)
}

/// Returns the absolute path `<bus_dir>/stream.lock`.
pub(crate) fn stream_lock_path(bus_dir: &Path) -> PathBuf {
    bus_dir_file_path(bus_dir, BUS_STREAM_LOCK_FILE)
}

/// Data Plane (`rmux-dp/1`) wiring options for [`StreamServer`].
#[derive(Clone)]
pub(crate) struct StreamDpConfig {
    /// Whether the QUIC Data Plane is enabled on this host.
    pub enabled: bool,
    /// `true` when this host is a hub accepting inbound QUIC connections (never
    /// dials leaves over UDP directly; uses `OP_DP_NUDGE` instead).
    pub is_hub: bool,
    /// Default Data Plane UDP port when resolving a leaf -> hub address from
    /// `peers/<hub>.json`'s bundle URL.
    pub dp_port: u16,
    /// Optional metadata-only `command_log` audit handler for `<bus_dir>/data.sock`
    /// channel open/close events (NEVER receives payload bytes).
    pub channel_audit: Option<DpAuditHandlerFn>,
    /// Optional shared incoming stream cap counter enforcing
    /// `MAX_STREAMS_PER_HOST` / `MAX_STREAMS_PER_CALLER` across Zenoh + QUIC (`I4`).
    pub shared_caps: Option<Arc<SharedStreamCaps>>,
}

impl std::fmt::Debug for StreamDpConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("StreamDpConfig")
            .field("enabled", &self.enabled)
            .field("is_hub", &self.is_hub)
            .field("dp_port", &self.dp_port)
            .field("channel_audit", &self.channel_audit.is_some())
            .field("shared_caps", &self.shared_caps.is_some())
            .finish()
    }
}

impl Default for StreamDpConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            is_hub: false,
            dp_port: DEFAULT_DP_PORT,
            channel_audit: None,
            shared_caps: None,
        }
    }
}

/// Builds a metadata-only `command_log` audit callback for `<bus_dir>/data.sock`
/// channel opens and closes (recording caller, capability, mode, close reason,
/// and duration — NEVER payload bytes).
pub(crate) fn new_channel_audit_handler(
    store: Arc<Store>,
    own_host: String,
    build_id: String,
    on_history: Option<Arc<dyn Fn() + Send + Sync>>,
) -> DpAuditHandlerFn {
    Arc::new(move |ev: DpIpcAuditEvent| {
        let (args, duration_ms) = match ev {
            DpIpcAuditEvent::ChannelOpen {
                verified_caller,
                capability,
                mode,
            } => (
                vec![
                    "data".into(),
                    "open".into(),
                    capability,
                    "--from".into(),
                    verified_caller,
                    "--mode".into(),
                    mode,
                ],
                0i64,
            ),
            DpIpcAuditEvent::ChannelClose {
                verified_caller,
                capability,
                mode,
                reason,
                duration_ms,
            } => (
                vec![
                    "data".into(),
                    "close".into(),
                    capability,
                    "--from".into(),
                    verified_caller,
                    "--mode".into(),
                    mode,
                    "--why".into(),
                    reason,
                ],
                duration_ms as i64,
            ),
        };
        let mut rec = CommandRecord {
            started_at: Time::now(),
            duration_ms,
            host: own_host.clone(),
            args,
            build: build_id.clone(),
            ..Default::default()
        };
        if store.log_command(&mut rec).is_ok()
            && let Some(cb) = on_history.as_deref()
        {
            cb();
        }
    })
}

/// Handles an inbound `OP_DP_NUDGE` RPC (`rmux/<leaf>/rpc/dp_nudge/<caller>`)
/// on an outbound-only leaf: verifies `caller` is a trusted hub peer with a
/// bundle URL, resolves `peer_dp_addr(bundle.url, port)`, and calls
/// `DpIpcClient::dial_peer` so leaf's `agent-busd` dials immediately (`I6`).
pub(crate) fn handle_dp_nudge(
    bus_dir: &Path,
    own_host: &str,
    dp_enabled: bool,
    default_dp_port: u16,
    caller: &str,
    req: DpNudgeRequest,
) -> anyhow::Result<()> {
    if !dp_enabled {
        anyhow::bail!("data plane is disabled on {own_host}");
    }
    let peers = agent_bus::load_peers(bus_dir)?;
    let Some(peer) = peers
        .iter()
        .find(|p| p.host.eq_ignore_ascii_case(caller) && !p.url.is_empty())
    else {
        anyhow::bail!("dp_nudge caller {caller:?} is not a trusted hub with a url on {own_host}");
    };
    let port = if req.dp_port > 0 {
        req.dp_port
    } else if default_dp_port > 0 {
        default_dp_port
    } else {
        DEFAULT_DP_PORT
    };
    let addr = peer_dp_addr(&peer.url, port)?;
    DpIpcClient::dial_peer(&dp_socket_path(bus_dir), &peer.host, &addr)
}

/// Active `<bus_dir>/dp.sock` reverse-IPC bridges (`RegisterTargetResolver`,
/// `RegisterNudgeHandler`, `LinkTracker` peer-up notifier, and `serves/dp`
/// liveliness token) tied to one live bus session.
struct DpBridge {
    active_flag: Arc<AtomicBool>,
    serves_dp_token: Option<AliveToken>,
    stop: Arc<AtomicBool>,
    resolver_wake_wr: Option<OwnedFd>,
    resolver_thread: Option<JoinHandle<()>>,
    nudge_wake_wr: Option<OwnedFd>,
    nudge_thread: Option<JoinHandle<()>>,
    audit_wake_wr: Option<OwnedFd>,
    audit_thread: Option<JoinHandle<()>>,
    link_up_tx: Option<std::sync::mpsc::SyncSender<String>>,
    link_up_thread: Option<JoinHandle<()>>,
    tracker: Arc<LinkTracker>,
}

impl DpBridge {
    fn start(
        cfg: &StreamServerConfig,
        dp_cfg: &StreamDpConfig,
        op_conn: &Conn,
        tracker: &Arc<LinkTracker>,
        active_flag: &Arc<AtomicBool>,
        stop_ctx: &Context,
        shared_caps: &Arc<SharedStreamCaps>,
    ) -> Option<Self> {
        if !dp_cfg.enabled {
            return None;
        }
        let dp_sock = dp_socket_path(&cfg.bus_dir);
        if !dp_sock.exists() {
            return None;
        }

        let stop = Arc::new(AtomicBool::new(false));

        // 1. Register target resolver synchronously BEFORE advertising `serves/dp`
        //    so inbound QUIC streams always hit `BusServiceResolver` (`I3`) and
        //    share the exact same `SharedStreamCaps` counter as Zenoh (`I4`).
        let (resolver_wake_wr, resolver_thread) = if cfg.serve_target
            && let Some(resolver) = &cfg.resolver
        {
            match DpIpcClient::connect_target_resolver(&dp_sock) {
                Ok(sock) => match nonblocking_pipe() {
                    Ok((wake_rd, wake_wr)) => {
                        let res_cl: Arc<dyn ServiceResolver> =
                            Arc::new(CappedServiceResolver::new(
                                Arc::clone(resolver),
                                Arc::clone(shared_caps),
                            ));
                        let stop_cl = Arc::clone(&stop);
                        match std::thread::Builder::new()
                            .name("bus-dp-resolver".into())
                            .spawn(move || {
                                let _ = DpIpcClient::run_target_resolver_loop_with_wake(
                                    sock,
                                    res_cl,
                                    stop_cl,
                                    wake_rd.as_raw_fd(),
                                );
                                drop(wake_rd);
                            }) {
                            Ok(t) => (Some(wake_wr), Some(t)),
                            Err(e) => {
                                eprintln!("agent bus: dp target resolver thread failed: {e}");
                                return None;
                            }
                        }
                    }
                    Err(e) => {
                        eprintln!("agent bus: dp target resolver pipe failed: {e}");
                        return None;
                    }
                },
                Err(e) => {
                    tracing::debug!(error = %e, "dp.sock target resolver connect skipped");
                    return None;
                }
            }
        } else {
            // Even without `serve_target`, verify `dp.sock` is live before declaring `serves/dp`.
            if DpIpcClient::status(&dp_sock).is_err() {
                return None;
            }
            (None, None)
        };

        // 2. On hub, register hub -> leaf nudge handler synchronously BEFORE
        //    advertising `serves/dp` (`I6`).
        let (nudge_wake_wr, nudge_thread) = if dp_cfg.is_hub {
            match DpIpcClient::connect_nudge_handler(&dp_sock) {
                Ok(sock) => match nonblocking_pipe() {
                    Ok((wake_rd, wake_wr)) => {
                        let stop_cl = Arc::clone(&stop);
                        let conn_cl = op_conn.clone();
                        let ctx_cl = stop_ctx.clone();
                        let timeout = cfg.open_timeout;
                        let handler: agent_bus::dp::DpNudgeHandlerFn =
                            Arc::new(move |leaf_host, dp_port| {
                                RpcClient::new(conn_cl.clone(), timeout)
                                    .dp_nudge(&ctx_cl, leaf_host, dp_port)
                            });
                        match std::thread::Builder::new()
                            .name("bus-dp-nudge-srv".into())
                            .spawn(move || {
                                let _ = DpIpcClient::run_nudge_handler_loop_with_wake(
                                    sock,
                                    handler,
                                    stop_cl,
                                    wake_rd.as_raw_fd(),
                                );
                                drop(wake_rd);
                            }) {
                            Ok(t) => (Some(wake_wr), Some(t)),
                            Err(e) => {
                                eprintln!("agent bus: dp nudge handler thread failed: {e}");
                                stop.store(true, Ordering::SeqCst);
                                if let Some(wr) = resolver_wake_wr {
                                    wake_fd(wr.as_raw_fd());
                                }
                                if let Some(t) = resolver_thread {
                                    let _ = t.join();
                                }
                                return None;
                            }
                        }
                    }
                    Err(e) => {
                        eprintln!("agent bus: dp nudge pipe failed: {e}");
                        stop.store(true, Ordering::SeqCst);
                        if let Some(wr) = resolver_wake_wr {
                            wake_fd(wr.as_raw_fd());
                        }
                        if let Some(t) = resolver_thread {
                            let _ = t.join();
                        }
                        return None;
                    }
                },
                Err(e) => {
                    tracing::debug!(error = %e, "dp.sock nudge handler connect skipped");
                    stop.store(true, Ordering::SeqCst);
                    if let Some(wr) = resolver_wake_wr {
                        wake_fd(wr.as_raw_fd());
                    }
                    if let Some(t) = resolver_thread {
                        let _ = t.join();
                    }
                    return None;
                }
            }
        } else {
            (None, None)
        };

        // 2b. Connect metadata-only `data.sock` channel audit handler (independent
        //     of `serve_target`, since `data.sock` uses fleet-wide trust).
        let (audit_wake_wr, audit_thread) = if let Some(audit_fn) = &dp_cfg.channel_audit {
            match DpIpcClient::connect_audit_handler(&dp_sock) {
                Ok(sock) => match nonblocking_pipe() {
                    Ok((wake_rd, wake_wr)) => {
                        let cb = Arc::clone(audit_fn);
                        let stop_cl = Arc::clone(&stop);
                        match std::thread::Builder::new()
                            .name("bus-dp-audit".into())
                            .spawn(move || {
                                let _ = DpIpcClient::run_audit_handler_loop_with_wake(
                                    sock,
                                    cb,
                                    stop_cl,
                                    wake_rd.as_raw_fd(),
                                );
                                drop(wake_rd);
                            }) {
                            Ok(t) => (Some(wake_wr), Some(t)),
                            Err(e) => {
                                eprintln!("agent bus: dp audit handler thread failed: {e}");
                                (None, None)
                            }
                        }
                    }
                    Err(e) => {
                        eprintln!("agent bus: dp audit pipe failed: {e}");
                        (None, None)
                    }
                },
                Err(e) => {
                    tracing::debug!(error = %e, "dp.sock audit handler connect skipped");
                    (None, None)
                }
            }
        } else {
            (None, None)
        };

        // 3. Wire `LinkTracker` peer-up events -> `DpIpcClient::notify_link_up`
        //    on a dedicated non-blocking worker so `udp_failed` clears strictly
        //    on events without ever blocking liveliness processing (`J9`).
        let (link_up_tx, link_up_rx) = std::sync::mpsc::sync_channel::<String>(64);
        let dp_sock_lu = dp_sock.clone();
        let link_up_thread = std::thread::Builder::new()
            .name("bus-dp-linkup".into())
            .spawn(move || {
                while let Ok(host) = link_up_rx.recv() {
                    let _ = DpIpcClient::notify_link_up(&dp_sock_lu, &host);
                }
            })
            .ok();
        let hook_tx = link_up_tx.clone();
        tracker.set_on_peer_link_up(Some(Arc::new(move |host| {
            let _ = hook_tx.try_send(host.to_string());
        })));

        // 4. Declare `rmux/<own_host>/serves/dp` strictly AFTER resolver & nudge
        //    handlers are installed so peers never race half-wired DP state.
        let serves_dp_token = match op_conn.declare_alive(&serves_dp_key(&cfg.own_host)) {
            Ok(tok) => {
                let _ = op_conn.flush_timeout(cfg.open_timeout);
                Some(tok)
            }
            Err(e) => {
                eprintln!("agent bus: declaring serves/dp failed: {e:#}");
                None
            }
        };

        active_flag.store(true, Ordering::SeqCst);
        Some(Self {
            active_flag: Arc::clone(active_flag),
            serves_dp_token,
            stop,
            resolver_wake_wr,
            resolver_thread,
            nudge_wake_wr,
            nudge_thread,
            audit_wake_wr,
            audit_thread,
            link_up_tx: Some(link_up_tx),
            link_up_thread,
            tracker: Arc::clone(tracker),
        })
    }

    fn stop(mut self) {
        self.active_flag.store(false, Ordering::SeqCst);
        if let Some(mut tok) = self.serves_dp_token.take() {
            let _ = tok.undeclare();
        }
        self.tracker.set_on_peer_link_up(None);
        drop(self.link_up_tx.take());
        if let Some(t) = self.link_up_thread.take() {
            let _ = t.join();
        }
        self.stop.store(true, Ordering::SeqCst);
        if let Some(wr) = self.resolver_wake_wr.take() {
            wake_fd(wr.as_raw_fd());
        }
        if let Some(wr) = self.nudge_wake_wr.take() {
            wake_fd(wr.as_raw_fd());
        }
        if let Some(wr) = self.audit_wake_wr.take() {
            wake_fd(wr.as_raw_fd());
        }
        if let Some(t) = self.resolver_thread.take() {
            let _ = t.join();
        }
        if let Some(t) = self.nudge_thread.take() {
            let _ = t.join();
        }
        if let Some(t) = self.audit_thread.take() {
            let _ = t.join();
        }
    }
}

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
/// incoming/outgoing stream counts without holding `StreamServer`.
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
                let initial = try_open_session(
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
                        run_stream_server(
                            listener,
                            cfg,
                            dp_cfg,
                            dp_active,
                            initial,
                            ready_tx,
                            tracker_cl,
                            target_cl,
                            accept_wake_rd,
                            accept_wake_wr_cl,
                            session_wake_rd,
                            stop_cl,
                            stop_ctx_cl,
                            #[cfg(test)]
                            local_hooks,
                        );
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
                        let initial = try_open_session(
                            &cfg,
                            &dp_cfg,
                            &target_cl,
                            &tracker_cl,
                            &dp_active,
                            &stop_ctx,
                        );
                        serving_cl.store(true, Ordering::SeqCst);
                        run_stream_server(
                            listener,
                            cfg,
                            dp_cfg,
                            dp_active,
                            initial,
                            None,
                            tracker_cl,
                            target_cl,
                            accept_wake_rd,
                            accept_wake_wr_cl,
                            session_wake_rd,
                            stop_main,
                            stop_ctx,
                            #[cfg(test)]
                            local_hooks,
                        );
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

fn try_open_session(
    cfg: &StreamServerConfig,
    dp_cfg: &StreamDpConfig,
    active_target: &Arc<ActiveTarget>,
    tracker: &Arc<LinkTracker>,
    dp_active: &Arc<AtomicBool>,
    stop_ctx: &Context,
) -> Option<(Conn, Conn, Option<DpBridge>)> {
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
    Some((alive_conn, op_conn, dp_bridge))
}

#[allow(clippy::too_many_arguments)]
fn run_stream_server(
    listener: UnixListener,
    cfg: StreamServerConfig,
    dp_cfg: StreamDpConfig,
    dp_active: Arc<AtomicBool>,
    initial_session: Option<(Conn, Conn, Option<DpBridge>)>,
    mut initial_ready: Option<std::sync::mpsc::SyncSender<()>>,
    tracker: Arc<LinkTracker>,
    active_target: Arc<ActiveTarget>,
    accept_wake_rd: OwnedFd,
    accept_wake_wr: Arc<OwnedFd>,
    session_wake_rd: OwnedFd,
    stop: Arc<AtomicBool>,
    stop_ctx: Context,
    #[cfg(test)] local_hooks: LocalStreamTestHooks,
) {
    let _ = listener.set_nonblocking(true);

    // 1. Spawn bus session & BusDirWatcher reconnect thread.
    let bus_dir = cfg.bus_dir.clone();
    let local_bus_dir = cfg.bus_dir.clone();
    let own_host = cfg.own_host.clone();
    let local_resolver = cfg.resolver.clone();
    let local_streams = Arc::new(AtomicUsize::new(0));
    let tracker_sess = Arc::clone(&tracker);
    let target_sess = Arc::clone(&active_target);
    let stop_sess = Arc::clone(&stop);
    let stop_ctx_sess = stop_ctx.clone();
    let dp_cfg_sess = dp_cfg.clone();
    let dp_active_sess = Arc::clone(&dp_active);
    let session_thread = std::thread::Builder::new()
        .name("bus-stream-session".into())
        .spawn(move || {
            let mut pending = initial_session;
            let mut watcher = BusDirWatcher::open(&bus_dir);
            while !stop_sess.load(Ordering::SeqCst) {
                let triple = match pending.take() {
                    Some(p) => Some(p),
                    None => {
                        initial_ready.take();
                        drain_fd(session_wake_rd.as_raw_fd());
                        if stop_sess.load(Ordering::SeqCst) {
                            break;
                        }
                        watcher.refresh(&bus_dir);
                        try_open_session(
                            &cfg,
                            &dp_cfg_sess,
                            &target_sess,
                            &tracker_sess,
                            &dp_active_sess,
                            &stop_ctx_sess,
                        )
                    }
                };
                if let Some((alive_conn, op_conn, dp_bridge)) = triple {
                    let ready = initial_ready.take();
                    let _ = tracker_sess.run_session_with_ready(
                        alive_conn.clone(),
                        op_conn.clone(),
                        &stop_ctx_sess,
                        move || {
                            if let Some(tx) = ready {
                                let _ = tx.try_send(());
                            }
                        },
                    );
                    // Session ended (bus dropped or stopping): stop DP bridge and target cleanly.
                    if let Some(bridge) = dp_bridge {
                        bridge.stop();
                    }
                    target_sess.set(None);
                    alive_conn.close();
                    op_conn.close();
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
                spawn_conn_handler(
                    sock,
                    local_bus_dir.clone(),
                    own_host.clone(),
                    local_resolver.clone(),
                    Arc::clone(&local_streams),
                    Arc::clone(&tracker),
                    dp_cfg.clone(),
                    Arc::clone(&dp_active),
                    Arc::clone(&stop),
                    stop_ctx.clone(),
                    &conns,
                    #[cfg(test)]
                    local_hooks.clone(),
                );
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

/// RAII slot capping concurrent local in-process `transcript/<agent>` streams
/// at `MAX_STREAMS_PER_HOST` (`64`), mirroring `StreamTarget`'s remote cap.
struct LocalStreamSlot {
    counter: Arc<AtomicUsize>,
    #[cfg(test)]
    on_free: Option<Arc<dyn Fn() + Send + Sync>>,
}

impl LocalStreamSlot {
    fn try_acquire(
        counter: &Arc<AtomicUsize>,
        #[cfg(test)] on_free: Option<Arc<dyn Fn() + Send + Sync>>,
    ) -> Option<Self> {
        let mut cur = counter.load(Ordering::Acquire);
        loop {
            if cur >= MAX_STREAMS_PER_HOST {
                return None;
            }
            match counter.compare_exchange_weak(cur, cur + 1, Ordering::AcqRel, Ordering::Acquire) {
                Ok(_) => {
                    return Some(Self {
                        counter: Arc::clone(counter),
                        #[cfg(test)]
                        on_free,
                    });
                }
                Err(next) => cur = next,
            }
        }
    }
}

impl Drop for LocalStreamSlot {
    fn drop(&mut self) {
        self.counter.fetch_sub(1, Ordering::AcqRel);
        #[cfg(test)]
        if let Some(cb) = &self.on_free {
            cb();
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn spawn_conn_handler(
    sock: UnixStream,
    bus_dir: PathBuf,
    own_host: String,
    local_resolver: Option<Arc<dyn ServiceResolver>>,
    local_streams: Arc<AtomicUsize>,
    tracker: Arc<LinkTracker>,
    dp_cfg: StreamDpConfig,
    dp_active: Arc<AtomicBool>,
    stop: Arc<AtomicBool>,
    stop_ctx: Context,
    conns: &ActiveConns,
    #[cfg(test)] local_hooks: LocalStreamTestHooks,
) {
    let guard = conns.enter();
    let _ = std::thread::Builder::new()
        .name("bus-stream-conn".into())
        .spawn(move || {
            let _guard = guard;
            handle_stream_conn(
                sock,
                &bus_dir,
                &own_host,
                local_resolver.as_ref(),
                &local_streams,
                &tracker,
                &dp_cfg,
                &dp_active,
                &stop,
                &stop_ctx,
                #[cfg(test)]
                &local_hooks,
            );
        });
}

fn write_ok_line(sock: &UnixStream, stop_rd: RawFd, stop: &AtomicBool) -> bool {
    let mut bytes = serde_json::to_vec(&StreamOpenReply::ok(0)).unwrap();
    bytes.push(b'\n');
    write_reply_line(sock, &bytes, stop_rd, stop)
}

fn write_err_line(
    sock: &UnixStream,
    code: StreamErrorCode,
    message: &str,
    stop_rd: RawFd,
    stop: &AtomicBool,
) {
    let clean_msg = agent_base::util::sanitize_terminal(message);
    let mut bytes = serde_json::to_vec(&StreamOpenReply::err(code.as_str(), clean_msg))
        .unwrap_or_else(|_| {
            br#"{"ok":false,"code":"bad_request","message":"encode error"}"#.to_vec()
        });
    bytes.push(b'\n');
    let _ = write_reply_line(sock, &bytes, stop_rd, stop);
}

#[allow(clippy::too_many_arguments)]
fn handle_stream_conn(
    sock: UnixStream,
    bus_dir: &Path,
    own_host: &str,
    local_resolver: Option<&Arc<dyn ServiceResolver>>,
    local_streams: &Arc<AtomicUsize>,
    tracker: &Arc<LinkTracker>,
    dp_cfg: &StreamDpConfig,
    dp_active: &Arc<AtomicBool>,
    stop: &Arc<AtomicBool>,
    stop_ctx: &Context,
    #[cfg(test)] local_hooks: &LocalStreamTestHooks,
) {
    if configure_nosigpipe(&sock).is_err() {
        return;
    }
    let Ok((stop_rd, stop_wr)) = nonblocking_pipe() else {
        return;
    };
    let stop_wr_fd = Arc::new(stop_wr);
    let wr_cl = Arc::clone(&stop_wr_fd);
    let _on_stop = stop_ctx.on_done(move || wake_fd(wr_cl.as_raw_fd()));

    let (line, leftover) = match read_header_line(&sock, MAX_HEADER_LINE, stop_rd.as_raw_fd(), stop)
    {
        HeaderRead::Line { line, leftover } => (line, leftover),
        HeaderRead::TooLong => {
            write_err_line(
                &sock,
                StreamErrorCode::BadRequest,
                "header line exceeds 4096 bytes",
                stop_rd.as_raw_fd(),
                stop,
            );
            return;
        }
        HeaderRead::Closed => return,
    };

    let req: StreamSockReq = match serde_json::from_slice(&line) {
        Ok(r) => r,
        Err(e) => {
            write_err_line(
                &sock,
                StreamErrorCode::BadRequest,
                &format!("invalid stream.sock request: {e}"),
                stop_rd.as_raw_fd(),
                stop,
            );
            return;
        }
    };

    match req {
        StreamSockReq::Dial { host, service }
            if !host.is_empty()
                && agent_bus::canonical_host(bus_dir, own_host, &host)
                    .eq_ignore_ascii_case(own_host)
                && (service.starts_with("transcript/")
                    || service.starts_with(agent_bus::TRANSCRIPT_SESSION_SERVICE_PREFIX)) =>
        {
            if let Err(e) = agent_bus::validate_stream_service(&service) {
                write_err_line(
                    &sock,
                    StreamErrorCode::BadRequest,
                    &format!("{e:#}"),
                    stop_rd.as_raw_fd(),
                    stop,
                );
                return;
            }
            let Some(resolver) = local_resolver else {
                write_err_line(
                    &sock,
                    StreamErrorCode::NotReady,
                    "transcript stream service is not configured on this host",
                    stop_rd.as_raw_fd(),
                    stop,
                );
                return;
            };
            let Some(_slot) = LocalStreamSlot::try_acquire(
                local_streams,
                #[cfg(test)]
                local_hooks.on_slot_free.clone(),
            ) else {
                write_err_line(
                    &sock,
                    StreamErrorCode::TooMany,
                    "too many active local transcript streams on this host",
                    stop_rd.as_raw_fd(),
                    stop,
                );
                return;
            };
            let started = std::time::Instant::now();
            match resolver.connect(own_host, &service) {
                Ok(resolved) => {
                    let ResolvedService {
                        stream: svc_sock,
                        on_close,
                    } = resolved;
                    if !write_ok_line(&sock, stop_rd.as_raw_fd(), stop) {
                        drop(svc_sock);
                        if let Some(cb) = on_close {
                            cb("peer_closed", started.elapsed());
                        }
                        return;
                    }
                    let reason = splice_local_stream(
                        sock,
                        svc_sock,
                        leftover,
                        stop_rd.as_raw_fd(),
                        stop,
                        #[cfg(test)]
                        local_hooks,
                    );
                    if let Some(cb) = on_close {
                        cb(reason, started.elapsed());
                    }
                }
                Err(e) => {
                    write_err_line(&sock, e.code, &e.message, stop_rd.as_raw_fd(), stop);
                }
            }
        }
        StreamSockReq::Dial { host, service } => {
            let dial_start = std::time::Instant::now();
            let (canonical, gate_res) = tracker.check_dial_gate(&host, &service);
            let since_host_up_ms = tracker.since_host_up_ms(&canonical);
            let peer_serves_dp = match gate_res {
                Ok(v) => v,
                Err(e) => {
                    let open_ms = dial_start.elapsed().as_millis() as u64;
                    write_err_line(&sock, e.code, &e.message, stop_rd.as_raw_fd(), stop);
                    tracing::info!(
                        host = ?canonical,
                        service = ?service,
                        outcome = "err",
                        open_ms,
                        since_host_up_ms,
                        code = e.code.as_str(),
                        "wake-timeline: stream_open"
                    );
                    return;
                }
            };

            // Upgrade transparently to QUIC Data Plane (`rmux-dp/1`) when both
            // sides advertise DP and a direct hub <-> leaf path applies (`B3`, `J2`).
            if dp_cfg.enabled && dp_active.load(Ordering::Acquire) && peer_serves_dp {
                let maybe_dp_addr: Option<Option<String>> = if dp_cfg.is_hub {
                    // Hub -> leaf: `None` triggers event-driven `OP_DP_NUDGE` wakeup.
                    Some(None)
                } else {
                    // Leaf -> hub: resolve `peer_dp_addr(bundle.url, dp_port)`.
                    // Leaf <-> leaf (no bundle URL) stays on Zenoh (`J2`, `J4`).
                    let port = if dp_cfg.dp_port > 0 {
                        dp_cfg.dp_port
                    } else {
                        DEFAULT_DP_PORT
                    };
                    agent_bus::load_peers(bus_dir)
                        .ok()
                        .and_then(|peers| {
                            peers.into_iter().find(|p| {
                                p.host.eq_ignore_ascii_case(&canonical) && !p.url.is_empty()
                            })
                        })
                        .and_then(|p| peer_dp_addr(&p.url, port).ok())
                        .map(Some)
                };

                if let Some(peer_addr_opt) = maybe_dp_addr {
                    let mut params = DpDialParams::new(&canonical, &service)
                        .with_write_ok_reply(true)
                        .with_initial_bytes(leftover.clone());
                    if let Some(addr) = peer_addr_opt {
                        params = params.with_peer_addr(addr);
                    }
                    match DpIpcClient::dial(&dp_socket_path(bus_dir), &params, sock.as_raw_fd()) {
                        Ok(DpIpcResp::Dial { ok: true, .. }) => {
                            let open_ms = dial_start.elapsed().as_millis() as u64;
                            tracing::info!(
                                host = ?canonical,
                                service = ?service,
                                transport = "quic",
                                outcome = "ok",
                                open_ms,
                                since_host_up_ms,
                                code = "",
                                "wake-timeline: stream_open"
                            );
                            return;
                        }
                        Ok(DpIpcResp::Dial {
                            ok: false,
                            fallback_zenoh: false,
                            code,
                            message,
                            ..
                        }) => {
                            let open_ms = dial_start.elapsed().as_millis() as u64;
                            let err_code = StreamErrorCode::parse(&code);
                            write_err_line(&sock, err_code, &message, stop_rd.as_raw_fd(), stop);
                            tracing::info!(
                                host = ?canonical,
                                service = ?service,
                                transport = "quic",
                                outcome = "err",
                                open_ms,
                                since_host_up_ms,
                                code = err_code.as_str(),
                                "wake-timeline: stream_open"
                            );
                            return;
                        }
                        Ok(DpIpcResp::Dial {
                            ok: false,
                            fallback_zenoh: true,
                            message,
                            ..
                        }) => {
                            tracing::warn!(
                                host = %canonical,
                                service = %service,
                                reason = %message,
                                "data plane QUIC dial failed; falling back to Zenoh BusStream"
                            );
                        }
                        Ok(DpIpcResp::Error { message }) => {
                            tracing::warn!(
                                host = %canonical,
                                service = %service,
                                reason = %message,
                                "dp.sock dial error; falling back to Zenoh BusStream"
                            );
                        }
                        Ok(other) => {
                            tracing::warn!(
                                host = %canonical,
                                service = %service,
                                response = ?other,
                                "unexpected dp.sock dial response; falling back to Zenoh BusStream"
                            );
                        }
                        Err(e) => {
                            tracing::warn!(
                                host = %canonical,
                                service = %service,
                                error = %e,
                                "dp.sock unavailable; falling back to Zenoh BusStream"
                            );
                        }
                    }
                }
            }

            let (canonical, result) = tracker.open_with_host(&host, &service);
            let open_ms = dial_start.elapsed().as_millis() as u64;
            let since_host_up_ms = tracker.since_host_up_ms(&canonical);
            match result {
                Ok(opened) => {
                    let ok_sent = write_ok_line(&sock, stop_rd.as_raw_fd(), stop);
                    tracing::info!(
                        host = ?opened.target_host(),
                        service = ?service,
                        outcome = "ok",
                        open_ms,
                        since_host_up_ms,
                        code = "",
                        "wake-timeline: stream_open"
                    );
                    if !ok_sent {
                        drop(opened);
                        return;
                    }
                    drop(_on_stop);
                    drop(stop_rd);
                    drop(stop_wr_fd);
                    let _ = opened.run_pump(sock, leftover);
                }
                Err(e) => {
                    write_err_line(&sock, e.code, &e.message, stop_rd.as_raw_fd(), stop);
                    tracing::info!(
                        host = ?canonical,
                        service = ?service,
                        outcome = "err",
                        open_ms,
                        since_host_up_ms,
                        code = e.code.as_str(),
                        "wake-timeline: stream_open"
                    );
                }
            }
        }
        StreamSockReq::Probe { reason } => {
            let probe_start = std::time::Instant::now();
            let result = tracker.probe(&reason);
            let probe_ms = probe_start.elapsed().as_millis() as u64;
            match result {
                Ok(()) => {
                    let _ = write_ok_line(&sock, stop_rd.as_raw_fd(), stop);
                    tracing::info!(
                        reason = ?reason,
                        outcome = "ok",
                        probe_ms,
                        code = "",
                        "wake-timeline: stream_probe"
                    );
                }
                Err(e) => {
                    write_err_line(&sock, e.code, &e.message, stop_rd.as_raw_fd(), stop);
                    tracing::info!(
                        reason = ?reason,
                        outcome = "err",
                        probe_ms,
                        code = e.code.as_str(),
                        "wake-timeline: stream_probe"
                    );
                }
            }
        }
        StreamSockReq::WatchLinks => {
            serve_watch_links(sock, tracker, stop_rd.as_raw_fd(), stop);
        }
    }
}

/// Streams NDJSON `watch_links` events over `sock`, waking event-driven on the
/// subscription wake pipe, socket readability/writability, or `stop_rd`.
fn serve_watch_links(
    sock: UnixStream,
    tracker: &Arc<LinkTracker>,
    stop_rd: RawFd,
    stop: &AtomicBool,
) {
    let sub = tracker.subscribe_links();
    let Some(sub_wake_fd) = sub.wake_fd() else {
        return;
    };
    let mut out_buf: std::collections::VecDeque<(Vec<u8>, usize)> =
        std::collections::VecDeque::new();
    let mut out_bytes: usize = 0;
    let mut read_eof = false;

    loop {
        if stop.load(Ordering::SeqCst) {
            return;
        }
        sub.drain_wake();
        let mut sub_closed = false;
        loop {
            match sub.try_recv_checked() {
                LinkTryRecv::Event(ev) => {
                    if let Ok(mut line) = serde_json::to_vec(&ev) {
                        line.push(b'\n');
                        if out_bytes.saturating_add(line.len()) > MAX_WATCH_OUT_BYTES {
                            // Stalled watcher: disconnect cleanly.
                            return;
                        }
                        out_bytes += line.len();
                        out_buf.push_back((line, 0));
                    }
                }
                LinkTryRecv::Empty => break,
                LinkTryRecv::Closed => {
                    sub_closed = true;
                    break;
                }
            }
        }

        while let Some((chunk, off)) = out_buf.front_mut() {
            match send_nosigpipe(&sock, &chunk[*off..]) {
                Ok(0) => return,
                Ok(n) => {
                    *off += n;
                    out_bytes = out_bytes.saturating_sub(n);
                    if *off >= chunk.len() {
                        out_buf.pop_front();
                    }
                }
                Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => break,
                Err(_) => return,
            }
        }

        if sub_closed && out_buf.is_empty() {
            return;
        }
        // Re-check pending wake before parking so no event can be missed (M1).
        if sub.is_wake_pending() {
            continue;
        }

        let mut sock_events: libc::c_short = 0;
        if !read_eof {
            sock_events |= libc::POLLIN;
        }
        if !out_buf.is_empty() {
            sock_events |= libc::POLLOUT;
        }
        // On macOS, XNU keeps POLLHUP asserted after peer `shutdown(SHUT_WR)`
        // even when `events == 0`, so disable `fds[0]` while idle after
        // `read_eof` (the next write catches full close via EPIPE). On Linux,
        // POLLHUP fires only on full close, so keeping `fds[0]` with `events == 0`
        // detects idle full close immediately without spinning.
        #[cfg(target_os = "macos")]
        let sock_fd = if read_eof && out_buf.is_empty() {
            -1
        } else {
            sock.as_raw_fd()
        };
        #[cfg(not(target_os = "macos"))]
        let sock_fd = sock.as_raw_fd();

        let mut fds = [
            libc::pollfd {
                fd: sock_fd,
                events: sock_events,
                revents: 0,
            },
            libc::pollfd {
                fd: sub_wake_fd,
                events: libc::POLLIN,
                revents: 0,
            },
            libc::pollfd {
                fd: stop_rd,
                events: libc::POLLIN,
                revents: 0,
            },
        ];
        // SAFETY: valid 3-element pollfd array on owned open fds (or -1 on macOS idle read_eof).
        let rc = unsafe { libc::poll(fds.as_mut_ptr(), fds.len() as libc::nfds_t, -1) };
        if rc < 0 {
            if io::Error::last_os_error().kind() == io::ErrorKind::Interrupted {
                continue;
            }
            return;
        }
        if fds[2].revents != 0 {
            return;
        }
        if (fds[0].revents & (libc::POLLERR | libc::POLLNVAL)) != 0 {
            return;
        }
        if (fds[0].revents & libc::POLLHUP) != 0 {
            if is_peer_write_closed(&sock) {
                return;
            }
            // Peer only half-closed its write side (`shutdown(SHUT_WR)`): stop
            // polling `POLLIN` and keep streaming until a write error or full close.
            read_eof = true;
        }
        if !read_eof && (fds[0].revents & libc::POLLIN) != 0 {
            // Drain any client bytes or detect client EOF.
            let mut scratch = [0u8; 64];
            // SAFETY: non-blocking recv on owned socket fd.
            let n = unsafe {
                libc::recv(
                    sock.as_raw_fd(),
                    scratch.as_mut_ptr().cast(),
                    scratch.len(),
                    libc::MSG_DONTWAIT,
                )
            };
            if n == 0 {
                if is_peer_write_closed(&sock) {
                    return;
                }
                read_eof = true;
            } else if n < 0 {
                let e = io::Error::last_os_error();
                if e.kind() != io::ErrorKind::WouldBlock && e.kind() != io::ErrorKind::Interrupted {
                    return;
                }
            }
        }
    }
}

/// Bidirectional non-blocking `poll(2)` splice between a local `stream.sock`
/// client and an in-process resolved service socket (`UnixStream::pair()`),
/// preserving half-close (`SHUT_WR`), pipelined `initial_c2s` bytes, bounded
/// 64 KiB directional buffers, and immediate wakeup on `stop_rd`.
fn splice_local_stream(
    client: UnixStream,
    svc: UnixStream,
    initial_c2s: Vec<u8>,
    stop_rd: RawFd,
    stop: &AtomicBool,
    #[cfg(test)] hooks: &LocalStreamTestHooks,
) -> &'static str {
    const BUF_CAP: usize = 64 * 1024;
    if configure_nosigpipe(&svc).is_err() {
        return "io";
    }
    #[cfg(test)]
    if let Some(sz) = hooks.client_sndbuf {
        // SAFETY: valid owned UnixStream fd and c_int buffer size option.
        unsafe {
            libc::setsockopt(
                client.as_raw_fd(),
                libc::SOL_SOCKET,
                libc::SO_SNDBUF,
                (&raw const sz).cast(),
                std::mem::size_of::<libc::c_int>() as libc::socklen_t,
            );
        }
    }
    #[cfg(test)]
    if let Some(sz) = hooks.svc_rcvbuf {
        // SAFETY: valid owned UnixStream fd and c_int buffer size option.
        unsafe {
            libc::setsockopt(
                svc.as_raw_fd(),
                libc::SOL_SOCKET,
                libc::SO_RCVBUF,
                (&raw const sz).cast(),
                std::mem::size_of::<libc::c_int>() as libc::socklen_t,
            );
        }
    }
    let mut c2s: std::collections::VecDeque<(Vec<u8>, usize)> = std::collections::VecDeque::new();
    let mut c2s_bytes = 0usize;
    if !initial_c2s.is_empty() {
        c2s_bytes = initial_c2s.len();
        c2s.push_back((initial_c2s, 0));
    }
    let mut s2c: std::collections::VecDeque<(Vec<u8>, usize)> = std::collections::VecDeque::new();
    let mut s2c_bytes = 0usize;
    let mut client_rd_eof = false;
    let mut svc_rd_eof = false;
    let mut svc_wr_shut = false;
    #[cfg(test)]
    let mut s2c_full_notified = false;
    let mut tmp = [0u8; 16 * 1024];

    fn drain_queue(
        dst: &UnixStream,
        q: &mut std::collections::VecDeque<(Vec<u8>, usize)>,
        bytes: &mut usize,
    ) -> Result<(), ()> {
        while let Some((chunk, off)) = q.front_mut() {
            match send_nosigpipe(dst, &chunk[*off..]) {
                Ok(0) => return Err(()),
                Ok(n) => {
                    *off += n;
                    *bytes = bytes.saturating_sub(n);
                    if *off >= chunk.len() {
                        q.pop_front();
                    }
                }
                Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => return Ok(()),
                Err(_) => return Err(()),
            }
        }
        Ok(())
    }

    loop {
        if stop.load(Ordering::SeqCst) {
            return "shutdown";
        }
        if drain_queue(&svc, &mut c2s, &mut c2s_bytes).is_err() {
            c2s.clear();
            c2s_bytes = 0;
            svc_wr_shut = true;
        }
        if client_rd_eof && c2s.is_empty() && !svc_wr_shut {
            let _ = svc.shutdown(std::net::Shutdown::Write);
            svc_wr_shut = true;
        }
        if drain_queue(&client, &mut s2c, &mut s2c_bytes).is_err() {
            return "peer_closed";
        }
        if svc_rd_eof && s2c.is_empty() {
            let _ = client.shutdown(std::net::Shutdown::Write);
            return "eof";
        }

        let mut c_events: libc::c_short = 0;
        if !client_rd_eof && c2s_bytes < BUF_CAP && !svc_wr_shut {
            c_events |= libc::POLLIN;
        }
        if !s2c.is_empty() {
            c_events |= libc::POLLOUT;
        }
        let mut s_events: libc::c_short = 0;
        if !svc_rd_eof && s2c_bytes < BUF_CAP {
            s_events |= libc::POLLIN;
        }
        if !c2s.is_empty() && !svc_wr_shut {
            s_events |= libc::POLLOUT;
        }

        #[cfg(target_os = "macos")]
        let c_fd = if client_rd_eof && s2c.is_empty() {
            -1
        } else {
            client.as_raw_fd()
        };
        #[cfg(not(target_os = "macos"))]
        let c_fd = client.as_raw_fd();

        // Mask `svc` whenever we have nothing to read or write on it (including
        // while `s2c_bytes >= BUF_CAP`): otherwise a closed tailer reports
        // POLLHUP on every `poll(2)` call and busy-spins while the client is behind.
        let s_fd = if s_events == 0 { -1 } else { svc.as_raw_fd() };

        let mut fds = [
            libc::pollfd {
                fd: c_fd,
                events: c_events,
                revents: 0,
            },
            libc::pollfd {
                fd: s_fd,
                events: s_events,
                revents: 0,
            },
            libc::pollfd {
                fd: stop_rd,
                events: libc::POLLIN,
                revents: 0,
            },
        ];
        #[cfg(test)]
        if s2c_bytes >= BUF_CAP && !s2c_full_notified {
            s2c_full_notified = true;
            if let Some(ref cb) = hooks.on_s2c_full {
                cb();
            }
        }
        #[cfg(test)]
        if let Some(ref counter) = hooks.splice_polls {
            counter.fetch_add(1, Ordering::Relaxed);
        }
        // SAFETY: valid 3-element pollfd array on owned open fds (or -1).
        let rc = unsafe { libc::poll(fds.as_mut_ptr(), fds.len() as libc::nfds_t, -1) };
        if rc < 0 {
            if io::Error::last_os_error().kind() == io::ErrorKind::Interrupted {
                continue;
            }
            return "io";
        }
        if fds[2].revents != 0 {
            return "shutdown";
        }
        if (fds[0].revents & (libc::POLLERR | libc::POLLNVAL)) != 0 {
            return "peer_closed";
        }
        if (fds[0].revents & libc::POLLHUP) != 0 {
            if is_peer_write_closed(&client) {
                return "peer_closed";
            }
            client_rd_eof = true;
        }
        if !client_rd_eof && (fds[0].revents & libc::POLLIN) != 0 {
            // SAFETY: non-blocking recv into stack buffer from owned client fd.
            let n = unsafe {
                libc::recv(
                    client.as_raw_fd(),
                    tmp.as_mut_ptr().cast(),
                    tmp.len(),
                    libc::MSG_DONTWAIT,
                )
            };
            if n > 0 {
                let n = n as usize;
                c2s_bytes += n;
                c2s.push_back((tmp[..n].to_vec(), 0));
            } else if n == 0 {
                if is_peer_write_closed(&client) {
                    return "peer_closed";
                }
                client_rd_eof = true;
            } else {
                let e = io::Error::last_os_error();
                if e.kind() != io::ErrorKind::WouldBlock && e.kind() != io::ErrorKind::Interrupted {
                    return "peer_closed";
                }
            }
        }
        if !svc_rd_eof && (fds[1].revents & (libc::POLLIN | libc::POLLHUP | libc::POLLERR)) != 0 {
            loop {
                if s2c_bytes >= BUF_CAP {
                    break;
                }
                // SAFETY: non-blocking recv into stack buffer from owned service fd.
                let n = unsafe {
                    libc::recv(
                        svc.as_raw_fd(),
                        tmp.as_mut_ptr().cast(),
                        tmp.len(),
                        libc::MSG_DONTWAIT,
                    )
                };
                if n > 0 {
                    let n = n as usize;
                    s2c_bytes += n;
                    s2c.push_back((tmp[..n].to_vec(), 0));
                } else if n == 0 {
                    svc_rd_eof = true;
                    break;
                } else {
                    let e = io::Error::last_os_error();
                    if e.kind() == io::ErrorKind::Interrupted {
                        continue;
                    }
                    if e.kind() == io::ErrorKind::WouldBlock {
                        break;
                    }
                    svc_rd_eof = true;
                    break;
                }
            }
        }
    }
}

/// Target service resolver allowlisting strictly three local stream services:
/// - `termd/<ns>`: local `g3d-termd` Unix socket for `<ns>`;
/// - `transcript/<agent>`: event-driven serving-host-scrubbed live transcript
///   tailer resolved strictly through the local store (`svc.transcripts` /
///   `svc.agent`), with optional start-frame `session_id` ownership check;
/// - `transcript-session/<id>`: event-driven serving-host-scrubbed live
///   transcript tailer for an exact indexed `session_id` validated against the
///   serving host's session index (never paths or prefixes, with canonical
///   session-dir containment).
///
/// Security invariants:
/// - Static allowlist: only `termd/<ns>`, `transcript/<agent>`, and
///   `transcript-session/<id>` are served; any other service returns `not_found`.
/// - `termd/<ns>`: `<ns>` must pass `validate_termd_name` (1..=64 bytes of
///   `[A-Za-z0-9._-]`) and not be `.` or `..`; `--non-agent-namespaces` gates
///   non-agent namespaces; delegates to [`agent_termd::dial_raw_socket`]
///   (`O_NOFOLLOW`, `0700` dir, peer UID verification).
/// - `transcript/<agent>` and `transcript-session/<id>`: validate agent name or
///   exact indexed `session_id` (never raw paths or prefixes); open transcript
///   files with `O_NOFOLLOW | O_NONBLOCK` + `is_file()`; scrub and bound every
///   event on the serving host using the exact `OP_TRANSCRIPT` shape before any
///   byte leaves; never leak host paths in errors.
/// - Audit: records stream open and close (verified caller, service, close
///   reason, duration) in `command_log` (best effort), never stream bytes.
#[cfg(test)]
type CloseNotifyHook = Arc<dyn Fn(&str) + Send + Sync>;

pub(crate) struct BusServiceResolver {
    own_host: String,
    serve_non_agent_namespaces: bool,
    serve_remote_transcript: bool,
    svc: Arc<agent_service::AgentService>,
    ctx_share: Option<super::root::CtxShare>,
    bus: Option<Conn>,
    build_id: String,
    on_history: Option<Arc<dyn Fn() + Send + Sync>>,
    #[cfg(test)]
    max_transcript_line_bytes: usize,
    #[cfg(test)]
    on_close_notify: Option<CloseNotifyHook>,
    #[cfg(test)]
    tailer_hooks: super::transcript_stream::TailerTestHooks,
}

impl BusServiceResolver {
    pub(crate) fn new(
        own_host: String,
        serve_non_agent_namespaces: bool,
        svc: Arc<agent_service::AgentService>,
    ) -> Self {
        let build_id = svc.build_id().to_string();
        Self {
            own_host,
            serve_non_agent_namespaces,
            serve_remote_transcript: false,
            svc,
            ctx_share: None,
            bus: None,
            build_id,
            on_history: None,
            #[cfg(test)]
            max_transcript_line_bytes: super::transcript::MAX_SERVE_LINE_BYTES,
            #[cfg(test)]
            on_close_notify: None,
            #[cfg(test)]
            tailer_hooks: super::transcript_stream::TailerTestHooks::default(),
        }
    }

    pub(crate) fn with_ctx_share(mut self, share: super::root::CtxShare) -> Self {
        self.ctx_share = Some(share);
        self
    }

    /// Controls whether remote callers (verified peer hosts other than
    /// `own_host`) may open `transcript/<agent>` streams (gated by `transcript`
    /// in `--remote-ops`). Local dials on `stream.sock` are always allowed.
    pub(crate) fn with_serve_remote_transcript(mut self, allow: bool) -> Self {
        self.serve_remote_transcript = allow;
        self
    }

    pub(crate) fn with_bus(mut self, bus: Conn) -> Self {
        self.bus = Some(bus);
        self
    }

    #[cfg(test)]
    pub(crate) fn with_build_id(mut self, build_id: String) -> Self {
        self.build_id = build_id;
        self
    }

    #[cfg(test)]
    pub(crate) fn with_max_transcript_line_bytes(mut self, max_bytes: usize) -> Self {
        self.max_transcript_line_bytes = max_bytes;
        self
    }

    #[cfg(test)]
    pub(crate) fn with_on_close_notify(mut self, notify: CloseNotifyHook) -> Self {
        self.on_close_notify = Some(notify);
        self
    }

    #[cfg(test)]
    pub(crate) fn with_tailer_hooks(
        mut self,
        hooks: super::transcript_stream::TailerTestHooks,
    ) -> Self {
        self.tailer_hooks = hooks;
        self
    }

    pub(crate) fn with_on_history(mut self, on_history: Arc<dyn Fn() + Send + Sync>) -> Self {
        self.on_history = Some(on_history);
        self
    }

    fn log_command(
        store: &Store,
        host: &str,
        build_id: &str,
        on_history: Option<&(dyn Fn() + Send + Sync)>,
        args: Vec<String>,
        took: Duration,
    ) {
        let mut rec = CommandRecord {
            started_at: Time::now(),
            duration_ms: took.as_millis() as i64,
            host: host.to_owned(),
            args,
            build: build_id.to_owned(),
            ..Default::default()
        };
        if store.log_command(&mut rec).is_ok()
            && let Some(cb) = on_history
        {
            cb();
        }
    }

    fn audit_hooks(
        &self,
        caller: &str,
        service: &str,
    ) -> (String, agent_bus::stream::StreamCloseHook) {
        let from = if caller.is_empty() { "remote" } else { caller };
        let store = Arc::clone(self.svc.storage());
        let host = self.own_host.clone();
        let build_id = self.build_id.clone();
        let on_history = self.on_history.clone();
        let service_owned = service.to_owned();
        let from_owned = from.to_owned();
        let on_close: agent_bus::stream::StreamCloseHook =
            Box::new(move |why: &str, took: Duration| {
                Self::log_command(
                    &store,
                    &host,
                    &build_id,
                    on_history.as_deref(),
                    vec![
                        "stream".into(),
                        "close".into(),
                        service_owned.clone(),
                        "--from".into(),
                        from_owned.clone(),
                        "--why".into(),
                        why.to_owned(),
                    ],
                    took,
                );
            });
        (from.to_owned(), on_close)
    }

    fn record_open(&self, service: &str, from: &str) {
        Self::log_command(
            self.svc.storage(),
            &self.own_host,
            &self.build_id,
            self.on_history.as_deref(),
            vec![
                "stream".into(),
                "open".into(),
                service.to_owned(),
                "--from".into(),
                from.to_owned(),
            ],
            Duration::ZERO,
        );
    }
}

impl ServiceResolver for BusServiceResolver {
    fn connect(&self, caller: &str, service: &str) -> Result<ResolvedService, StreamDialError> {
        let tx_target = if let Some(agent) = service.strip_prefix("transcript/") {
            Some(super::transcript_stream::StreamTargetKind::Agent(
                agent.to_owned(),
            ))
        } else {
            service
                .strip_prefix(agent_bus::TRANSCRIPT_SESSION_SERVICE_PREFIX)
                .map(|sid| super::transcript_stream::StreamTargetKind::Session(sid.to_owned()))
        };
        if let Some(target_kind) = tx_target {
            let is_local = caller.eq_ignore_ascii_case(&self.own_host);
            if !is_local && !self.serve_remote_transcript {
                return Err(StreamDialError::new(
                    StreamErrorCode::NotReady,
                    format!(
                        "host {} does not serve remote transcript streams (add {} to --remote-ops)",
                        self.own_host,
                        agent_bus::OP_TRANSCRIPT
                    ),
                ));
            }
            let (from, audit_close) = self.audit_hooks(caller, service);
            #[cfg(test)]
            let audit_close: agent_bus::stream::StreamCloseHook =
                if let Some(notify) = self.on_close_notify.clone() {
                    Box::new(move |why: &str, took: Duration| {
                        audit_close(why, took);
                        notify(why);
                    })
                } else {
                    audit_close
                };
            #[cfg(test)]
            let line_cap = self.max_transcript_line_bytes;
            #[cfg(not(test))]
            let line_cap = super::transcript::MAX_SERVE_LINE_BYTES;
            let resolved = super::transcript_stream::open_transcript_stream_target(
                self.own_host.clone(),
                target_kind,
                !is_local,
                Arc::clone(&self.svc),
                self.ctx_share.clone(),
                self.bus.clone(),
                line_cap,
                Some(audit_close),
                #[cfg(test)]
                self.tailer_hooks.clone(),
            )?;
            self.record_open(service, &from);
            return Ok(resolved);
        }

        let Some(ns) = service.strip_prefix("termd/") else {
            return Err(StreamDialError::new(
                StreamErrorCode::NotFound,
                format!(
                    "unknown stream service {service:?} (only termd/<ns>, transcript/<agent>, and transcript-session/<id> are served)"
                ),
            ));
        };
        if ns.is_empty() || ns == "." || ns == ".." {
            return Err(StreamDialError::new(
                StreamErrorCode::Refused,
                format!("invalid termd namespace {ns:?}"),
            ));
        }
        if let Err(e) = agent_base::config::validate_termd_name("termd namespace", ns) {
            return Err(StreamDialError::new(
                StreamErrorCode::Refused,
                format!("{e:#}"),
            ));
        }
        if !self.serve_non_agent_namespaces && !self.svc.is_allowed_agent_namespace(ns) {
            return Err(StreamDialError::new(
                StreamErrorCode::Refused,
                format!(
                    "termd namespace {ns:?} is not served on {} (--non-agent-namespaces is off; run `agent bus restart --non-agent-namespaces on`)",
                    self.own_host
                ),
            ));
        }

        let sock_path = agent_termd::socket_path(ns);
        let stream = match agent_termd::dial_raw_socket(&sock_path) {
            Ok(s) => s,
            Err(err) if agent_termd::is_not_running(&err) => {
                return Err(StreamDialError::new(
                    StreamErrorCode::NotFound,
                    format!("termd namespace {ns:?} is not running on {}", self.own_host),
                ));
            }
            Err(err) => {
                // Keep detailed local filesystem error on this host's stderr;
                // never leak local socket paths to the remote caller.
                eprintln!("agent bus: refusing termd namespace {ns:?} from {caller}: {err:#}");
                return Err(StreamDialError::new(
                    StreamErrorCode::Refused,
                    format!(
                        "termd namespace {ns:?} refused on {} (unsafe socket directory or peer credential mismatch)",
                        self.own_host
                    ),
                ));
            }
        };

        let (from, on_close) = self.audit_hooks(caller, service);
        self.record_open(service, &from);

        Ok(ResolvedService {
            stream,
            on_close: Some(on_close),
        })
    }
}

/// Formats active stream counts beside `stream: serving (<sock>)` in `agent bus status`.
pub(crate) fn format_stream_counts(counts: &StreamCounts) -> String {
    let mut parts = vec![format!(
        "active: {} in, {} out",
        counts.incoming, counts.outgoing
    )];
    if !counts.by_caller.is_empty() {
        let items: Vec<String> = counts
            .by_caller
            .iter()
            .map(|(k, v)| format!("{k}={v}"))
            .collect();
        parts.push(format!("by_caller: {}", items.join(", ")));
    }
    if !counts.by_host.is_empty() {
        let items: Vec<String> = counts
            .by_host
            .iter()
            .map(|(k, v)| format!("{k}={v}"))
            .collect();
        parts.push(format!("by_host: {}", items.join(", ")));
    }
    parts.join("; ")
}

/// Default `StreamServerConfig::open_timeout`.
pub(crate) const DEFAULT_STREAM_OPEN_TIMEOUT: Duration = DEFAULT_RPC_TIMEOUT;

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{BufRead, BufReader, Read, Write};
    use std::net::Shutdown;
    use std::os::unix::fs::PermissionsExt;
    use std::sync::atomic::AtomicU64;
    use std::sync::{Condvar, mpsc};

    use agent_bus::{
        DaemonConfig, ResolvedService, StreamDialError, connect_local, init_identity,
        installed_busd, start_daemon, subject_alive, trust_peer,
    };

    const TEST_TIMEOUT: Duration = Duration::from_secs(10);

    type ResolveFn =
        Box<dyn Fn(&str, &str) -> Result<ResolvedService, StreamDialError> + Send + Sync>;

    struct FnResolver(ResolveFn);
    impl ServiceResolver for FnResolver {
        fn connect(&self, caller: &str, service: &str) -> Result<ResolvedService, StreamDialError> {
            (self.0)(caller, service)
        }
    }

    fn short_tempdir() -> tempfile::TempDir {
        tempfile::Builder::new()
            .prefix("bs-")
            .permissions(std::fs::Permissions::from_mode(0o700))
            .tempdir()
            .unwrap()
    }

    fn read_json_line_desc(r: &mut BufReader<UnixStream>, desc: &str) -> serde_json::Value {
        let mut line = String::new();
        let n = r
            .read_line(&mut line)
            .unwrap_or_else(|e| panic!("reading JSON line ({desc}): {e}"));
        assert!(n > 0, "unexpected EOF waiting for JSON line ({desc})");
        serde_json::from_str(line.trim())
            .unwrap_or_else(|e| panic!("bad JSON ({desc}) {line:?}: {e}"))
    }

    fn read_json_line(r: &mut BufReader<UnixStream>) -> serde_json::Value {
        read_json_line_desc(r, "reply")
    }

    fn wait_watch_event(
        r: &mut BufReader<UnixStream>,
        pred: impl Fn(&serde_json::Value) -> bool,
        desc: &str,
    ) -> serde_json::Value {
        r.get_ref()
            .set_read_timeout(Some(TEST_TIMEOUT))
            .expect("set_read_timeout");
        loop {
            let v = read_json_line_desc(r, desc);
            if pred(&v) {
                return v;
            }
        }
    }

    fn make_connector(dir: PathBuf, host: String) -> BusConnector {
        Arc::new(move || connect_local(&dir, &host))
    }

    #[test]
    fn stream_sock_dial_watch_links_probe_and_errors() {
        let Some(busd) = installed_busd() else {
            return;
        };
        let hub_dir = short_tempdir();
        let leaf_dir = short_tempdir();
        let hub_id = init_identity(hub_dir.path(), "hub").unwrap();
        let leaf_id = init_identity(leaf_dir.path(), "leaf").unwrap();
        trust_peer(hub_dir.path(), leaf_id.public_bundle("")).unwrap();
        let hub_d = start_daemon(DaemonConfig {
            dir: hub_dir.path().to_path_buf(),
            host: "hub".into(),
            leaf_listen: "127.0.0.1:0".into(),
            remote_ops: None,
            busd_path: Some(busd.clone()),
        })
        .unwrap();
        trust_peer(
            leaf_dir.path(),
            hub_id.public_bundle(&format!("tls://{}", hub_d.leaf_addr())),
        )
        .unwrap();
        let leaf_d = start_daemon(DaemonConfig {
            dir: leaf_dir.path().to_path_buf(),
            host: "leaf".into(),
            leaf_listen: String::new(),
            remote_ops: None,
            busd_path: Some(busd),
        })
        .unwrap();

        let hub_sock = stream_socket_path(hub_dir.path());
        let leaf_sock = stream_socket_path(leaf_dir.path());
        let leaf_lock = stream_lock_path(leaf_dir.path());

        let echo_resolver: Arc<dyn ServiceResolver> = Arc::new(FnResolver(Box::new(|_c, svc| {
            if svc != "echo" {
                return Err(StreamDialError::new(
                    StreamErrorCode::NotFound,
                    format!("unknown service {svc}"),
                ));
            }
            let (bus_end, mut svc_end) = UnixStream::pair().unwrap();
            std::thread::spawn(move || {
                let mut b = [0u8; 4096];
                while let Ok(n) = svc_end.read(&mut b) {
                    if n == 0 || svc_end.write_all(&b[..n]).is_err() {
                        break;
                    }
                }
            });
            Ok(ResolvedService {
                stream: bus_end,
                on_close: None,
            })
        })));

        let mut leaf_srv = StreamServer::start_with_lock(
            &leaf_sock,
            Some(&leaf_lock),
            StreamServerConfig {
                own_host: "leaf".into(),
                bus_dir: leaf_dir.path().to_path_buf(),
                connect: make_connector(leaf_dir.path().to_path_buf(), "leaf".into()),
                serve_target: false,
                resolver: None,
                open_timeout: DEFAULT_STREAM_OPEN_TIMEOUT,
            },
        )
        .unwrap();

        // Socket must be mode 0600.
        let mode = std::fs::symlink_metadata(&leaf_sock)
            .unwrap()
            .permissions()
            .mode()
            & 0o777;
        assert_eq!(mode, 0o600);

        // Start watch_links client BEFORE hub comes up.
        let mut watch_sock = UnixStream::connect(&leaf_sock).unwrap();
        watch_sock.write_all(b"{\"op\":\"watch_links\"}\n").unwrap();
        let mut watch_r = BufReader::new(watch_sock);
        let first = wait_watch_event(&mut watch_r, |v| v["ev"] == "bus", "initial bus ev");
        assert_eq!(first["up"], true);

        // Bad JSON and oversize line return bad_request cleanly.
        {
            let mut s = UnixStream::connect(&leaf_sock).unwrap();
            s.write_all(b"not-json\n").unwrap();
            let mut r = BufReader::new(s);
            let rep = read_json_line(&mut r);
            assert_eq!(rep["ok"], false);
            assert_eq!(rep["code"], "bad_request");
        }
        {
            let mut s = UnixStream::connect(&leaf_sock).unwrap();
            let big = vec![b'a'; MAX_HEADER_LINE + 16];
            s.write_all(&big).unwrap();
            s.write_all(b"\n").unwrap();
            let mut r = BufReader::new(s);
            let rep = read_json_line(&mut r);
            assert_eq!(rep["ok"], false);
            assert_eq!(rep["code"], "bad_request");
        }

        // Self-dial -> local; unknown host -> no_host; offline trusted host -> host_offline.
        for (host, want) in [
            ("leaf", "local"),
            ("ghost", "no_host"),
            ("hub", "host_offline"),
        ] {
            let mut s = UnixStream::connect(&leaf_sock).unwrap();
            writeln!(
                s,
                "{{\"op\":\"dial\",\"host\":\"{host}\",\"service\":\"echo\"}}"
            )
            .unwrap();
            let mut r = BufReader::new(s);
            let rep = read_json_line(&mut r);
            assert_eq!(rep["ok"], false, "host={host}: {rep}");
            assert_eq!(rep["code"], want, "host={host}: {rep}");
        }

        // Probe returns ok.
        {
            let mut s = UnixStream::connect(&leaf_sock).unwrap();
            s.write_all(b"{\"op\":\"probe\",\"reason\":\"manual\"}\n")
                .unwrap();
            let mut r = BufReader::new(s);
            let rep = read_json_line(&mut r);
            assert_eq!(rep["ok"], true, "{rep}");
        }

        // Bring up hub's StreamServer + alive token -> watch_links reports hub up!
        let mut hub_srv = StreamServer::start_with_lock(
            &hub_sock,
            None,
            StreamServerConfig {
                own_host: "hub".into(),
                bus_dir: hub_dir.path().to_path_buf(),
                connect: make_connector(hub_dir.path().to_path_buf(), "hub".into()),
                serve_target: true,
                resolver: Some(echo_resolver),
                open_timeout: DEFAULT_STREAM_OPEN_TIMEOUT,
            },
        )
        .unwrap();
        let hub_conn = connect_local(hub_dir.path(), "hub").unwrap();
        let _hub_alive = hub_conn.declare_alive(&subject_alive("hub")).unwrap();
        hub_conn.flush().unwrap();

        let up_ev = wait_watch_event(
            &mut watch_r,
            |v| v["ev"] == "link" && v["host"] == "hub" && v["up"] == true,
            "hub link up",
        );
        assert!(up_ev["ver"].as_u64().unwrap() >= 1);
        assert!(up_ev.get("reason").is_none());

        // Dial with pipelined bytes immediately following the JSON header line!
        {
            let mut s = UnixStream::connect(&leaf_sock).unwrap();
            s.write_all(
                b"{\"op\":\"dial\",\"host\":\"hub\",\"service\":\"echo\"}\npipelined-hello\n",
            )
            .unwrap();
            // Read the `{"ok":true}\n` line byte-by-byte so we don't buffer stream bytes.
            let mut hdr = Vec::new();
            let mut b = [0u8; 1];
            loop {
                s.read_exact(&mut b).unwrap();
                if b[0] == b'\n' {
                    break;
                }
                hdr.push(b[0]);
            }
            let rep: serde_json::Value = serde_json::from_slice(&hdr).unwrap();
            assert_eq!(rep["ok"], true, "{rep}");
            let mut echoed = [0u8; 16];
            s.read_exact(&mut echoed).unwrap();
            assert_eq!(&echoed, b"pipelined-hello\n");
            s.write_all(b"second\n").unwrap();
            s.shutdown(Shutdown::Write).unwrap();
            let mut rest = Vec::new();
            s.read_to_end(&mut rest).unwrap();
            assert_eq!(rest, b"second\n");
        }

        // Stop hub_srv while hub's `alive` token is still held -> watch_links
        // reports hub down with reason `not_ready` (not `host_offline`).
        hub_srv.stop();
        let down_ev = wait_watch_event(
            &mut watch_r,
            |v| v["ev"] == "link" && v["host"] == "hub" && v["up"] == false,
            "hub link down",
        );
        assert_eq!(down_ev["reason"], "not_ready");
        assert!(down_ev["ver"].as_u64().unwrap() > up_ev["ver"].as_u64().unwrap());

        drop(watch_r);
        leaf_srv.stop();
        assert!(!leaf_sock.exists(), "stream.sock must be unlinked on stop");
        hub_conn.close();
        leaf_d.shutdown();
        hub_d.shutdown();
    }

    /// Client process killed with SIGKILL while holding an open stream (including
    /// while backpressured!) immediately closes the remote service socket.
    #[test]
    fn stream_sock_sigkill_client_closes_remote_socket() {
        let Some(busd) = installed_busd() else {
            return;
        };
        let hub_dir = short_tempdir();
        let leaf_dir = short_tempdir();
        let hub_id = init_identity(hub_dir.path(), "hub").unwrap();
        let leaf_id = init_identity(leaf_dir.path(), "leaf").unwrap();
        trust_peer(hub_dir.path(), leaf_id.public_bundle("")).unwrap();
        let hub_d = start_daemon(DaemonConfig {
            dir: hub_dir.path().to_path_buf(),
            host: "hub".into(),
            leaf_listen: "127.0.0.1:0".into(),
            remote_ops: None,
            busd_path: Some(busd.clone()),
        })
        .unwrap();
        trust_peer(
            leaf_dir.path(),
            hub_id.public_bundle(&format!("tls://{}", hub_d.leaf_addr())),
        )
        .unwrap();
        let leaf_d = start_daemon(DaemonConfig {
            dir: leaf_dir.path().to_path_buf(),
            host: "leaf".into(),
            leaf_listen: String::new(),
            remote_ops: None,
            busd_path: Some(busd),
        })
        .unwrap();

        let (svc_tx, svc_rx) = mpsc::channel::<UnixStream>();
        let svc_tx = Arc::new(Mutex::new(svc_tx));
        let resolver: Arc<dyn ServiceResolver> = Arc::new(FnResolver(Box::new(move |_, _| {
            let (bus_end, svc_end) = UnixStream::pair().unwrap();
            svc_tx.lock().unwrap().send(svc_end).unwrap();
            Ok(ResolvedService {
                stream: bus_end,
                on_close: None,
            })
        })));

        let hub_sock = stream_socket_path(hub_dir.path());
        let leaf_sock = stream_socket_path(leaf_dir.path());
        let mut hub_srv = StreamServer::start_with_lock(
            &hub_sock,
            None,
            StreamServerConfig {
                own_host: "hub".into(),
                bus_dir: hub_dir.path().to_path_buf(),
                connect: make_connector(hub_dir.path().to_path_buf(), "hub".into()),
                serve_target: true,
                resolver: Some(resolver),
                open_timeout: DEFAULT_STREAM_OPEN_TIMEOUT,
            },
        )
        .unwrap();
        let hub_conn = connect_local(hub_dir.path(), "hub").unwrap();
        let _hub_alive = hub_conn.declare_alive(&subject_alive("hub")).unwrap();
        hub_conn.flush().unwrap();

        let mut leaf_srv = StreamServer::start_with_lock(
            &leaf_sock,
            None,
            StreamServerConfig {
                own_host: "leaf".into(),
                bus_dir: leaf_dir.path().to_path_buf(),
                connect: make_connector(leaf_dir.path().to_path_buf(), "leaf".into()),
                serve_target: false,
                resolver: None,
                open_timeout: DEFAULT_STREAM_OPEN_TIMEOUT,
            },
        )
        .unwrap();

        // Wait until leaf sees hub up.
        let mut watch_sock = UnixStream::connect(&leaf_sock).unwrap();
        watch_sock.write_all(b"{\"op\":\"watch_links\"}\n").unwrap();
        let mut watch_r = BufReader::new(watch_sock);
        wait_watch_event(
            &mut watch_r,
            |v| v["ev"] == "link" && v["host"] == "hub" && v["up"] == true,
            "hub link up",
        );

        // Spawn a real child process (python3 or sh) holding a connected stream.sock fd,
        // wait until it prints READY after sending "hi", then SIGKILL it!
        let mut child = std::process::Command::new("python3")
            .arg("-c")
            .arg(
                "import socket, sys\n\
                 s = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)\n\
                 s.connect(sys.argv[1])\n\
                 s.sendall(b'{\"op\":\"dial\",\"host\":\"hub\",\"service\":\"hold\"}\\n')\n\
                 hdr = b''\n\
                 while not hdr.endswith(b'\\n'): hdr += s.recv(1)\n\
                 assert b'\"ok\":true' in hdr, hdr\n\
                 s.sendall(b'hi')\n\
                 sys.stdout.write('READY\\n')\n\
                 sys.stdout.flush()\n\
                 sys.stdin.read()\n",
            )
            .arg(&leaf_sock)
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::piped())
            .spawn()
            .expect("spawning python3 client for SIGKILL test");

        let mut stdout_r = BufReader::new(child.stdout.take().unwrap());
        let mut ready = String::new();
        stdout_r.read_line(&mut ready).unwrap();
        assert_eq!(ready.trim(), "READY");

        let mut svc_sock = svc_rx.recv_timeout(TEST_TIMEOUT).unwrap();
        let mut hi = [0u8; 2];
        svc_sock.read_exact(&mut hi).unwrap();
        assert_eq!(&hi, b"hi");
        assert_eq!(hub_srv.counts().incoming, 1);
        assert_eq!(leaf_srv.counts().outgoing, 1);

        // Set read timeout BEFORE SIGKILL (macOS returns EINVAL on SO_RCVTIMEO
        // once the peer has closed the Unix socket).
        svc_sock.set_read_timeout(Some(TEST_TIMEOUT)).unwrap();

        // SIGKILL the client process!
        child.kill().unwrap();
        let _ = child.wait();

        // Target service socket must receive EOF immediately!
        let mut eof_buf = [0u8; 16];
        assert_eq!(
            svc_sock.read(&mut eof_buf).unwrap(),
            0,
            "expected EOF on remote socket after client SIGKILL"
        );

        drop(watch_r);
        leaf_srv.stop();
        hub_srv.stop();
        assert_eq!(hub_srv.counts().incoming, 0);
        assert_eq!(leaf_srv.counts().outgoing, 0);
        hub_conn.close();
        leaf_d.shutdown();
        hub_d.shutdown();
    }

    /// Reuses `BusDirWatcher` to detect local `agent-busd` restart without
    /// polling or timers: `watch_links` emits `bus: false`, then `bus: true`
    /// when `agent-busd` restarts.
    #[test]
    fn stream_sock_reconnects_via_bus_dir_watcher_on_bus_restart() {
        let Some(busd) = installed_busd() else {
            return;
        };
        let dir = short_tempdir();
        let _id = init_identity(dir.path(), "solo").unwrap();
        let d1 = start_daemon(DaemonConfig {
            dir: dir.path().to_path_buf(),
            host: "solo".into(),
            leaf_listen: String::new(),
            remote_ops: None,
            busd_path: Some(busd.clone()),
        })
        .unwrap();

        let sock_path = stream_socket_path(dir.path());
        let mut srv = StreamServer::start_with_lock(
            &sock_path,
            None,
            StreamServerConfig {
                own_host: "solo".into(),
                bus_dir: dir.path().to_path_buf(),
                connect: make_connector(dir.path().to_path_buf(), "solo".into()),
                serve_target: false,
                resolver: None,
                open_timeout: DEFAULT_STREAM_OPEN_TIMEOUT,
            },
        )
        .unwrap();

        let mut watch_sock = UnixStream::connect(&sock_path).unwrap();
        watch_sock.write_all(b"{\"op\":\"watch_links\"}\n").unwrap();
        let mut watch_r = BufReader::new(watch_sock);
        let ev1 = wait_watch_event(&mut watch_r, |v| v["ev"] == "bus", "initial bus up");
        assert_eq!(ev1["up"], true);

        // Shut down local agent-busd -> watch_links emits bus: false.
        d1.shutdown();
        let ev2 = wait_watch_event(
            &mut watch_r,
            |v| v["ev"] == "bus" && v["up"] == false,
            "bus down after busd shutdown",
        );
        assert_eq!(ev2["up"], false);

        // Restart local agent-busd -> BusDirWatcher wakes and emits bus: true!
        let d2 = start_daemon(DaemonConfig {
            dir: dir.path().to_path_buf(),
            host: "solo".into(),
            leaf_listen: String::new(),
            remote_ops: None,
            busd_path: Some(busd),
        })
        .unwrap();
        let ev3 = wait_watch_event(
            &mut watch_r,
            |v| v["ev"] == "bus" && v["up"] == true,
            "bus up after busd restart",
        );
        assert_eq!(ev3["up"], true);

        drop(watch_r);
        srv.stop();
        d2.shutdown();
    }

    fn dial_stream_sock(sock_path: &Path, host: &str, service: &str) -> UnixStream {
        let mut s = UnixStream::connect(sock_path).unwrap();
        s.set_read_timeout(Some(TEST_TIMEOUT)).unwrap();
        s.set_write_timeout(Some(TEST_TIMEOUT)).unwrap();
        writeln!(
            s,
            "{{\"op\":\"dial\",\"host\":\"{host}\",\"service\":\"{service}\"}}"
        )
        .unwrap();
        let mut hdr = Vec::new();
        let mut b = [0u8; 1];
        loop {
            s.read_exact(&mut b).unwrap();
            if b[0] == b'\n' {
                break;
            }
            hdr.push(b[0]);
        }
        let rep: serde_json::Value = serde_json::from_slice(&hdr)
            .unwrap_or_else(|e| panic!("bad dial reply {:?}: {e}", String::from_utf8_lossy(&hdr)));
        assert_eq!(rep["ok"], true, "dial {host}/{service} failed: {rep}");
        s
    }

    #[test]
    fn termd_resolver_allowlist_namespaces_unsafe_dir_and_audit() {
        let guard = agent_termd::testing::setup();
        let db_dir = short_tempdir();
        let cfg = agent_base::config::Config {
            termd_namespace: "agents".into(),
            database_path: db_dir
                .path()
                .join("rmuxai.db")
                .to_string_lossy()
                .into_owned(),
            log_dir: db_dir.path().join("logs").to_string_lossy().into_owned(),
            state_dir: db_dir.path().join("state").to_string_lossy().into_owned(),
            session_prefix: "agent-".into(),
            host: "hub".into(),
            ..Default::default()
        };
        cfg.ensure_dirs().unwrap();
        let store = Arc::new(Store::open(&cfg.database_path).unwrap());
        let termd = Arc::new(
            agent_termd::Client::new(agent_termd::Options {
                namespace: "agents".into(),
                ..Default::default()
            })
            .unwrap(),
        );
        let svc = Arc::new(agent_service::AgentService::new(
            cfg,
            Arc::clone(&store),
            termd,
            Arc::new(agent_backend::new_registry()),
            "test-build",
        ));
        let resolver_off = BusServiceResolver::new("hub".into(), false, Arc::clone(&svc));
        let resolver_on = BusServiceResolver::new("hub".into(), true, Arc::clone(&svc));

        // Non-termd services return not_found.
        for bad in ["", "echo", "ssh", "termd", "../bus.sock", "TERMD/agents"] {
            let err = resolver_on.connect("leaf", bad).err().unwrap();
            assert_eq!(
                err.code,
                StreamErrorCode::NotFound,
                "service={bad:?}: {err}"
            );
        }

        // Invalid namespace names (including `.`, `..`, `/`, spaces, >64 chars) return refused.
        let long_ns = format!("termd/{}", "a".repeat(65));
        for bad in [
            "termd/",
            "termd/.",
            "termd/..",
            "termd/a/b",
            "termd/bad name",
            "termd/bad:ns",
            long_ns.as_str(),
        ] {
            let err = resolver_on.connect("leaf", bad).err().unwrap();
            assert_eq!(err.code, StreamErrorCode::Refused, "service={bad:?}: {err}");
        }

        // `--non-agent-namespaces off` refuses non-agent namespaces while allowing agents.
        for ns in ["termd/rs-stage", "termd/default", "termd/wall"] {
            let err = resolver_off.connect("leaf", ns).err().unwrap();
            assert_eq!(err.code, StreamErrorCode::Refused, "service={ns:?}: {err}");
            assert!(
                err.message.contains("--non-agent-namespaces"),
                "expected flag hint in {err}"
            );
        }
        let err = resolver_off.connect("leaf", "termd/agents").err().unwrap();
        assert_eq!(
            err.code,
            StreamErrorCode::NotFound,
            "unstarted agents namespace must return not_found, got {err}"
        );

        // A non-default validated namespace is allowed iff a stored agent lives
        // in it; deleting that agent immediately returns to refused.
        let err = resolver_off.connect("leaf", "termd/team-a").err().unwrap();
        assert_eq!(err.code, StreamErrorCode::Refused, "{err}");
        store
            .create_agent(&agent_store::Agent {
                name: "w".into(),
                session_name: "agent-w".into(),
                backend: "shell".into(),
                namespace: "team-a".into(),
                created_at: Time::now(),
                ..Default::default()
            })
            .unwrap();
        let err = resolver_off.connect("leaf", "termd/team-a").err().unwrap();
        assert_eq!(
            err.code,
            StreamErrorCode::NotFound,
            "stored agent namespace must be allowed (unstarted -> not_found), got {err}"
        );
        store.delete_agent("w").unwrap();
        let err = resolver_off.connect("leaf", "termd/team-a").err().unwrap();
        assert_eq!(
            err.code,
            StreamErrorCode::Refused,
            "deleted agent namespace must immediately return refused, got {err}"
        );

        // Unsafe socket directory (mode 0755) must be refused without leaking
        // local socket paths to the remote caller.
        std::fs::set_permissions(guard.dir(), std::fs::Permissions::from_mode(0o755)).unwrap();
        let err = resolver_on.connect("leaf", "termd/agents").err().unwrap();
        std::fs::set_permissions(guard.dir(), std::fs::Permissions::from_mode(0o700)).unwrap();
        assert_eq!(
            err.code,
            StreamErrorCode::Refused,
            "0755 socket dir must be refused, got {err}"
        );
        let dir_str = guard.dir().to_string_lossy();
        assert!(
            !err.message.contains(dir_str.as_ref()) && !err.message.contains("termd.sock"),
            "resolver error must not leak local socket path: {err}"
        );
    }

    #[test]
    fn stream_sock_e2e_real_g3d_termd_and_command_log() {
        crate::require_termd!();
        let Some(busd) = installed_busd() else {
            return;
        };
        let env = crate::cli::testenv::TestEnv::with_termd();
        let termd = env.termd_ops();
        let ns = termd.namespace().to_string();
        let session = "bs-e2e-term";
        termd
            .create_session(session, &std::collections::HashMap::new())
            .unwrap();

        let hub_dir = short_tempdir();
        let leaf_dir = short_tempdir();
        let hub_id = init_identity(hub_dir.path(), "hub").unwrap();
        let leaf_id = init_identity(leaf_dir.path(), "leaf").unwrap();
        trust_peer(hub_dir.path(), leaf_id.public_bundle("")).unwrap();
        let hub_d = start_daemon(DaemonConfig {
            dir: hub_dir.path().to_path_buf(),
            host: "hub".into(),
            leaf_listen: "127.0.0.1:0".into(),
            remote_ops: None,
            busd_path: Some(busd.clone()),
        })
        .unwrap();
        trust_peer(
            leaf_dir.path(),
            hub_id.public_bundle(&format!("tls://{}", hub_d.leaf_addr())),
        )
        .unwrap();
        let leaf_d = start_daemon(DaemonConfig {
            dir: leaf_dir.path().to_path_buf(),
            host: "leaf".into(),
            leaf_listen: String::new(),
            remote_ops: None,
            busd_path: Some(busd),
        })
        .unwrap();

        let store = Arc::clone(env.ctx.store().unwrap());
        let resolver: Arc<dyn ServiceResolver> = Arc::new(
            BusServiceResolver::new("hub".into(), true, Arc::clone(env.service()))
                .with_build_id("test-build".into()),
        );
        let hub_sock = stream_socket_path(hub_dir.path());
        let leaf_sock = stream_socket_path(leaf_dir.path());
        let mut hub_srv = StreamServer::start_with_lock(
            &hub_sock,
            None,
            StreamServerConfig {
                own_host: "hub".into(),
                bus_dir: hub_dir.path().to_path_buf(),
                connect: make_connector(hub_dir.path().to_path_buf(), "hub".into()),
                serve_target: true,
                resolver: Some(resolver),
                open_timeout: DEFAULT_STREAM_OPEN_TIMEOUT,
            },
        )
        .unwrap();
        let hub_conn = connect_local(hub_dir.path(), "hub").unwrap();
        let _hub_alive = hub_conn.declare_alive(&subject_alive("hub")).unwrap();
        hub_conn.flush().unwrap();

        let mut leaf_srv = StreamServer::start_with_lock(
            &leaf_sock,
            None,
            StreamServerConfig {
                own_host: "leaf".into(),
                bus_dir: leaf_dir.path().to_path_buf(),
                connect: make_connector(leaf_dir.path().to_path_buf(), "leaf".into()),
                serve_target: false,
                resolver: None,
                open_timeout: DEFAULT_STREAM_OPEN_TIMEOUT,
            },
        )
        .unwrap();

        // Wait via watch_links until leaf sees hub up.
        let mut watch_sock = UnixStream::connect(&leaf_sock).unwrap();
        watch_sock.write_all(b"{\"op\":\"watch_links\"}\n").unwrap();
        let mut watch_r = BufReader::new(watch_sock);
        wait_watch_event(
            &mut watch_r,
            |v| v["ev"] == "link" && v["host"] == "hub" && v["up"] == true,
            "hub link up",
        );

        let service = format!("termd/{ns}");
        let stream_sock = dial_stream_sock(&leaf_sock, "hub", &service);

        // Speak real g3d-termd wire protocol directly over stream.sock!
        let mut client =
            g3d::Client::handshake(stream_sock, "bus-stream-e2e").expect("g3d handshake");
        assert!(client.welcome.proto[0] >= 1);

        let hub_counts = hub_srv.counts();
        assert_eq!(hub_counts.incoming, 1);
        assert_eq!(hub_counts.by_caller.get("leaf").copied(), Some(1));
        let leaf_counts = leaf_srv.counts();
        assert_eq!(leaf_counts.outgoing, 1);
        assert_eq!(leaf_counts.by_host.get("hub").copied(), Some(1));

        let list: g3d_wire::ListReply = client.request(g3d_wire::Op::List).expect("g3d Op::List");
        assert!(
            list.terminals.iter().any(|t| t.id == session),
            "expected {session} in {:?}",
            list.terminals
        );

        let sub: g3d_wire::SubscribeReply = client
            .request(g3d_wire::Op::Subscribe(g3d_wire::Subscribe {
                id: session.into(),
                mode: g3d_wire::Mode::Raw,
                role: g3d_wire::Role::Attach,
                cols: None,
                rows: None,
                if_vacant: None,
                transient: None,
                lease: None,
                flow: Some(g3d_wire::Flow::Lossy),
                history_rows: Some(100),
                viewport: None,
                state_events: None,
                suspended: None,
                last_created_at: None,
            }))
            .expect("g3d Op::Subscribe");

        let marker = "BUS_STREAM_TERMD_E2E_SECRET_42";
        client
            .input(sub.handle, format!("echo {marker}\n").as_bytes())
            .expect("g3d input");

        let deadline = std::time::Instant::now() + TEST_TIMEOUT;
        let mut seen = Vec::new();
        loop {
            assert!(
                std::time::Instant::now() < deadline,
                "timed out waiting for PTY output {marker}; got: {:?}",
                String::from_utf8_lossy(&seen)
            );
            let f = client.read_frame().expect("reading g3d frame");
            if matches!(
                f.ty,
                g3d_wire::frame::ty::OUTPUT | g3d_wire::frame::ty::REPAINT
            ) && f.stream == sub.handle
            {
                seen.extend_from_slice(&f.payload);
                if seen.windows(marker.len()).any(|w| w == marker.as_bytes()) {
                    break;
                }
            }
        }

        drop(client);
        // Wait for hub's close audit row to land (after pump tears down on client close).
        agent_base::await_::until("stream close command_log row", || {
            let rows = store
                .list_commands(&agent_store::CommandFilter::default())
                .unwrap_or_default();
            let has_close = rows.iter().any(|r| {
                r.args.len() >= 5
                    && r.args[0] == "stream"
                    && r.args[1] == "close"
                    && r.args[2] == service
                    && r.args[3] == "--from"
                    && r.args[4] == "leaf"
            });
            (format!("rows={}", rows.len()), has_close)
        });

        let rows = store
            .list_commands(&agent_store::CommandFilter::default())
            .unwrap();
        assert!(
            rows.iter().any(|r| {
                r.host == "hub"
                    && r.build == "test-build"
                    && r.args == ["stream", "open", service.as_str(), "--from", "leaf"]
            }),
            "missing stream open audit row in {rows:?}"
        );
        assert!(
            rows.iter()
                .all(|r| !r.args.iter().any(|a| a.contains(marker))),
            "stream payload leaked into command_log: {rows:?}"
        );

        let _ = termd.kill_session(session);
        drop(watch_r);
        leaf_srv.stop();
        hub_srv.stop();
        hub_conn.close();
        leaf_d.shutdown();
        hub_d.shutdown();
    }

    /// Two-hop (`leaf-a -> hub -> leaf-b`) real `g3d-termd` open over
    /// `stream.sock` repeated 20 times: as soon as `{"ok":true}\n` arrives,
    /// `leaf-a` writes `HELLO` via `g3d::Client::handshake` and must always
    /// receive `WELCOME` with zero lost first frame or `seq` gap.
    #[test]
    fn stream_sock_two_hop_real_g3d_termd_20_runs() {
        crate::require_termd!();
        let Some(busd) = installed_busd() else {
            return;
        };
        let env = crate::cli::testenv::TestEnv::with_termd();
        let termd = env.termd_ops();
        let ns = termd.namespace().to_string();
        let session = "bs-twohop-term";
        termd
            .create_session(session, &std::collections::HashMap::new())
            .unwrap();

        let hub_dir = short_tempdir();
        let leaf_a_dir = short_tempdir();
        let leaf_b_dir = short_tempdir();
        let hub_id = init_identity(hub_dir.path(), "hub").unwrap();
        let leaf_a_id = init_identity(leaf_a_dir.path(), "leaf-a").unwrap();
        let leaf_b_id = init_identity(leaf_b_dir.path(), "leaf-b").unwrap();
        trust_peer(hub_dir.path(), leaf_a_id.public_bundle("")).unwrap();
        trust_peer(hub_dir.path(), leaf_b_id.public_bundle("")).unwrap();

        let hub_d = start_daemon(DaemonConfig {
            dir: hub_dir.path().to_path_buf(),
            host: "hub".into(),
            leaf_listen: "127.0.0.1:0".into(),
            remote_ops: None,
            busd_path: Some(busd.clone()),
        })
        .unwrap();
        let hub_url = format!("tls://{}", hub_d.leaf_addr());
        trust_peer(leaf_a_dir.path(), hub_id.public_bundle(&hub_url)).unwrap();
        trust_peer(leaf_b_dir.path(), hub_id.public_bundle(&hub_url)).unwrap();

        let leaf_a_d = start_daemon(DaemonConfig {
            dir: leaf_a_dir.path().to_path_buf(),
            host: "leaf-a".into(),
            leaf_listen: String::new(),
            remote_ops: None,
            busd_path: Some(busd.clone()),
        })
        .unwrap();
        let leaf_b_d = start_daemon(DaemonConfig {
            dir: leaf_b_dir.path().to_path_buf(),
            host: "leaf-b".into(),
            leaf_listen: String::new(),
            remote_ops: None,
            busd_path: Some(busd),
        })
        .unwrap();

        let resolver: Arc<dyn ServiceResolver> = Arc::new(
            BusServiceResolver::new("leaf-b".into(), true, Arc::clone(env.service()))
                .with_build_id("test-build".into()),
        );
        let leaf_a_sock = stream_socket_path(leaf_a_dir.path());
        let leaf_b_sock = stream_socket_path(leaf_b_dir.path());

        let mut leaf_b_srv = StreamServer::start_with_lock(
            &leaf_b_sock,
            None,
            StreamServerConfig {
                own_host: "leaf-b".into(),
                bus_dir: leaf_b_dir.path().to_path_buf(),
                connect: make_connector(leaf_b_dir.path().to_path_buf(), "leaf-b".into()),
                serve_target: true,
                resolver: Some(resolver),
                open_timeout: DEFAULT_STREAM_OPEN_TIMEOUT,
            },
        )
        .unwrap();
        let leaf_b_conn = connect_local(leaf_b_dir.path(), "leaf-b").unwrap();
        let _leaf_b_alive = leaf_b_conn.declare_alive(&subject_alive("leaf-b")).unwrap();
        leaf_b_conn.flush().unwrap();

        let mut leaf_a_srv = StreamServer::start_with_lock(
            &leaf_a_sock,
            None,
            StreamServerConfig {
                own_host: "leaf-a".into(),
                bus_dir: leaf_a_dir.path().to_path_buf(),
                connect: make_connector(leaf_a_dir.path().to_path_buf(), "leaf-a".into()),
                serve_target: false,
                resolver: None,
                open_timeout: DEFAULT_STREAM_OPEN_TIMEOUT,
            },
        )
        .unwrap();

        let mut watch_sock = UnixStream::connect(&leaf_a_sock).unwrap();
        watch_sock.write_all(b"{\"op\":\"watch_links\"}\n").unwrap();
        let mut watch_r = BufReader::new(watch_sock);
        wait_watch_event(
            &mut watch_r,
            |v| v["ev"] == "link" && v["host"] == "leaf-b" && v["up"] == true,
            "leaf-a sees leaf-b up via hub",
        );

        let service = format!("termd/{ns}");
        for run in 0..20 {
            let sock = dial_stream_sock(&leaf_a_sock, "leaf-b", &service);
            let mut client = g3d::Client::handshake(sock, &format!("two-hop-{run}"))
                .unwrap_or_else(|e| panic!("run {run}: HELLO -> WELCOME failed: {e}"));
            let list: g3d_wire::ListReply = client
                .request(g3d_wire::Op::List)
                .unwrap_or_else(|e| panic!("run {run}: Op::List failed: {e}"));
            assert!(
                list.terminals.iter().any(|t| t.id == session),
                "run {run}: missing {session}"
            );
            drop(client);
        }

        let _ = termd.kill_session(session);
        drop(watch_r);
        leaf_a_srv.stop();
        leaf_b_srv.stop();
        leaf_b_conn.close();
        leaf_a_d.shutdown();
        leaf_b_d.shutdown();
        hub_d.shutdown();
    }

    /// L1: when EMFILE hits with `active == 0` and no reserve fd (either the
    /// initial `/dev/null` open failed or the post-reject reopen failed), the
    /// accept loop pauses (`fds[0].fd = -1`) without spinning, retries opening
    /// the spare on each accept-wake, and resumes once the spare reopens or a
    /// connection closes.
    #[test]
    fn emfile_with_no_reserve_fd_pauses_without_spinning_and_resumes_on_reopen_or_close() {
        let dir = short_tempdir();
        let sock_path = dir.path().join("emfile.sock");
        let listener = UnixListener::bind(&sock_path).unwrap();
        listener.set_nonblocking(true).unwrap();

        let (wake_rd, wake_wr) = nonblocking_pipe().unwrap();
        let wake_wr = Arc::new(wake_wr);
        let poke = |wr: &OwnedFd| {
            let b = [1u8];
            // SAFETY: non-blocking 1-byte write to owned test wake pipe.
            let _ = unsafe { libc::write(wr.as_raw_fd(), b.as_ptr().cast(), 1) };
        };

        let stop = Arc::new(AtomicBool::new(false));
        let conn_state = Arc::new((Mutex::new(0usize), Condvar::new()));
        let conn_close_seq = Arc::new(AtomicU64::new(0));

        // 0 = normal accept, 1 = always EMFILE, 2 = EMFILE once then normal (for spare-drop reject)
        let emfile_mode = Arc::new(AtomicU64::new(1));
        let allow_reserve = Arc::new(AtomicBool::new(false));
        let poll_iters = Arc::new(AtomicU64::new(0));
        let accept_calls = Arc::new(AtomicU64::new(0));

        let (emfile_tx, emfile_rx) = mpsc::channel::<()>();
        let (reserve_tx, reserve_rx) = mpsc::channel::<bool>();
        let (accepted_tx, accepted_rx) = mpsc::channel::<UnixStream>();
        let (drained_tx, drained_rx) = mpsc::channel::<()>();

        let stop_bg = Arc::clone(&stop);
        let conn_state_bg = Arc::clone(&conn_state);
        let conn_close_seq_bg = Arc::clone(&conn_close_seq);
        let emfile_mode_bg = Arc::clone(&emfile_mode);
        let allow_reserve_bg = Arc::clone(&allow_reserve);
        let poll_iters_bg = Arc::clone(&poll_iters);
        let accept_calls_bg = Arc::clone(&accept_calls);

        let handle = std::thread::spawn(move || {
            let mut emfile_reply = STREAM_EMFILE_REPLY.to_vec();
            emfile_reply.push(b'\n');
            run_accept_loop(
                &listener,
                &wake_rd,
                &stop_bg,
                &conn_state_bg,
                &conn_close_seq_bg,
                AcceptLoopConfig {
                    label: "stream.sock",
                    emfile_reply: &emfile_reply,
                },
                AcceptLoopHooks {
                    accept_fn: move |ln: &UnixListener| {
                        accept_calls_bg.fetch_add(1, Ordering::SeqCst);
                        match emfile_mode_bg.load(Ordering::SeqCst) {
                            1 => {
                                let _ = emfile_tx.send(());
                                Err(io::Error::from_raw_os_error(libc::EMFILE))
                            }
                            2 => {
                                emfile_mode_bg.store(0, Ordering::SeqCst);
                                let _ = emfile_tx.send(());
                                Err(io::Error::from_raw_os_error(libc::EMFILE))
                            }
                            _ => {
                                let res = ln.accept();
                                if matches!(&res, Err(e) if e.kind() == io::ErrorKind::WouldBlock) {
                                    let _ = drained_tx.send(());
                                }
                                res
                            }
                        }
                    },
                    open_reserve: move || {
                        let ok = allow_reserve_bg.load(Ordering::SeqCst);
                        let res = if ok {
                            std::fs::File::open("/dev/null").ok()
                        } else {
                            None
                        };
                        let _ = reserve_tx.send(res.is_some());
                        res
                    },
                    on_accept: move |sock| {
                        let _ = accepted_tx.send(sock);
                    },
                    on_poll: move || {
                        poll_iters_bg.fetch_add(1, Ordering::SeqCst);
                    },
                },
            );
        });

        // Initial `/dev/null` open fails (`reserve_fd = None`).
        assert!(!reserve_rx.recv_timeout(TEST_TIMEOUT).unwrap());

        // Case 1: connect client 1 while `active == 0` and no spare fd ->
        // EMFILE pauses accept immediately without spinning.
        let _client1 = UnixStream::connect(&sock_path).unwrap();
        emfile_rx.recv_timeout(TEST_TIMEOUT).unwrap();

        // Two wakes while spare reopen still fails: each tries `open_reserve`
        // once, stays paused, and never calls `accept` again.
        poke(&wake_wr);
        assert!(!reserve_rx.recv_timeout(TEST_TIMEOUT).unwrap());
        poke(&wake_wr);
        assert!(!reserve_rx.recv_timeout(TEST_TIMEOUT).unwrap());
        assert_eq!(
            accept_calls.load(Ordering::SeqCst),
            1,
            "paused loop must not call accept while spare reopen keeps failing"
        );
        let iters_after_case1 = poll_iters.load(Ordering::SeqCst);
        assert!(
            iters_after_case1 <= 6,
            "accept loop spun under EMFILE without spare fd: poll_iters={iters_after_case1}"
        );

        // Allow spare reopen + clear EMFILE -> wake reopens spare, resumes
        // accept, and accepts the queued client 1.
        allow_reserve.store(true, Ordering::SeqCst);
        emfile_mode.store(0, Ordering::SeqCst);
        poke(&wake_wr);
        assert!(reserve_rx.recv_timeout(TEST_TIMEOUT).unwrap());
        let accepted1 = accepted_rx.recv_timeout(TEST_TIMEOUT).unwrap();
        drop(accepted1);
        // The loop accepts again after each client. Case 2's one EMFILE must wait until that
        // found the queue empty, or it is spent before client 2 is there to be rejected.
        drained_rx.recv_timeout(TEST_TIMEOUT).unwrap();

        // Case 2: loop now holds a spare fd. Fail future spare reopens, inject
        // one EMFILE, and queue client 2 + client 3. Loop drops spare, accepts
        // & rejects client 2 with `too_many`, fails reopen, and pauses without
        // spinning even though client 3 is still queued on the listener.
        allow_reserve.store(false, Ordering::SeqCst);
        emfile_mode.store(2, Ordering::SeqCst);
        let client2 = UnixStream::connect(&sock_path).unwrap();
        // Set SO_RCVTIMEO immediately after connect (before the server closes
        // client2 on rejection). On macOS, setsockopt(SO_RCVTIMEO) returns
        // EINVAL once the peer has closed the Unix socket; if the server
        // already rejected and closed client2 before this line ran, the
        // buffered `too_many` reply + EOF are immediately readable without
        // blocking.
        if let Err(e) = client2.set_read_timeout(Some(TEST_TIMEOUT)) {
            assert_eq!(
                e.kind(),
                io::ErrorKind::InvalidInput,
                "unexpected set_read_timeout error on client2: {e}"
            );
        }
        let _client3 = UnixStream::connect(&sock_path).unwrap();
        emfile_rx.recv_timeout(TEST_TIMEOUT).unwrap();
        assert!(!reserve_rx.recv_timeout(TEST_TIMEOUT).unwrap());

        let mut r2 = BufReader::new(client2);
        let rej = read_json_line_desc(&mut r2, "EMFILE reserve-fd too_many reply");
        assert_eq!(rej["ok"], false);
        assert_eq!(rej["code"], "too_many");

        let accept_calls_paused = accept_calls.load(Ordering::SeqCst);
        let poll_iters_paused = poll_iters.load(Ordering::SeqCst);
        poke(&wake_wr);
        assert!(!reserve_rx.recv_timeout(TEST_TIMEOUT).unwrap());
        assert_eq!(
            accept_calls.load(Ordering::SeqCst),
            accept_calls_paused,
            "must stay paused with client 3 queued while reopen fails"
        );
        assert!(
            poll_iters.load(Ordering::SeqCst) <= poll_iters_paused + 2,
            "accept loop spun after failed spare reopen"
        );

        // Signaling a connection close wakes and resumes accept even while
        // spare reopen still fails, accepting queued client 3.
        conn_close_seq.fetch_add(1, Ordering::Release);
        poke(&wake_wr);
        assert!(!reserve_rx.recv_timeout(TEST_TIMEOUT).unwrap());
        let accepted3 = accepted_rx.recv_timeout(TEST_TIMEOUT).unwrap();
        drop(accepted3);

        stop.store(true, Ordering::SeqCst);
        poke(&wake_wr);
        handle.join().unwrap();
    }

    /// L1: a `watch_links` client that sends its JSON header and half-closes its
    /// write side (`shutdown(SHUT_WR)`) must continue receiving live link events
    /// rather than being disconnected as EOF/POLLHUP.
    #[test]
    fn watch_links_keeps_streaming_after_client_shut_wr() {
        let Some(busd) = installed_busd() else {
            return;
        };
        let hub_dir = short_tempdir();
        let leaf_dir = short_tempdir();
        let hub_id = init_identity(hub_dir.path(), "hub").unwrap();
        let leaf_id = init_identity(leaf_dir.path(), "leaf").unwrap();
        trust_peer(hub_dir.path(), leaf_id.public_bundle("")).unwrap();
        let hub_d = start_daemon(DaemonConfig {
            dir: hub_dir.path().to_path_buf(),
            host: "hub".into(),
            leaf_listen: "127.0.0.1:0".into(),
            remote_ops: None,
            busd_path: Some(busd.clone()),
        })
        .unwrap();
        trust_peer(
            leaf_dir.path(),
            hub_id.public_bundle(&format!("tls://{}", hub_d.leaf_addr())),
        )
        .unwrap();
        let leaf_d = start_daemon(DaemonConfig {
            dir: leaf_dir.path().to_path_buf(),
            host: "leaf".into(),
            leaf_listen: String::new(),
            remote_ops: None,
            busd_path: Some(busd),
        })
        .unwrap();

        let leaf_sock = stream_socket_path(leaf_dir.path());
        let mut leaf_srv = StreamServer::start_with_lock(
            &leaf_sock,
            None,
            StreamServerConfig {
                own_host: "leaf".into(),
                bus_dir: leaf_dir.path().to_path_buf(),
                connect: make_connector(leaf_dir.path().to_path_buf(), "leaf".into()),
                serve_target: false,
                resolver: None,
                open_timeout: DEFAULT_STREAM_OPEN_TIMEOUT,
            },
        )
        .unwrap();

        // Client sends `watch_links` and immediately half-closes its write side.
        let mut watch_sock = UnixStream::connect(&leaf_sock).unwrap();
        watch_sock.write_all(b"{\"op\":\"watch_links\"}\n").unwrap();
        watch_sock.shutdown(Shutdown::Write).unwrap();
        let mut watch_r = BufReader::new(watch_sock);
        wait_watch_event(
            &mut watch_r,
            |v| v["ev"] == "bus" && v["up"] == true,
            "initial bus up after client SHUT_WR",
        );

        // Bring `hub` alive + serving stream AFTER client's SHUT_WR; the half-closed
        // watcher must still receive both the `up: true` and `up: false` transitions.
        let hub_conn = connect_local(hub_dir.path(), "hub").unwrap();
        let mut hub_alive = hub_conn.declare_alive(&subject_alive("hub")).unwrap();
        hub_conn.flush().unwrap();
        let hub_sock = stream_socket_path(hub_dir.path());
        let mut hub_srv = StreamServer::start_with_lock(
            &hub_sock,
            None,
            StreamServerConfig {
                own_host: "hub".into(),
                bus_dir: hub_dir.path().to_path_buf(),
                connect: make_connector(hub_dir.path().to_path_buf(), "hub".into()),
                serve_target: true,
                resolver: Some(Arc::new(FnResolver(Box::new(|_, _| {
                    let (a, _b) = UnixStream::pair().unwrap();
                    Ok(ResolvedService {
                        stream: a,
                        on_close: None,
                    })
                })))),
                open_timeout: DEFAULT_STREAM_OPEN_TIMEOUT,
            },
        )
        .unwrap();
        wait_watch_event(
            &mut watch_r,
            |v| v["ev"] == "link" && v["host"] == "hub" && v["up"] == true,
            "live hub up event after client SHUT_WR",
        );

        hub_alive.undeclare().unwrap();
        hub_conn.flush().unwrap();
        wait_watch_event(
            &mut watch_r,
            |v| v["ev"] == "link" && v["host"] == "hub" && v["up"] == false,
            "live hub down event after client SHUT_WR",
        );

        // Full close on client side lets the watcher handler exit cleanly.
        drop(watch_r);
        hub_srv.stop();
        leaf_srv.stop();
        hub_conn.close();
        leaf_d.shutdown();
        hub_d.shutdown();
    }

    #[test]
    fn handle_stream_conn_emits_wake_timeline_stream_open_and_probe() {
        #[derive(Clone, Default)]
        struct BufWriter(Arc<Mutex<Vec<u8>>>);
        struct BufGuard(Arc<Mutex<Vec<u8>>>);
        impl std::io::Write for BufGuard {
            fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
                self.0.lock().unwrap().extend_from_slice(buf);
                Ok(buf.len())
            }
            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }
        impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for BufWriter {
            type Writer = BufGuard;
            fn make_writer(&'a self) -> Self::Writer {
                BufGuard(Arc::clone(&self.0))
            }
        }

        let dir = tempfile::tempdir().unwrap();
        let tracker = LinkTracker::new("host-a", Some(dir.path().to_path_buf()));
        let stop = Arc::new(AtomicBool::new(false));
        let (stop_ctx, _cancel) = Context::with_cancel(&Context::background());
        let local_streams = Arc::new(AtomicUsize::new(0));
        let hooks = LocalStreamTestHooks::default();
        let dp_cfg = StreamDpConfig::default();
        let dp_active = Arc::new(AtomicBool::new(false));

        let buf = BufWriter::default();
        let subscriber = tracing_subscriber::fmt()
            .with_ansi(false)
            .with_writer(buf.clone())
            .finish();

        tracing::subscriber::with_default(subscriber, || {
            // 1. Dial request (bus is down -> immediate deterministic error reply).
            let (mut client, server) = UnixStream::pair().unwrap();
            client
                .write_all(b"{\"op\":\"dial\",\"host\":\"host-b\",\"service\":\"termd/agents\"}\n")
                .unwrap();
            handle_stream_conn(
                server,
                dir.path(),
                "host-a",
                None,
                &local_streams,
                &tracker,
                &dp_cfg,
                &dp_active,
                &stop,
                &stop_ctx,
                &hooks,
            );
            let mut reply = String::new();
            BufReader::new(client).read_line(&mut reply).unwrap();
            assert!(reply.contains("\"ok\":false"), "dial reply = {reply}");

            // 2. Dial with embedded newline in service -> escaped, stays one line.
            let (mut client, server) = UnixStream::pair().unwrap();
            client
                .write_all(b"{\"op\":\"dial\",\"host\":\"host-b\",\"service\":\"bad\\nforged\"}\n")
                .unwrap();
            handle_stream_conn(
                server,
                dir.path(),
                "host-a",
                None,
                &local_streams,
                &tracker,
                &dp_cfg,
                &dp_active,
                &stop,
                &stop_ctx,
                &hooks,
            );
            let mut reply = String::new();
            BufReader::new(client).read_line(&mut reply).unwrap();
            assert!(reply.contains("\"ok\":false"), "bad dial reply = {reply}");

            // 3. Probe request (bus is down -> immediate deterministic error reply).
            let (mut client, server) = UnixStream::pair().unwrap();
            client
                .write_all(b"{\"op\":\"probe\",\"reason\":\"wake\"}\n")
                .unwrap();
            handle_stream_conn(
                server,
                dir.path(),
                "host-a",
                None,
                &local_streams,
                &tracker,
                &dp_cfg,
                &dp_active,
                &stop,
                &stop_ctx,
                &hooks,
            );
            let mut reply = String::new();
            BufReader::new(client).read_line(&mut reply).unwrap();
            assert!(reply.contains("\"ok\":false"), "probe reply = {reply}");
        });

        let logged = String::from_utf8(buf.0.lock().unwrap().clone()).unwrap();
        assert_eq!(
            logged.lines().count(),
            3,
            "newlines in request fields must be escaped, not split log lines:\n{logged}"
        );
        assert!(
            logged.contains("wake-timeline: stream_open")
                && logged.contains("host=\"host-b\"")
                && logged.contains("service=\"termd/agents\"")
                && logged.contains("service=\"bad\\nforged\"")
                && logged.contains("outcome=\"err\""),
            "expected stream_open lines in:\n{logged}"
        );
        assert!(
            logged.contains("wake-timeline: stream_probe")
                && logged.contains("reason=\"wake\"")
                && logged.contains("outcome=\"err\""),
            "expected stream_probe line in:\n{logged}"
        );
    }

    // -----------------------------------------------------------------------
    // Fleet Data Plane (`rmux-dp/1`) end-to-end hermetic integration tests
    // (127.0.0.1:0, zero wall-clock sleeps — barriers/channels/liveliness only)
    // -----------------------------------------------------------------------

    #[test]
    fn dp_e2e_leaf_to_hub_quic_stream_fin_drain_and_audit() {
        let Some(busd) = installed_busd() else {
            return;
        };
        let hub_dir = short_tempdir();
        let leaf_dir = short_tempdir();
        let hub_id = init_identity(hub_dir.path(), "hub").unwrap();
        let leaf_id = init_identity(leaf_dir.path(), "leaf").unwrap();
        trust_peer(hub_dir.path(), leaf_id.public_bundle("")).unwrap();

        let hub_d = agent_bus::start_daemon_with_dp(
            DaemonConfig {
                dir: hub_dir.path().to_path_buf(),
                host: "hub".into(),
                leaf_listen: "127.0.0.1:0".into(),
                remote_ops: None,
                busd_path: Some(busd.clone()),
            },
            agent_bus::DaemonDpConfig {
                dp_listen: Some("127.0.0.1:0".into()),
                ..Default::default()
            },
        )
        .unwrap();
        let hub_dp_addr: std::net::SocketAddr = hub_d
            .dp_addr()
            .parse()
            .expect("hub dp_addr must be bound SocketAddr");
        let hub_dp_port = hub_dp_addr.port();

        trust_peer(
            leaf_dir.path(),
            hub_id.public_bundle(&format!("tls://{}", hub_d.leaf_addr())),
        )
        .unwrap();
        let leaf_d = agent_bus::start_daemon_with_dp(
            DaemonConfig {
                dir: leaf_dir.path().to_path_buf(),
                host: "leaf".into(),
                leaf_listen: String::new(),
                remote_ops: None,
                busd_path: Some(busd),
            },
            agent_bus::DaemonDpConfig {
                dp_port: Some(hub_dp_port),
                ..Default::default()
            },
        )
        .unwrap();

        let opened_audit = Arc::new(Mutex::new(Vec::<String>::new()));
        let opened_audit_cl = Arc::clone(&opened_audit);
        let (closed_tx, closed_rx) = mpsc::sync_channel::<String>(8);

        let resolver: Arc<dyn ServiceResolver> =
            Arc::new(FnResolver(Box::new(move |caller, svc| {
                opened_audit_cl
                    .lock()
                    .unwrap()
                    .push(format!("open:{caller}:{svc}"));
                let tx = closed_tx.clone();
                let caller_owned = caller.to_string();
                let svc_owned = svc.to_string();
                let on_close: agent_bus::stream::StreamCloseHook = Box::new(move |why, _dur| {
                    let _ = tx.send(format!("close:{caller_owned}:{svc_owned}:{why}"));
                });
                match svc {
                    "echo" => {
                        let (bus_end, mut svc_end) = UnixStream::pair().unwrap();
                        std::thread::spawn(move || {
                            let mut b = [0u8; 4096];
                            while let Ok(n) = svc_end.read(&mut b) {
                                if n == 0 || svc_end.write_all(&b[..n]).is_err() {
                                    break;
                                }
                            }
                        });
                        Ok(ResolvedService {
                            stream: bus_end,
                            on_close: Some(on_close),
                        })
                    }
                    "restart_err" => {
                        // Mimics termd writing `ERROR restart\n` then closing immediately (`I4`).
                        let (bus_end, mut svc_end) = UnixStream::pair().unwrap();
                        std::thread::spawn(move || {
                            let _ = svc_end.write_all(b"ERROR restart\n");
                            let _ = svc_end.shutdown(Shutdown::Both);
                        });
                        Ok(ResolvedService {
                            stream: bus_end,
                            on_close: Some(on_close),
                        })
                    }
                    _ => Err(StreamDialError::new(
                        StreamErrorCode::NotFound,
                        format!("unknown service {svc}"),
                    )),
                }
            })));

        let hub_sock = stream_socket_path(hub_dir.path());
        let leaf_sock = stream_socket_path(leaf_dir.path());

        let mut hub_srv = StreamServer::start_with_dp(
            &hub_sock,
            None,
            StreamServerConfig {
                own_host: "hub".into(),
                bus_dir: hub_dir.path().to_path_buf(),
                connect: make_connector(hub_dir.path().to_path_buf(), "hub".into()),
                serve_target: true,
                resolver: Some(resolver),
                open_timeout: DEFAULT_STREAM_OPEN_TIMEOUT,
            },
            StreamDpConfig {
                enabled: true,
                is_hub: true,
                dp_port: hub_dp_port,
                ..Default::default()
            },
        )
        .unwrap();
        let hub_alive_conn = connect_local(hub_dir.path(), "hub").unwrap();
        let _hub_alive = hub_alive_conn.declare_alive(&subject_alive("hub")).unwrap();

        let mut leaf_srv = StreamServer::start_with_dp(
            &leaf_sock,
            None,
            StreamServerConfig {
                own_host: "leaf".into(),
                bus_dir: leaf_dir.path().to_path_buf(),
                connect: make_connector(leaf_dir.path().to_path_buf(), "leaf".into()),
                serve_target: false,
                resolver: None,
                open_timeout: DEFAULT_STREAM_OPEN_TIMEOUT,
            },
            StreamDpConfig {
                enabled: true,
                is_hub: false,
                dp_port: hub_dp_port,
                ..Default::default()
            },
        )
        .unwrap();

        // Event-driven readiness: wait for `watch_links` hub up AND hub `serves/dp`.
        let mut watch_sock = UnixStream::connect(&leaf_sock).unwrap();
        watch_sock.write_all(b"{\"op\":\"watch_links\"}\n").unwrap();
        let mut watch_r = BufReader::new(watch_sock);
        let _ = wait_watch_event(
            &mut watch_r,
            |v| v["ev"] == "link" && v["host"] == "hub" && v["up"] == true,
            "hub link up",
        );
        assert!(
            leaf_srv
                .status_handle()
                .tracker()
                .wait_host_serves_dp("hub", true, TEST_TIMEOUT),
            "leaf never observed hub serves/dp"
        );

        // 1. Leaf -> hub bidirectional echo over QUIC Data Plane.
        {
            let mut s = UnixStream::connect(&leaf_sock).unwrap();
            s.set_read_timeout(Some(TEST_TIMEOUT)).unwrap();
            s.write_all(b"{\"op\":\"dial\",\"host\":\"hub\",\"service\":\"echo\"}\n")
                .unwrap();
            let mut r = BufReader::new(s);
            let rep = read_json_line(&mut r);
            assert_eq!(rep["ok"], true, "echo dial reply = {rep}");
            let mut s = r.into_inner();
            s.write_all(b"hello-over-quic").unwrap();
            s.shutdown(Shutdown::Write).unwrap();
            let mut got = Vec::new();
            s.read_to_end(&mut got).unwrap();
            assert_eq!(got, b"hello-over-quic");
        }
        let close_echo = closed_rx
            .recv_timeout(TEST_TIMEOUT)
            .expect("echo close audit hook");
        assert!(
            close_echo.starts_with("close:leaf:echo:"),
            "close_echo = {close_echo}"
        );

        // 2. `ERROR restart\n` FIN drain (`I4`): target writes error line and closes immediately.
        {
            let mut s = UnixStream::connect(&leaf_sock).unwrap();
            s.set_read_timeout(Some(TEST_TIMEOUT)).unwrap();
            s.write_all(b"{\"op\":\"dial\",\"host\":\"hub\",\"service\":\"restart_err\"}\n")
                .unwrap();
            let mut r = BufReader::new(s);
            let rep = read_json_line(&mut r);
            assert_eq!(rep["ok"], true, "restart_err dial reply = {rep}");
            let mut s = r.into_inner();
            let mut drained = Vec::new();
            s.read_to_end(&mut drained).unwrap();
            assert_eq!(
                drained, b"ERROR restart\n",
                "FIN drain must preserve full ERROR restart line before EOF"
            );
        }
        let close_restart = closed_rx
            .recv_timeout(TEST_TIMEOUT)
            .expect("restart_err close audit hook");
        assert!(
            close_restart.starts_with("close:leaf:restart_err:"),
            "close_restart = {close_restart}"
        );

        let opened = opened_audit.lock().unwrap().clone();
        assert_eq!(
            opened,
            vec!["open:leaf:echo", "open:leaf:restart_err"],
            "verified caller must propagate into target audit"
        );

        let leaf_stats = DpIpcClient::status(&dp_socket_path(leaf_dir.path())).unwrap();
        let hub_stats = DpIpcClient::status(&dp_socket_path(hub_dir.path())).unwrap();
        assert!(!leaf_stats.listening);
        assert!(hub_stats.listening);
        assert_eq!(hub_stats.listen_addr, hub_d.dp_addr());
        assert!(leaf_stats.streams_opened_total >= 2, "{leaf_stats:?}");
        assert!(hub_stats.streams_opened_total >= 2, "{hub_stats:?}");
        assert_eq!(leaf_stats.fallback_zenoh_total, 0, "{leaf_stats:?}");
        assert_eq!(hub_stats.fallback_zenoh_total, 0, "{hub_stats:?}");

        drop(watch_r);
        leaf_srv.stop();
        hub_srv.stop();
        drop(_hub_alive);
        hub_alive_conn.close();
        leaf_d.shutdown();
        hub_d.shutdown();
    }

    #[test]
    fn dp_e2e_hub_to_leaf_bidirectional_over_idle_leaf_via_dp_nudge() {
        let Some(busd) = installed_busd() else {
            return;
        };
        let hub_dir = short_tempdir();
        let leaf_dir = short_tempdir();
        let hub_id = init_identity(hub_dir.path(), "hub").unwrap();
        let leaf_id = init_identity(leaf_dir.path(), "leaf").unwrap();
        trust_peer(hub_dir.path(), leaf_id.public_bundle("")).unwrap();

        let hub_d = agent_bus::start_daemon_with_dp(
            DaemonConfig {
                dir: hub_dir.path().to_path_buf(),
                host: "hub".into(),
                leaf_listen: "127.0.0.1:0".into(),
                remote_ops: None,
                busd_path: Some(busd.clone()),
            },
            agent_bus::DaemonDpConfig {
                dp_listen: Some("127.0.0.1:0".into()),
                ..Default::default()
            },
        )
        .unwrap();
        trust_peer(
            leaf_dir.path(),
            hub_id.public_bundle(&format!("tls://{}", hub_d.leaf_addr())),
        )
        .unwrap();
        // Leaf starts with default dp_port (not knowing hub's ephemeral UDP port);
        // hub's bound UDP port is delivered dynamically inside `OP_DP_NUDGE`.
        let leaf_d = agent_bus::start_daemon_with_dp(
            DaemonConfig {
                dir: leaf_dir.path().to_path_buf(),
                host: "leaf".into(),
                leaf_listen: String::new(),
                remote_ops: None,
                busd_path: Some(busd),
            },
            agent_bus::DaemonDpConfig::default(),
        )
        .unwrap();

        // Wire leaf's `OP_DP_NUDGE` RPC handler using `agent_service::new_rpc_handler_with`
        // and the real `handle_dp_nudge`.
        let leaf_env = super::super::testenv::TestEnv::new();
        leaf_env
            .ctx
            .set_termd(Arc::new(super::super::testenv::NoTerm));
        let leaf_bus_dir_nudge = leaf_dir.path().to_path_buf();
        let leaf_rpc_handler = Arc::new(agent_service::new_rpc_handler_with(
            Arc::clone(leaf_env.service()),
            agent_service::RpcExtras {
                dp_nudge: Some(Box::new(move |rpc_ctx, req| {
                    let Some(caller) = rpc_ctx.caller() else {
                        anyhow::bail!("dp_nudge requires a bus-verified caller");
                    };
                    handle_dp_nudge(
                        &leaf_bus_dir_nudge,
                        "leaf",
                        true,
                        DEFAULT_DP_PORT,
                        &caller.host,
                        req,
                    )
                })),
                ..Default::default()
            },
        ));
        let leaf_rpc_conn = connect_local(leaf_dir.path(), "leaf").unwrap();
        let leaf_rpc = agent_bus::serve_rpc(
            &leaf_rpc_conn,
            "leaf",
            leaf_rpc_handler,
            &[agent_bus::OP_DP_NUDGE],
        )
        .unwrap();
        let _leaf_alive = leaf_rpc_conn.declare_alive(&subject_alive("leaf")).unwrap();
        let hub_alive_conn = connect_local(hub_dir.path(), "hub").unwrap();
        let _hub_alive = hub_alive_conn.declare_alive(&subject_alive("hub")).unwrap();

        let leaf_resolver: Arc<dyn ServiceResolver> =
            Arc::new(FnResolver(Box::new(|caller, svc| {
                if caller != "hub" || svc != "echo" {
                    return Err(StreamDialError::new(
                        StreamErrorCode::Refused,
                        format!("unexpected caller={caller} svc={svc}"),
                    ));
                }
                let (bus_end, mut svc_end) = UnixStream::pair().unwrap();
                std::thread::spawn(move || {
                    let mut b = [0u8; 4096];
                    while let Ok(n) = svc_end.read(&mut b) {
                        if n == 0 || svc_end.write_all(&b[..n]).is_err() {
                            break;
                        }
                    }
                });
                Ok(ResolvedService {
                    stream: bus_end,
                    on_close: None,
                })
            })));

        let hub_sock = stream_socket_path(hub_dir.path());
        let leaf_sock = stream_socket_path(leaf_dir.path());

        let mut leaf_srv = StreamServer::start_with_dp(
            &leaf_sock,
            None,
            StreamServerConfig {
                own_host: "leaf".into(),
                bus_dir: leaf_dir.path().to_path_buf(),
                connect: make_connector(leaf_dir.path().to_path_buf(), "leaf".into()),
                serve_target: true,
                resolver: Some(leaf_resolver),
                open_timeout: DEFAULT_STREAM_OPEN_TIMEOUT,
            },
            StreamDpConfig {
                enabled: true,
                is_hub: false,
                dp_port: DEFAULT_DP_PORT,
                ..Default::default()
            },
        )
        .unwrap();

        let mut hub_srv = StreamServer::start_with_dp(
            &hub_sock,
            None,
            StreamServerConfig {
                own_host: "hub".into(),
                bus_dir: hub_dir.path().to_path_buf(),
                connect: make_connector(hub_dir.path().to_path_buf(), "hub".into()),
                serve_target: false,
                resolver: None,
                open_timeout: DEFAULT_STREAM_OPEN_TIMEOUT,
            },
            StreamDpConfig {
                enabled: true,
                is_hub: true,
                dp_port: DEFAULT_DP_PORT,
                ..Default::default()
            },
        )
        .unwrap();

        let mut watch_sock = UnixStream::connect(&hub_sock).unwrap();
        watch_sock.write_all(b"{\"op\":\"watch_links\"}\n").unwrap();
        let mut watch_r = BufReader::new(watch_sock);
        let _ = wait_watch_event(
            &mut watch_r,
            |v| v["ev"] == "link" && v["host"] == "leaf" && v["up"] == true,
            "leaf link up on hub",
        );
        assert!(
            hub_srv
                .status_handle()
                .tracker()
                .wait_host_serves_dp("leaf", true, TEST_TIMEOUT),
            "hub never observed leaf serves/dp"
        );

        // Confirm both endpoints start completely idle (zero open QUIC connections).
        assert_eq!(
            DpIpcClient::status(&dp_socket_path(hub_dir.path()))
                .unwrap()
                .active_connections,
            0
        );
        assert_eq!(
            DpIpcClient::status(&dp_socket_path(leaf_dir.path()))
                .unwrap()
                .active_connections,
            0
        );

        // Hub dials idle leaf over `stream.sock`: triggers Zenoh `OP_DP_NUDGE` ->
        // leaf dials hub -> event-driven inbound await completes -> QUIC echo flows!
        {
            let mut s = UnixStream::connect(&hub_sock).unwrap();
            s.set_read_timeout(Some(TEST_TIMEOUT)).unwrap();
            s.write_all(b"{\"op\":\"dial\",\"host\":\"leaf\",\"service\":\"echo\"}\n")
                .unwrap();
            let mut r = BufReader::new(s);
            let rep = read_json_line(&mut r);
            assert_eq!(rep["ok"], true, "hub->leaf dial reply = {rep}");
            let mut s = r.into_inner();
            s.write_all(b"hub-to-leaf-via-nudge").unwrap();
            s.shutdown(Shutdown::Write).unwrap();
            let mut got = Vec::new();
            s.read_to_end(&mut got).unwrap();
            assert_eq!(got, b"hub-to-leaf-via-nudge");
        }

        let hub_stats = DpIpcClient::status(&dp_socket_path(hub_dir.path())).unwrap();
        let leaf_stats = DpIpcClient::status(&dp_socket_path(leaf_dir.path())).unwrap();
        assert!(hub_stats.streams_opened_total >= 1, "{hub_stats:?}");
        assert!(leaf_stats.streams_opened_total >= 1, "{leaf_stats:?}");
        assert_eq!(hub_stats.fallback_zenoh_total, 0, "{hub_stats:?}");
        assert_eq!(leaf_stats.fallback_zenoh_total, 0, "{leaf_stats:?}");

        drop(watch_r);
        hub_srv.stop();
        leaf_srv.stop();
        leaf_rpc.stop();
        drop(_leaf_alive);
        drop(_hub_alive);
        leaf_rpc_conn.close();
        hub_alive_conn.close();
        leaf_d.shutdown();
        hub_d.shutdown();
    }

    #[test]
    fn dp_e2e_remote_ops_excluding_stream_and_transcript_refuses_quic_open() {
        let Some(busd) = installed_busd() else {
            return;
        };

        // Part 1: `--remote-ops` excluding `stream` -> `serve_target: false` refuses QUIC open (`I3`).
        {
            let hub_dir = short_tempdir();
            let leaf_dir = short_tempdir();
            let hub_id = init_identity(hub_dir.path(), "hub").unwrap();
            let leaf_id = init_identity(leaf_dir.path(), "leaf").unwrap();
            trust_peer(hub_dir.path(), leaf_id.public_bundle("")).unwrap();

            let ops_no_stream: Vec<String> = agent_bus::DEFAULT_REMOTE_OPS
                .iter()
                .filter(|op| **op != agent_bus::OP_STREAM)
                .map(|s| (*s).to_string())
                .collect();
            let hub_serves_stream = super::super::bus::remote_ops_serves_stream(&ops_no_stream);
            assert!(
                !hub_serves_stream,
                "ops_no_stream must derive serve_target == false"
            );
            let hub_d = agent_bus::start_daemon_with_dp(
                DaemonConfig {
                    dir: hub_dir.path().to_path_buf(),
                    host: "hub".into(),
                    leaf_listen: "127.0.0.1:0".into(),
                    remote_ops: Some(ops_no_stream),
                    busd_path: Some(busd.clone()),
                },
                agent_bus::DaemonDpConfig {
                    dp_listen: Some("127.0.0.1:0".into()),
                    ..Default::default()
                },
            )
            .unwrap();
            let hub_dp_addr = hub_d.dp_addr().to_string();
            let hub_dp_port = hub_dp_addr.parse::<std::net::SocketAddr>().unwrap().port();
            trust_peer(
                leaf_dir.path(),
                hub_id.public_bundle(&format!("tls://{}", hub_d.leaf_addr())),
            )
            .unwrap();
            let leaf_d = agent_bus::start_daemon_with_dp(
                DaemonConfig {
                    dir: leaf_dir.path().to_path_buf(),
                    host: "leaf".into(),
                    leaf_listen: String::new(),
                    remote_ops: None,
                    busd_path: Some(busd.clone()),
                },
                agent_bus::DaemonDpConfig {
                    dp_port: Some(hub_dp_port),
                    ..Default::default()
                },
            )
            .unwrap();

            // Pass a REAL accepting resolver alongside `serve_target` derived from
            // `--remote-ops` (`T1`): if `cfg.serve_target &&` were removed from
            // `DpBridge::start`, this resolver would be registered and the QUIC
            // dial below would succeed instead of being refused!
            let real_resolver: Arc<dyn ServiceResolver> =
                Arc::new(FnResolver(Box::new(|_c, _s| {
                    let (bus_end, mut svc_end) = UnixStream::pair().unwrap();
                    std::thread::spawn(move || {
                        let mut b = [0u8; 4096];
                        while let Ok(n) = svc_end.read(&mut b) {
                            if n == 0 || svc_end.write_all(&b[..n]).is_err() {
                                break;
                            }
                        }
                    });
                    Ok(ResolvedService {
                        stream: bus_end,
                        on_close: None,
                    })
                })));
            let hub_sock = stream_socket_path(hub_dir.path());
            let leaf_sock = stream_socket_path(leaf_dir.path());
            let mut hub_srv = StreamServer::start_with_dp(
                &hub_sock,
                None,
                StreamServerConfig {
                    own_host: "hub".into(),
                    bus_dir: hub_dir.path().to_path_buf(),
                    connect: make_connector(hub_dir.path().to_path_buf(), "hub".into()),
                    serve_target: hub_serves_stream,
                    resolver: Some(real_resolver),
                    open_timeout: DEFAULT_STREAM_OPEN_TIMEOUT,
                },
                StreamDpConfig {
                    enabled: true,
                    is_hub: true,
                    dp_port: hub_dp_port,
                    ..Default::default()
                },
            )
            .unwrap();
            let hub_alive_conn = connect_local(hub_dir.path(), "hub").unwrap();
            let _hub_alive = hub_alive_conn.declare_alive(&subject_alive("hub")).unwrap();

            let mut leaf_srv = StreamServer::start_with_dp(
                &leaf_sock,
                None,
                StreamServerConfig {
                    own_host: "leaf".into(),
                    bus_dir: leaf_dir.path().to_path_buf(),
                    connect: make_connector(leaf_dir.path().to_path_buf(), "leaf".into()),
                    serve_target: false,
                    resolver: None,
                    open_timeout: DEFAULT_STREAM_OPEN_TIMEOUT,
                },
                StreamDpConfig {
                    enabled: true,
                    is_hub: false,
                    dp_port: hub_dp_port,
                    ..Default::default()
                },
            )
            .unwrap();

            assert!(
                leaf_srv
                    .status_handle()
                    .tracker()
                    .wait_host_serves_dp("hub", true, TEST_TIMEOUT),
                "leaf never observed hub serves/dp"
            );

            // Via `stream.sock`: refused up front as `not_ready` because hub does not declare `serves/stream`.
            {
                let mut s = UnixStream::connect(&leaf_sock).unwrap();
                s.set_read_timeout(Some(TEST_TIMEOUT)).unwrap();
                s.write_all(b"{\"op\":\"dial\",\"host\":\"hub\",\"service\":\"termd/agents\"}\n")
                    .unwrap();
                let mut r = BufReader::new(s);
                let rep = read_json_line(&mut r);
                assert_eq!(rep["ok"], false, "{rep}");
                assert_eq!(rep["code"], "not_ready", "{rep}");
            }

            // Direct QUIC dial (bypassing `serves/stream` gate): hub MUST refuse at QUIC layer
            // with `code: "refused", fallback_zenoh: false` (`I3`).
            let (_v_app, v_bridge) = UnixStream::pair().unwrap();
            let resp = DpIpcClient::dial(
                &dp_socket_path(leaf_dir.path()),
                &DpDialParams::new("hub", "termd/agents").with_peer_addr(&hub_dp_addr),
                v_bridge.as_raw_fd(),
            )
            .unwrap();
            match resp {
                DpIpcResp::Dial {
                    ok,
                    code,
                    fallback_zenoh,
                    ..
                } => {
                    assert!(!ok);
                    assert!(
                        !fallback_zenoh,
                        "remote refusal must NOT fall back to Zenoh"
                    );
                    assert_eq!(code, "refused");
                }
                other => panic!("unexpected dp.sock reply: {other:?}"),
            }
            let st = DpIpcClient::status(&dp_socket_path(leaf_dir.path())).unwrap();
            assert_eq!(st.fallback_zenoh_total, 0, "{st:?}");

            leaf_srv.stop();
            hub_srv.stop();
            drop(_hub_alive);
            hub_alive_conn.close();
            leaf_d.shutdown();
            hub_d.shutdown();
        }

        // Part 2: Real `BusServiceResolver` enforces `serve_remote_transcript: false` and
        // `serve_non_agent_namespaces: false` identically over QUIC without Zenoh fallback.
        {
            let hub_env = super::super::testenv::TestEnv::new();
            hub_env
                .ctx
                .set_termd(Arc::new(super::super::testenv::NoTerm));
            let hub_dir = PathBuf::from(hub_env.ctx.cfg().bus_dir());
            std::fs::create_dir_all(&hub_dir).unwrap();
            let leaf_dir = short_tempdir();
            let hub_id = init_identity(&hub_dir, "hub").unwrap();
            let leaf_id = init_identity(leaf_dir.path(), "leaf").unwrap();
            trust_peer(&hub_dir, leaf_id.public_bundle("")).unwrap();

            let hub_d = agent_bus::start_daemon_with_dp(
                DaemonConfig {
                    dir: hub_dir.clone(),
                    host: "hub".into(),
                    leaf_listen: "127.0.0.1:0".into(),
                    remote_ops: None,
                    busd_path: Some(busd.clone()),
                },
                agent_bus::DaemonDpConfig {
                    dp_listen: Some("127.0.0.1:0".into()),
                    ..Default::default()
                },
            )
            .unwrap();
            let hub_dp_port = hub_d
                .dp_addr()
                .parse::<std::net::SocketAddr>()
                .unwrap()
                .port();
            trust_peer(
                leaf_dir.path(),
                hub_id.public_bundle(&format!("tls://{}", hub_d.leaf_addr())),
            )
            .unwrap();
            let leaf_d = agent_bus::start_daemon_with_dp(
                DaemonConfig {
                    dir: leaf_dir.path().to_path_buf(),
                    host: "leaf".into(),
                    leaf_listen: String::new(),
                    remote_ops: None,
                    busd_path: Some(busd),
                },
                agent_bus::DaemonDpConfig {
                    dp_port: Some(hub_dp_port),
                    ..Default::default()
                },
            )
            .unwrap();

            let resolver: Arc<dyn ServiceResolver> = Arc::new(
                BusServiceResolver::new("hub".into(), false, Arc::clone(hub_env.service()))
                    .with_serve_remote_transcript(false),
            );
            let hub_sock = stream_socket_path(&hub_dir);
            let leaf_sock = stream_socket_path(leaf_dir.path());
            let mut hub_srv = StreamServer::start_with_dp(
                &hub_sock,
                None,
                StreamServerConfig {
                    own_host: "hub".into(),
                    bus_dir: hub_dir.clone(),
                    connect: make_connector(hub_dir.clone(), "hub".into()),
                    serve_target: true,
                    resolver: Some(resolver),
                    open_timeout: DEFAULT_STREAM_OPEN_TIMEOUT,
                },
                StreamDpConfig {
                    enabled: true,
                    is_hub: true,
                    dp_port: hub_dp_port,
                    ..Default::default()
                },
            )
            .unwrap();
            let hub_alive_conn = connect_local(&hub_dir, "hub").unwrap();
            let _hub_alive = hub_alive_conn.declare_alive(&subject_alive("hub")).unwrap();

            let mut leaf_srv = StreamServer::start_with_dp(
                &leaf_sock,
                None,
                StreamServerConfig {
                    own_host: "leaf".into(),
                    bus_dir: leaf_dir.path().to_path_buf(),
                    connect: make_connector(leaf_dir.path().to_path_buf(), "leaf".into()),
                    serve_target: false,
                    resolver: None,
                    open_timeout: DEFAULT_STREAM_OPEN_TIMEOUT,
                },
                StreamDpConfig {
                    enabled: true,
                    is_hub: false,
                    dp_port: hub_dp_port,
                    ..Default::default()
                },
            )
            .unwrap();

            let mut watch_sock = UnixStream::connect(&leaf_sock).unwrap();
            watch_sock.write_all(b"{\"op\":\"watch_links\"}\n").unwrap();
            let mut watch_r = BufReader::new(watch_sock);
            let _ = wait_watch_event(
                &mut watch_r,
                |v| v["ev"] == "link" && v["host"] == "hub" && v["up"] == true,
                "hub link up for resolver gate",
            );
            assert!(leaf_srv.status_handle().tracker().wait_host_serves_dp(
                "hub",
                true,
                TEST_TIMEOUT
            ));

            // 2a. `transcript/helper` denied when `OP_TRANSCRIPT` is disabled -> `not_ready`, 0 fallback.
            {
                let mut s = UnixStream::connect(&leaf_sock).unwrap();
                s.set_read_timeout(Some(TEST_TIMEOUT)).unwrap();
                s.write_all(
                    b"{\"op\":\"dial\",\"host\":\"hub\",\"service\":\"transcript/helper\"}\n",
                )
                .unwrap();
                let mut r = BufReader::new(s);
                let rep = read_json_line(&mut r);
                assert_eq!(rep["ok"], false, "{rep}");
                assert_eq!(rep["code"], "not_ready", "{rep}");
            }

            // 2b. `termd/default` denied when `--non-agent-namespaces off` -> `refused`, 0 fallback.
            {
                let mut s = UnixStream::connect(&leaf_sock).unwrap();
                s.set_read_timeout(Some(TEST_TIMEOUT)).unwrap();
                s.write_all(b"{\"op\":\"dial\",\"host\":\"hub\",\"service\":\"termd/default\"}\n")
                    .unwrap();
                let mut r = BufReader::new(s);
                let rep = read_json_line(&mut r);
                assert_eq!(rep["ok"], false, "{rep}");
                assert_eq!(rep["code"], "refused", "{rep}");
            }

            let st = DpIpcClient::status(&dp_socket_path(leaf_dir.path())).unwrap();
            assert_eq!(st.fallback_zenoh_total, 0, "{st:?}");

            drop(watch_r);
            leaf_srv.stop();
            hub_srv.stop();
            drop(_hub_alive);
            hub_alive_conn.close();
            leaf_d.shutdown();
            hub_d.shutdown();
        }
    }

    #[test]
    fn dp_e2e_udp_blocked_bounded_fallback_stats_status_and_event_clear() {
        let Some(busd) = installed_busd() else {
            return;
        };
        let hub_dir = short_tempdir();
        let leaf_dir = short_tempdir();
        let hub_id = init_identity(hub_dir.path(), "hub").unwrap();
        let leaf_id = init_identity(leaf_dir.path(), "leaf").unwrap();
        trust_peer(hub_dir.path(), leaf_id.public_bundle("")).unwrap();

        let hub_d = agent_bus::start_daemon_with_dp(
            DaemonConfig {
                dir: hub_dir.path().to_path_buf(),
                host: "hub".into(),
                leaf_listen: "127.0.0.1:0".into(),
                remote_ops: None,
                busd_path: Some(busd.clone()),
            },
            agent_bus::DaemonDpConfig {
                dp_listen: Some("127.0.0.1:0".into()),
                ..Default::default()
            },
        )
        .unwrap();

        // Bind a silent blackhole UDP socket that never replies (simulating a DROP firewall).
        let _blackhole = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
        let blackhole_port = _blackhole.local_addr().unwrap().port();

        trust_peer(
            leaf_dir.path(),
            hub_id.public_bundle(&format!("tls://{}", hub_d.leaf_addr())),
        )
        .unwrap();
        let leaf_d = agent_bus::start_daemon_with_dp(
            DaemonConfig {
                dir: leaf_dir.path().to_path_buf(),
                host: "leaf".into(),
                leaf_listen: String::new(),
                remote_ops: None,
                busd_path: Some(busd),
            },
            agent_bus::DaemonDpConfig {
                dp_port: Some(blackhole_port),
                dp_connect_timeout_ms: Some(250),
                ..Default::default()
            },
        )
        .unwrap();

        let echo_resolver: Arc<dyn ServiceResolver> = Arc::new(FnResolver(Box::new(|_c, svc| {
            if svc != "echo" {
                return Err(StreamDialError::new(
                    StreamErrorCode::NotFound,
                    format!("unknown service {svc}"),
                ));
            }
            let (bus_end, mut svc_end) = UnixStream::pair().unwrap();
            std::thread::spawn(move || {
                let mut b = [0u8; 4096];
                while let Ok(n) = svc_end.read(&mut b) {
                    if n == 0 || svc_end.write_all(&b[..n]).is_err() {
                        break;
                    }
                }
            });
            Ok(ResolvedService {
                stream: bus_end,
                on_close: None,
            })
        })));

        let hub_sock = stream_socket_path(hub_dir.path());
        let leaf_sock = stream_socket_path(leaf_dir.path());
        let mut hub_srv = StreamServer::start_with_dp(
            &hub_sock,
            None,
            StreamServerConfig {
                own_host: "hub".into(),
                bus_dir: hub_dir.path().to_path_buf(),
                connect: make_connector(hub_dir.path().to_path_buf(), "hub".into()),
                serve_target: true,
                resolver: Some(echo_resolver),
                open_timeout: DEFAULT_STREAM_OPEN_TIMEOUT,
            },
            StreamDpConfig {
                enabled: true,
                is_hub: true,
                dp_port: DEFAULT_DP_PORT,
                ..Default::default()
            },
        )
        .unwrap();
        let hub_alive_conn = connect_local(hub_dir.path(), "hub").unwrap();
        let _hub_alive = hub_alive_conn.declare_alive(&subject_alive("hub")).unwrap();

        let mut leaf_srv = StreamServer::start_with_dp(
            &leaf_sock,
            None,
            StreamServerConfig {
                own_host: "leaf".into(),
                bus_dir: leaf_dir.path().to_path_buf(),
                connect: make_connector(leaf_dir.path().to_path_buf(), "leaf".into()),
                serve_target: false,
                resolver: None,
                open_timeout: DEFAULT_STREAM_OPEN_TIMEOUT,
            },
            StreamDpConfig {
                enabled: true,
                is_hub: false,
                dp_port: blackhole_port,
                ..Default::default()
            },
        )
        .unwrap();

        let mut watch_sock = UnixStream::connect(&leaf_sock).unwrap();
        watch_sock.write_all(b"{\"op\":\"watch_links\"}\n").unwrap();
        let mut watch_r = BufReader::new(watch_sock);
        let _ = wait_watch_event(
            &mut watch_r,
            |v| v["ev"] == "link" && v["host"] == "hub" && v["up"] == true,
            "hub link up before fallback",
        );
        assert!(
            leaf_srv
                .status_handle()
                .tracker()
                .wait_host_serves_dp("hub", true, TEST_TIMEOUT),
            "leaf never observed hub serves/dp"
        );

        // Dial 1: UDP blackhole hits bounded 250ms timeout -> transparent Zenoh fallback (`B3`, `J8`).
        let t0 = std::time::Instant::now();
        {
            let mut s = UnixStream::connect(&leaf_sock).unwrap();
            s.set_read_timeout(Some(TEST_TIMEOUT)).unwrap();
            s.write_all(b"{\"op\":\"dial\",\"host\":\"hub\",\"service\":\"echo\"}\n")
                .unwrap();
            let mut r = BufReader::new(s);
            let rep = read_json_line(&mut r);
            assert_eq!(rep["ok"], true, "fallback dial 1 reply = {rep}");
            let mut s = r.into_inner();
            s.write_all(b"fallback-1").unwrap();
            s.shutdown(Shutdown::Write).unwrap();
            let mut got = Vec::new();
            s.read_to_end(&mut got).unwrap();
            assert_eq!(got, b"fallback-1");
        }
        assert!(
            t0.elapsed() < Duration::from_secs(5),
            "UDP fallback exceeded bounded timeout: {:?}",
            t0.elapsed()
        );

        let st1 = DpIpcClient::status(&dp_socket_path(leaf_dir.path())).unwrap();
        assert_eq!(st1.fallback_zenoh_total, 1, "{st1:?}");
        assert!(
            st1.udp_failed_peers.contains_key("hub"),
            "expected hub in udp_failed_peers: {st1:?}"
        );

        // Dial 2: cached `udp_failed` avoids a second UDP timeout and increments fallback counter.
        {
            let mut s = UnixStream::connect(&leaf_sock).unwrap();
            s.set_read_timeout(Some(TEST_TIMEOUT)).unwrap();
            s.write_all(b"{\"op\":\"dial\",\"host\":\"hub\",\"service\":\"echo\"}\n")
                .unwrap();
            let mut r = BufReader::new(s);
            let rep = read_json_line(&mut r);
            assert_eq!(rep["ok"], true, "fallback dial 2 reply = {rep}");
            let mut s = r.into_inner();
            s.write_all(b"fallback-2").unwrap();
            s.shutdown(Shutdown::Write).unwrap();
            let mut got = Vec::new();
            s.read_to_end(&mut got).unwrap();
            assert_eq!(got, b"fallback-2");
        }

        let st2 = DpIpcClient::status(&dp_socket_path(leaf_dir.path())).unwrap();
        assert_eq!(st2.fallback_zenoh_total, 2, "{st2:?}");
        assert!(st2.udp_failed_peers.contains_key("hub"), "{st2:?}");

        // Verify `agent bus status` (human + `--json`) surfaces fallback count & udp_failed_peers.
        {
            let mut status_env = super::super::testenv::TestEnv::new();
            status_env.change_cfg(|c| c.host = "leaf".into());
            status_env
                .ctx
                .set_termd(Arc::new(super::super::testenv::NoTerm));
            status_env.ctx.set_caller_chain(|| Ok(Vec::new()));
            let leaf_bus_dir = leaf_dir.path().to_path_buf();
            status_env
                .ctx
                .set_bus_connect(move || connect_local(&leaf_bus_dir, "leaf"));
            let leaf_status_conn = connect_local(leaf_dir.path(), "leaf").unwrap();
            let dp_sock_for_status = dp_socket_path(leaf_dir.path());
            let _status_sub = leaf_status_conn
                .serve(&agent_bus::subject_local("leaf", "bus"), move |m| {
                    let dp = DpIpcClient::status(&dp_sock_for_status)
                        .map(crate::cli::bus::BusDataPlaneStatus::from_stats)
                        .unwrap_or_default();
                    let info = crate::cli::bus::BusInfo {
                        host: "leaf".into(),
                        client_url: "unixsock-stream/bus.sock".into(),
                        remote_ops: agent_bus::DEFAULT_REMOTE_OPS
                            .iter()
                            .map(|s| (*s).to_string())
                            .collect(),
                        data_plane: dp,
                        ..Default::default()
                    };
                    let _ = m.respond(serde_json::to_vec(&info).unwrap());
                })
                .unwrap();
            leaf_status_conn.flush().unwrap();

            crate::cli::bus::bus_status(&status_env.ctx, false).unwrap();
            let text_out = status_env.take_out();
            assert!(
                text_out.contains("  data plane: enabled (outbound-only;")
                    && text_out.contains("fallbacks: 2")
                    && text_out.contains("udp_failed: hub ("),
                "human bus status missing fallback/udp_failed:\n{text_out}"
            );

            crate::cli::bus::bus_status(&status_env.ctx, true).unwrap();
            let json_out: serde_json::Value = serde_json::from_str(&status_env.take_out()).unwrap();
            assert_eq!(json_out["data_plane"]["enabled"], serde_json::json!(true));
            assert_eq!(
                json_out["data_plane"]["listening"],
                serde_json::json!(false)
            );
            assert_eq!(
                json_out["data_plane"]["fallback_count"],
                serde_json::json!(2)
            );
            assert!(
                json_out["data_plane"]["udp_failed_peers"]["hub"]
                    .as_str()
                    .is_some_and(|s| !s.is_empty()),
                "json bus status missing udp_failed_peers.hub: {json_out}"
            );
            drop(_status_sub);
            leaf_status_conn.close();
        }

        // Event-driven probe clears `udp_failed_peers` immediately (`J9`, zero timers).
        {
            let mut s = UnixStream::connect(&leaf_sock).unwrap();
            s.set_read_timeout(Some(TEST_TIMEOUT)).unwrap();
            s.write_all(b"{\"op\":\"probe\",\"reason\":\"network\"}\n")
                .unwrap();
            let mut r = BufReader::new(s);
            let rep = read_json_line(&mut r);
            assert_eq!(rep["ok"], true, "probe reply = {rep}");
        }
        let st_cleared = DpIpcClient::status(&dp_socket_path(leaf_dir.path())).unwrap();
        assert!(
            st_cleared.udp_failed_peers.is_empty(),
            "probe must clear udp_failed_peers strictly on event: {st_cleared:?}"
        );

        drop(watch_r);
        leaf_srv.stop();
        hub_srv.stop();
        drop(_hub_alive);
        hub_alive_conn.close();
        leaf_d.shutdown();
        hub_d.shutdown();
    }

    #[test]
    fn dp_e2e_data_sock_adhoc_allow_hosts_split_and_command_log_audit() {
        use agent_bus::dp::{
            DataFrame, ERR_SUPERSEDED, data_socket_path, read_data_frame, recv_one_fd_blocking,
            recv_split_pair_blocking, write_data_frame,
        };

        let Some(busd) = installed_busd() else {
            return;
        };

        let hub_env = super::super::testenv::TestEnv::new();
        hub_env
            .ctx
            .set_termd(Arc::new(super::super::testenv::NoTerm));
        let hub_dir = PathBuf::from(hub_env.ctx.cfg().bus_dir());
        std::fs::create_dir_all(&hub_dir).unwrap();
        let leaf_dir = short_tempdir();

        let hub_id = init_identity(&hub_dir, "hub").unwrap();
        let leaf_id = init_identity(leaf_dir.path(), "leaf").unwrap();
        trust_peer(&hub_dir, leaf_id.public_bundle("")).unwrap();

        // Intentionally EXCLUDE `stream` from `--remote-ops` to prove fleet-wide
        // trust on `data.sock` needs ZERO `--remote-ops` ceremony (`§7.1` decision 5)!
        let ops_no_stream: Vec<String> = agent_bus::DEFAULT_REMOTE_OPS
            .iter()
            .filter(|op| **op != agent_bus::OP_STREAM)
            .map(|s| (*s).to_string())
            .collect();

        let hub_d = agent_bus::start_daemon_with_dp(
            DaemonConfig {
                dir: hub_dir.clone(),
                host: "hub".into(),
                leaf_listen: "127.0.0.1:0".into(),
                remote_ops: Some(ops_no_stream),
                busd_path: Some(busd.clone()),
            },
            agent_bus::DaemonDpConfig {
                dp_listen: Some("127.0.0.1:0".into()),
                ..Default::default()
            },
        )
        .unwrap();
        let hub_dp_port = hub_d
            .dp_addr()
            .parse::<std::net::SocketAddr>()
            .unwrap()
            .port();

        trust_peer(
            leaf_dir.path(),
            hub_id.public_bundle(&format!("tls://{}", hub_d.leaf_addr())),
        )
        .unwrap();
        let leaf_d = agent_bus::start_daemon_with_dp(
            DaemonConfig {
                dir: leaf_dir.path().to_path_buf(),
                host: "leaf".into(),
                leaf_listen: String::new(),
                remote_ops: None,
                busd_path: Some(busd),
            },
            agent_bus::DaemonDpConfig {
                dp_port: Some(hub_dp_port),
                ..Default::default()
            },
        )
        .unwrap();

        let hub_store = Arc::clone(hub_env.ctx.store().unwrap());
        let hub_audit = new_channel_audit_handler(
            Arc::clone(&hub_store),
            "hub".into(),
            "test-build".into(),
            None,
        );
        let hub_stream_sock = stream_socket_path(&hub_dir);
        let mut hub_srv = StreamServer::start_with_dp(
            &hub_stream_sock,
            None,
            StreamServerConfig {
                own_host: "hub".into(),
                bus_dir: hub_dir.clone(),
                connect: make_connector(hub_dir.clone(), "hub".into()),
                serve_target: false,
                resolver: None,
                open_timeout: DEFAULT_STREAM_OPEN_TIMEOUT,
            },
            StreamDpConfig {
                enabled: true,
                is_hub: true,
                dp_port: hub_dp_port,
                channel_audit: Some(hub_audit),
                shared_caps: None,
            },
        )
        .unwrap();

        let hub_data_sock = data_socket_path(&hub_dir);
        let leaf_data_sock = data_socket_path(leaf_dir.path());
        assert!(hub_data_sock.exists(), "hub data.sock must be bound");
        assert!(leaf_data_sock.exists(), "leaf data.sock must be bound");

        let read_line_bytewise = |s: &mut UnixStream| -> serde_json::Value {
            let mut out = Vec::new();
            let mut b = [0u8; 1];
            loop {
                let n = s.read(&mut b).unwrap();
                assert!(n > 0, "EOF before newline");
                if b[0] == b'\n' {
                    break;
                }
                out.push(b[0]);
            }
            serde_json::from_slice(&out).unwrap()
        };

        // 1. Ephemeral `adhoc/tester/echo/v1` listen + open over real `agent-busd` `data.sock`!
        let mut listen_sock = UnixStream::connect(&hub_data_sock).unwrap();
        listen_sock.set_read_timeout(Some(TEST_TIMEOUT)).unwrap();
        listen_sock
            .write_all(
                b"{\"op\":\"listen\",\"capability\":\"adhoc/tester/echo/v1\",\"modes\":[\"reliable_stream\"]}\n",
            )
            .unwrap();
        let ack = read_line_bytewise(&mut listen_sock);
        assert_eq!(ack["ok"], true, "{ack}");

        let srv_echo = std::thread::spawn(move || {
            let mut buf = [0u8; 4096];
            let (_n, mut ch_fd) = recv_one_fd_blocking(&listen_sock, &mut buf).unwrap();
            ch_fd.set_read_timeout(Some(TEST_TIMEOUT)).unwrap();
            let mut data = Vec::new();
            ch_fd.read_to_end(&mut data).unwrap();
            ch_fd.write_all(&data).unwrap();
            let _ = ch_fd.shutdown(Shutdown::Write);
            listen_sock
        });

        let secret_payload = b"SUPER_SECRET_DATA_PAYLOAD_NEVER_IN_COMMAND_LOG";
        {
            let mut cli = UnixStream::connect(&leaf_data_sock).unwrap();
            cli.set_read_timeout(Some(TEST_TIMEOUT)).unwrap();
            cli.write_all(
                b"{\"op\":\"open\",\"host\":\"hub\",\"capability\":\"adhoc/tester/echo/v1\",\"mode\":\"reliable_stream\",\"framing\":\"raw\"}\n",
            )
            .unwrap();
            let rep = read_line_bytewise(&mut cli);
            assert_eq!(rep["ok"], true, "{rep}");
            cli.write_all(secret_payload).unwrap();
            cli.shutdown(Shutdown::Write).unwrap();
            let mut got = Vec::new();
            cli.read_to_end(&mut got).unwrap();
            assert_eq!(got, secret_payload);
        }
        let listen_sock = srv_echo.join().unwrap();

        // 2. Listener FD close immediately unregisters capability -> `not_found`.
        drop(listen_sock);
        {
            let mut cli = UnixStream::connect(&leaf_data_sock).unwrap();
            cli.set_read_timeout(Some(TEST_TIMEOUT)).unwrap();
            cli.write_all(
                b"{\"op\":\"open\",\"host\":\"hub\",\"capability\":\"adhoc/tester/echo/v1\",\"mode\":\"reliable_stream\"}\n",
            )
            .unwrap();
            let rep = read_line_bytewise(&mut cli);
            assert_eq!(rep["ok"], false, "{rep}");
            assert_eq!(rep["code"], "not_found", "{rep}");
        }

        // 3. Optional `allow_hosts` refusal over real `agent-busd`.
        let mut restricted_listen = UnixStream::connect(&hub_data_sock).unwrap();
        restricted_listen
            .set_read_timeout(Some(TEST_TIMEOUT))
            .unwrap();
        restricted_listen
            .write_all(
                b"{\"op\":\"listen\",\"capability\":\"adhoc/tester/allow/v1\",\"allow_hosts\":[\"other-host\"]}\n",
            )
            .unwrap();
        assert_eq!(read_line_bytewise(&mut restricted_listen)["ok"], true);
        {
            let mut cli = UnixStream::connect(&leaf_data_sock).unwrap();
            cli.set_read_timeout(Some(TEST_TIMEOUT)).unwrap();
            cli.write_all(
                b"{\"op\":\"open\",\"host\":\"hub\",\"capability\":\"adhoc/tester/allow/v1\"}\n",
            )
            .unwrap();
            let rep = read_line_bytewise(&mut cli);
            assert_eq!(rep["ok"], false, "{rep}");
            assert_eq!(rep["code"], "refused", "{rep}");
        }
        drop(restricted_listen);

        // 4. Split `(ctrl_fd, data_fd)` end-to-end through real `agent-busd` processes.
        let mut split_listen = UnixStream::connect(&hub_data_sock).unwrap();
        split_listen.set_read_timeout(Some(TEST_TIMEOUT)).unwrap();
        split_listen
            .write_all(
                b"{\"op\":\"listen\",\"capability\":\"stage.video/v1\",\"modes\":[\"latest_wins\"],\"paired_control\":true}\n",
            )
            .unwrap();
        assert_eq!(read_line_bytewise(&mut split_listen)["ok"], true);

        let srv_split = std::thread::spawn(move || {
            let mut buf = [0u8; 4096];
            let (_n, mut ctrl_fd, mut data_fd) =
                recv_split_pair_blocking(&split_listen, &mut buf).unwrap();
            ctrl_fd.set_read_timeout(Some(TEST_TIMEOUT)).unwrap();
            data_fd.set_read_timeout(Some(TEST_TIMEOUT)).unwrap();

            let mut ping = [0u8; 4];
            ctrl_fd.read_exact(&mut ping).unwrap();
            assert_eq!(&ping, b"PING");
            ctrl_fd.write_all(b"PONG").unwrap();

            let mut next_frame = || loop {
                match read_data_frame(&mut data_fd).unwrap() {
                    DataFrame::PathTelemetry(_) => continue,
                    other => return other,
                }
            };
            assert_eq!(next_frame(), DataFrame::StreamNew(b"frame-1".to_vec()));
            ctrl_fd.write_all(b"GOT1").unwrap();
            assert_eq!(
                next_frame(),
                DataFrame::StreamReset {
                    stream_id: agent_bus::dp::RESET_INBOUND,
                    error_code: ERR_SUPERSEDED,
                }
            );
            assert_eq!(next_frame(), DataFrame::StreamNew(b"frame-2".to_vec()));
            drop(ctrl_fd);
            drop(data_fd);
            drop(split_listen);
        });

        {
            let mut cli = UnixStream::connect(&leaf_data_sock).unwrap();
            cli.set_read_timeout(Some(TEST_TIMEOUT)).unwrap();
            cli.write_all(
                b"{\"op\":\"open\",\"host\":\"hub\",\"capability\":\"stage.video/v1\",\"mode\":\"latest_wins\",\"paired_control\":true}\n",
            )
            .unwrap();
            let mut reply_buf = [0u8; 4096];
            let (_n, mut ctrl_fd, mut data_fd) =
                recv_split_pair_blocking(&cli, &mut reply_buf).unwrap();
            ctrl_fd.set_read_timeout(Some(TEST_TIMEOUT)).unwrap();
            ctrl_fd.write_all(b"PING").unwrap();
            let mut pong = [0u8; 4];
            ctrl_fd.read_exact(&mut pong).unwrap();
            assert_eq!(&pong, b"PONG");
            write_data_frame(&mut data_fd, &DataFrame::StreamNew(b"frame-1".to_vec())).unwrap();
            let mut got1 = [0u8; 4];
            ctrl_fd.read_exact(&mut got1).unwrap();
            assert_eq!(&got1, b"GOT1");
            write_data_frame(&mut data_fd, &DataFrame::StreamNew(b"frame-2".to_vec())).unwrap();
            srv_split.join().unwrap();
        }

        // 5. Verify SQLite `command_log` recorded metadata-only open & close rows with ZERO payload leak!
        agent_base::await_::until("data.sock command_log rows", || {
            let rows = hub_store
                .list_commands(&agent_store::CommandFilter::default())
                .unwrap_or_default();
            let saw_open = rows.iter().any(|r| {
                r.args.first().map(String::as_str) == Some("data")
                    && r.args.get(1).map(String::as_str) == Some("open")
                    && r.args.get(2).map(String::as_str) == Some("adhoc/tester/echo/v1")
                    && r.args.iter().any(|a| a == "leaf")
            });
            let saw_close = rows.iter().any(|r| {
                r.args.first().map(String::as_str) == Some("data")
                    && r.args.get(1).map(String::as_str) == Some("close")
                    && r.args.get(2).map(String::as_str) == Some("adhoc/tester/echo/v1")
                    && r.args.iter().any(|a| a == "leaf")
            });
            (format!("rows={}", rows.len()), saw_open && saw_close)
        });
        let rows = hub_store
            .list_commands(&agent_store::CommandFilter::default())
            .unwrap();
        assert!(
            !rows.iter().any(|r| {
                r.args
                    .iter()
                    .any(|a| a.contains("SUPER_SECRET_DATA_PAYLOAD"))
            }),
            "command_log must NEVER contain channel payload bytes: {rows:?}"
        );

        hub_srv.stop();
        leaf_d.shutdown();
        hub_d.shutdown();
    }

    #[test]
    fn dp_e2e_shared_stream_caps_across_zenoh_and_quic() {
        let Some(busd) = installed_busd() else {
            return;
        };
        let hub_dir = short_tempdir();
        let leaf_dir = short_tempdir();
        let hub_id = init_identity(hub_dir.path(), "hub").unwrap();
        let leaf_id = init_identity(leaf_dir.path(), "leaf").unwrap();
        trust_peer(hub_dir.path(), leaf_id.public_bundle("")).unwrap();

        let hub_d = agent_bus::start_daemon_with_dp(
            DaemonConfig {
                dir: hub_dir.path().to_path_buf(),
                host: "hub".into(),
                leaf_listen: "127.0.0.1:0".into(),
                remote_ops: None,
                busd_path: Some(busd.clone()),
            },
            agent_bus::DaemonDpConfig {
                dp_listen: Some("127.0.0.1:0".into()),
                ..Default::default()
            },
        )
        .unwrap();
        let hub_dp_addr = hub_d.dp_addr().to_string();
        let hub_dp_port = hub_dp_addr.parse::<std::net::SocketAddr>().unwrap().port();
        trust_peer(
            leaf_dir.path(),
            hub_id.public_bundle(&format!("tls://{}", hub_d.leaf_addr())),
        )
        .unwrap();
        let leaf_d = agent_bus::start_daemon_with_dp(
            DaemonConfig {
                dir: leaf_dir.path().to_path_buf(),
                host: "leaf".into(),
                leaf_listen: String::new(),
                remote_ops: None,
                busd_path: Some(busd),
            },
            agent_bus::DaemonDpConfig {
                dp_port: Some(hub_dp_port),
                ..Default::default()
            },
        )
        .unwrap();

        // Shared per-caller cap = 2 across BOTH Zenoh (`StreamTarget`) AND QUIC (`dp.sock`) (`I4`).
        let shared_caps = SharedStreamCaps::new(4, 2);
        let hub_res: Arc<dyn ServiceResolver> = Arc::new(FnResolver(Box::new(|_c, _s| {
            let (bus_end, mut svc_end) = UnixStream::pair().unwrap();
            std::thread::spawn(move || {
                let mut b = [0u8; 4096];
                while let Ok(n) = svc_end.read(&mut b) {
                    if n == 0 || svc_end.write_all(&b[..n]).is_err() {
                        break;
                    }
                }
            });
            Ok(ResolvedService {
                stream: bus_end,
                on_close: None,
            })
        })));
        let hub_sock = stream_socket_path(hub_dir.path());
        let leaf_sock = stream_socket_path(leaf_dir.path());
        let mut hub_srv = StreamServer::start_with_dp(
            &hub_sock,
            None,
            StreamServerConfig {
                own_host: "hub".into(),
                bus_dir: hub_dir.path().to_path_buf(),
                connect: make_connector(hub_dir.path().to_path_buf(), "hub".into()),
                serve_target: true,
                resolver: Some(hub_res),
                open_timeout: DEFAULT_STREAM_OPEN_TIMEOUT,
            },
            StreamDpConfig {
                enabled: true,
                is_hub: true,
                dp_port: hub_dp_port,
                shared_caps: Some(Arc::clone(&shared_caps)),
                ..Default::default()
            },
        )
        .unwrap();
        let hub_alive_conn = connect_local(hub_dir.path(), "hub").unwrap();
        let _hub_alive = hub_alive_conn.declare_alive(&subject_alive("hub")).unwrap();

        let mut leaf_srv = StreamServer::start_with_dp(
            &leaf_sock,
            None,
            StreamServerConfig {
                own_host: "leaf".into(),
                bus_dir: leaf_dir.path().to_path_buf(),
                connect: make_connector(leaf_dir.path().to_path_buf(), "leaf".into()),
                serve_target: false,
                resolver: None,
                open_timeout: DEFAULT_STREAM_OPEN_TIMEOUT,
            },
            StreamDpConfig {
                enabled: true,
                is_hub: false,
                dp_port: hub_dp_port,
                ..Default::default()
            },
        )
        .unwrap();

        assert!(
            leaf_srv
                .status_handle()
                .tracker()
                .wait_host_serves_dp("hub", true, TEST_TIMEOUT)
        );
        assert!(
            leaf_srv
                .status_handle()
                .tracker()
                .wait_host_alive("hub", true, TEST_TIMEOUT)
        );

        // 1. Open stream #1 via Zenoh directly (`LinkTracker::open`) -> consumes slot 1/2.
        let z_tracker = Arc::clone(leaf_srv.status_handle().tracker());
        let (z1_app, z1_bridge) = UnixStream::pair().unwrap();
        let z1_opened = z_tracker
            .open("hub", "termd/agents")
            .expect("Zenoh stream #1 must succeed");
        let z1_pump = std::thread::spawn(move || z1_opened.run_pump(z1_bridge, Vec::new()));
        assert_eq!(shared_caps.counts().0, 1);

        // 2. Open stream #2 via QUIC (`dp.sock`) -> consumes slot 2/2.
        let (q1_app, q1_bridge) = UnixStream::pair().unwrap();
        let q1_resp = DpIpcClient::dial(
            &dp_socket_path(leaf_dir.path()),
            &DpDialParams::new("hub", "termd/agents").with_peer_addr(&hub_dp_addr),
            q1_bridge.as_raw_fd(),
        )
        .unwrap();
        assert!(
            matches!(q1_resp, DpIpcResp::Dial { ok: true, .. }),
            "{q1_resp:?}"
        );
        assert_eq!(shared_caps.counts().0, 2);

        // 3. Stream #3 via QUIC MUST be rejected with `too_many` (no fallback).
        let (_q2_app, q2_bridge) = UnixStream::pair().unwrap();
        let q2_resp = DpIpcClient::dial(
            &dp_socket_path(leaf_dir.path()),
            &DpDialParams::new("hub", "termd/agents").with_peer_addr(&hub_dp_addr),
            q2_bridge.as_raw_fd(),
        )
        .unwrap();
        match q2_resp {
            DpIpcResp::Dial {
                ok,
                code,
                fallback_zenoh,
                ..
            } => {
                assert!(!ok);
                assert!(!fallback_zenoh);
                assert_eq!(code, "too_many");
            }
            other => panic!("expected too_many on QUIC #3, got {other:?}"),
        }

        // 4. Stream #3 via Zenoh MUST ALSO be rejected with `too_many`!
        let z2_err = match z_tracker.open("hub", "termd/agents") {
            Ok(_) => panic!("Zenoh #3 must be rejected with too_many"),
            Err(e) => e,
        };
        assert_eq!(z2_err.code, StreamErrorCode::TooMany);

        // 5. Close Zenoh stream #1 -> slot frees -> QUIC stream #3 now succeeds!
        drop(z1_app);
        let _ = z1_pump.join();
        agent_base::await_::until("shared cap drops to 1 after Zenoh close", || {
            let n = shared_caps.counts().0;
            (format!("count={n}"), n == 1)
        });
        let (q3_app, q3_bridge) = UnixStream::pair().unwrap();
        let q3_resp = DpIpcClient::dial(
            &dp_socket_path(leaf_dir.path()),
            &DpDialParams::new("hub", "termd/agents").with_peer_addr(&hub_dp_addr),
            q3_bridge.as_raw_fd(),
        )
        .unwrap();
        assert!(
            matches!(q3_resp, DpIpcResp::Dial { ok: true, .. }),
            "{q3_resp:?}"
        );
        assert_eq!(shared_caps.counts().0, 2);

        // 6. Close both QUIC streams -> shared cap returns cleanly to 0!
        drop(q1_app);
        drop(q3_app);
        agent_base::await_::until("shared cap returns to 0 after QUIC closes", || {
            let n = shared_caps.counts().0;
            (format!("count={n}"), n == 0)
        });

        leaf_srv.stop();
        hub_srv.stop();
        drop(_hub_alive);
        hub_alive_conn.close();
        leaf_d.shutdown();
        hub_d.shutdown();
    }

    #[test]
    fn dp_e2e_startup_failure_preserves_zenoh_control_plane_and_reports_error() {
        let Some(busd) = installed_busd() else {
            return;
        };
        let hub_dir = short_tempdir();
        let _hub_id = init_identity(hub_dir.path(), "hub").unwrap();

        // Hold a UDP port so `agent-busd`'s QUIC listener bind fails (`I2`).
        let blocker = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
        let blocked_addr = blocker.local_addr().unwrap().to_string();

        let hub_d = agent_bus::start_daemon_with_dp(
            DaemonConfig {
                dir: hub_dir.path().to_path_buf(),
                host: "hub".into(),
                leaf_listen: "127.0.0.1:0".into(),
                remote_ops: None,
                busd_path: Some(busd),
            },
            agent_bus::DaemonDpConfig {
                dp_listen: Some(blocked_addr),
                ..Default::default()
            },
        )
        .expect("DP startup failure must NOT prevent agent-busd from starting Zenoh control plane");

        assert!(
            hub_d.dp_addr().is_empty(),
            "dp_addr must be empty on DP bind failure"
        );
        assert!(
            !hub_d.dp_error().is_empty(),
            "dp_error must record the DP startup failure for `agent bus status`"
        );

        // Zenoh control plane works cleanly even with DP down.
        let conn = connect_local(hub_dir.path(), "hub").expect("Zenoh control plane must work");
        let _alive = conn.declare_alive(&subject_alive("hub")).unwrap();
        conn.flush_timeout(TEST_TIMEOUT).unwrap();

        // Verify `agent bus status` formatting reports `failed (...)`.
        let status = super::super::bus::BusDataPlaneStatus {
            error: hub_d.dp_error().to_string(),
            ..Default::default()
        };
        let rendered = super::super::bus::format_data_plane_status(&status);
        assert!(
            rendered.starts_with("failed ("),
            "unexpected status format: {rendered}"
        );

        drop(_alive);
        conn.close();
        hub_d.shutdown();
        drop(blocker);
    }
}
