//! Data Plane (`rmux-dp/1`) wiring for `StreamServer`: reverse-IPC bridges on
//! `<bus_dir>/dp.sock`, `OP_DP_NUDGE` handling, channel audit logging, and
//! peer Data Plane address resolution.

use std::os::fd::{AsRawFd, OwnedFd};
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread::JoinHandle;

use agent_bus::dp::{
    DEFAULT_DP_PORT, DpAuditHandlerFn, DpIpcAuditEvent, DpIpcClient, dp_socket_path, peer_dp_addr,
};
use agent_bus::{
    AliveToken, CappedServiceResolver, Conn, Context, DpNudgeRequest, LinkTracker, RpcClient,
    ServiceResolver, SharedStreamCaps, serves_dp_key,
};
use agent_store::{CommandRecord, Store, Time};

use super::super::bus_sock::wake_fd;
use super::super::signals::nonblocking_pipe;
use super::server::StreamServerConfig;

/// Data Plane (`rmux-dp/1`) wiring options for [`super::StreamServer`].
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

/// Resolves the target UDP address for a QUIC Data Plane dial to `canonical`.
///
/// - On a hub: returns `Some(None)` so `dp.sock` triggers event-driven
///   `OP_DP_NUDGE` wakeup to the leaf.
/// - On a leaf: returns `Some(Some(addr))` when `canonical` is a trusted hub
///   peer with a bundle URL; returns `None` for leaf <-> leaf pairs (staying on
///   Zenoh, `J2`/`J4`).
pub(super) fn resolve_dp_dial_addr(
    bus_dir: &Path,
    canonical: &str,
    dp_cfg: &StreamDpConfig,
) -> Option<Option<String>> {
    if dp_cfg.is_hub {
        return Some(None);
    }
    let port = if dp_cfg.dp_port > 0 {
        dp_cfg.dp_port
    } else {
        DEFAULT_DP_PORT
    };
    agent_bus::load_peers(bus_dir)
        .ok()
        .and_then(|peers| {
            peers
                .into_iter()
                .find(|p| p.host.eq_ignore_ascii_case(canonical) && !p.url.is_empty())
        })
        .and_then(|p| peer_dp_addr(&p.url, port).ok())
        .map(Some)
}

/// Owns a reverse-IPC worker thread paired with its wake pipe so [`DpBridge`]
/// can wake all workers concurrently before joining them.
struct DpWorker {
    wake_wr: Option<OwnedFd>,
    thread: Option<JoinHandle<()>>,
}

impl DpWorker {
    fn spawn(
        thread_name: &str,
        pipe_label: &str,
        thread_label: &str,
        run: impl FnOnce(OwnedFd) + Send + 'static,
    ) -> Option<Self> {
        let (wake_rd, wake_wr) = match nonblocking_pipe() {
            Ok(pair) => pair,
            Err(e) => {
                eprintln!("agent bus: {pipe_label} pipe failed: {e}");
                return None;
            }
        };
        match std::thread::Builder::new()
            .name(thread_name.into())
            .spawn(move || {
                run(wake_rd);
            }) {
            Ok(thread) => Some(Self {
                wake_wr: Some(wake_wr),
                thread: Some(thread),
            }),
            Err(e) => {
                eprintln!("agent bus: {thread_label} thread failed: {e}");
                None
            }
        }
    }

    fn wake(&mut self) {
        if let Some(wr) = self.wake_wr.take() {
            wake_fd(wr.as_raw_fd());
        }
    }

    fn join(&mut self) {
        if let Some(t) = self.thread.take() {
            let _ = t.join();
        }
    }
}

/// Active `<bus_dir>/dp.sock` reverse-IPC bridges (`RegisterTargetResolver`,
/// `RegisterNudgeHandler`, `LinkTracker` peer-up notifier, and `serves/dp`
/// liveliness token) tied to one live bus session.
pub(super) struct DpBridge {
    active_flag: Arc<AtomicBool>,
    serves_dp_token: Option<AliveToken>,
    stop: Arc<AtomicBool>,
    resolver_worker: Option<DpWorker>,
    nudge_worker: Option<DpWorker>,
    audit_worker: Option<DpWorker>,
    link_up_tx: Option<std::sync::mpsc::SyncSender<String>>,
    link_up_thread: Option<JoinHandle<()>>,
    tracker: Arc<LinkTracker>,
}

impl DpBridge {
    pub(super) fn start(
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
        let mut resolver_worker = if cfg.serve_target
            && let Some(resolver) = &cfg.resolver
        {
            match DpIpcClient::connect_target_resolver(&dp_sock) {
                Ok(sock) => {
                    let res_cl: Arc<dyn ServiceResolver> = Arc::new(CappedServiceResolver::new(
                        Arc::clone(resolver),
                        Arc::clone(shared_caps),
                    ));
                    let stop_cl = Arc::clone(&stop);
                    let worker = DpWorker::spawn(
                        "bus-dp-resolver",
                        "dp target resolver",
                        "dp target resolver",
                        move |wake_rd| {
                            let _ = DpIpcClient::run_target_resolver_loop_with_wake(
                                sock,
                                res_cl,
                                stop_cl,
                                wake_rd.as_raw_fd(),
                            );
                            drop(wake_rd);
                        },
                    )?;
                    Some(worker)
                }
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
            None
        };

        // 2. On hub, register hub -> leaf nudge handler synchronously BEFORE
        //    advertising `serves/dp` (`I6`).
        let nudge_worker = if dp_cfg.is_hub {
            let started = match DpIpcClient::connect_nudge_handler(&dp_sock) {
                Ok(sock) => {
                    let stop_cl = Arc::clone(&stop);
                    let conn_cl = op_conn.clone();
                    let ctx_cl = stop_ctx.clone();
                    let timeout = cfg.open_timeout;
                    let handler: agent_bus::dp::DpNudgeHandlerFn =
                        Arc::new(move |leaf_host, dp_port| {
                            RpcClient::new(conn_cl.clone(), timeout)
                                .dp_nudge(&ctx_cl, leaf_host, dp_port)
                        });
                    DpWorker::spawn(
                        "bus-dp-nudge-srv",
                        "dp nudge",
                        "dp nudge handler",
                        move |wake_rd| {
                            let _ = DpIpcClient::run_nudge_handler_loop_with_wake(
                                sock,
                                handler,
                                stop_cl,
                                wake_rd.as_raw_fd(),
                            );
                            drop(wake_rd);
                        },
                    )
                }
                Err(e) => {
                    tracing::debug!(error = %e, "dp.sock nudge handler connect skipped");
                    None
                }
            };
            match started {
                Some(worker) => Some(worker),
                None => {
                    stop.store(true, Ordering::SeqCst);
                    if let Some(ref mut w) = resolver_worker {
                        w.wake();
                        w.join();
                    }
                    return None;
                }
            }
        } else {
            None
        };

        // 2b. Connect metadata-only `data.sock` channel audit handler (independent
        //     of `serve_target`, since `data.sock` uses fleet-wide trust).
        let audit_worker = if let Some(audit_fn) = &dp_cfg.channel_audit {
            match DpIpcClient::connect_audit_handler(&dp_sock) {
                Ok(sock) => {
                    let cb = Arc::clone(audit_fn);
                    let stop_cl = Arc::clone(&stop);
                    DpWorker::spawn(
                        "bus-dp-audit",
                        "dp audit",
                        "dp audit handler",
                        move |wake_rd| {
                            let _ = DpIpcClient::run_audit_handler_loop_with_wake(
                                sock,
                                cb,
                                stop_cl,
                                wake_rd.as_raw_fd(),
                            );
                            drop(wake_rd);
                        },
                    )
                }
                Err(e) => {
                    tracing::debug!(error = %e, "dp.sock audit handler connect skipped");
                    None
                }
            }
        } else {
            None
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
            resolver_worker,
            nudge_worker,
            audit_worker,
            link_up_tx: Some(link_up_tx),
            link_up_thread,
            tracker: Arc::clone(tracker),
        })
    }

    pub(super) fn stop(mut self) {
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
        // Wake all reverse-IPC workers before joining so they exit concurrently.
        if let Some(ref mut w) = self.resolver_worker {
            w.wake();
        }
        if let Some(ref mut w) = self.nudge_worker {
            w.wake();
        }
        if let Some(ref mut w) = self.audit_worker {
            w.wake();
        }
        if let Some(ref mut w) = self.resolver_worker {
            w.join();
        }
        if let Some(ref mut w) = self.nudge_worker {
            w.join();
        }
        if let Some(ref mut w) = self.audit_worker {
            w.join();
        }
    }
}
