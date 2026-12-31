//! Subsystem configuration, watcher startup helpers, and [`BusInfoBuilder`]
//! used by [`super::serve::serve_bus_with_log`].

use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use crate::cli::bus_control;
use crate::cli::bus_gone;
use crate::cli::bus_identity::{
    BusSettings, parse_dp_gso_value, parse_non_agent_namespaces_value, parse_task_store_value,
};
use crate::cli::bus_installs;
use crate::cli::bus_reconcile;
use crate::cli::bus_stream;
use crate::cli::root::{self, Ctx};
use crate::cli::store_watch;

use super::serve::BusRunArgs;
use super::start::check_bus_dir_socket_paths;
use super::status::{BusDataPlaneStatus, BusInfo, remote_ops_serves_stream};

/// Parsed, validated startup settings derived from [`BusRunArgs`] and host
/// configuration for a single `serve_bus_with_log` run.
pub(super) struct ServeConfig {
    pub(super) host: String,
    pub(super) bus_dir: PathBuf,
    pub(super) data_dir: PathBuf,
    pub(super) task_store_setting: Option<bool>,
    pub(super) non_agent_namespaces_setting: Option<bool>,
    pub(super) serve_non_agent_namespaces: bool,
    pub(super) serve_tasks: bool,
    pub(super) practice_source_configured: bool,
    pub(super) practice_config_corrupt: bool,
    pub(super) practice_allowed: bool,
    pub(super) serve_practice: bool,
    pub(super) serves_stream: bool,
    pub(super) stream_path: PathBuf,
    pub(super) control_path: PathBuf,
    pub(super) effective_dp_port: u16,
    pub(super) dp_port_setting: Option<u16>,
    pub(super) dp_gso_setting: String,
    pub(super) dp_is_hub: bool,
    pub(super) dp_enabled: bool,
    pub(super) daemon_dp: agent_bus::DaemonDpConfig,
}

impl ServeConfig {
    pub(super) fn from_args(ctx: &Ctx, args: &BusRunArgs) -> anyhow::Result<Self> {
        let cfg = ctx.cfg();
        let host = cfg.host.clone();
        let task_store_setting = if args.task_store.is_empty() {
            None
        } else {
            Some(parse_task_store_value(&args.task_store)?)
        };
        let non_agent_namespaces_setting = if args.non_agent_namespaces.is_empty() {
            None
        } else {
            Some(parse_non_agent_namespaces_value(
                &args.non_agent_namespaces,
            )?)
        };
        let serve_non_agent_namespaces = non_agent_namespaces_setting.unwrap_or(true);
        let task_store_wanted = task_store_setting.unwrap_or(!args.listen.is_empty());
        // Single gate for the task store role: both the `tasks` RPC queryable and
        // the `rmux/<host>/serves/tasks` liveliness token are declared together iff
        // the role is enabled and `tasks` is in `--remote-ops`. Without it, callers
        // get NoRespondersError instead of an application error reply.
        let serve_tasks =
            task_store_wanted && agent_bus::remote_ops_allows(&args.remote_ops, agent_bus::OP_TASKS);
        let data_dir = PathBuf::from(agent_base::gostd::filepath::dir(&cfg.database_path));
        // The `practice` queryable is declared whenever `practice` is in
        // `--remote-ops`: every host answers `status` (the handler refuses
        // snapshot reads on a host without a source). The store role's
        // `rmux/<host>/serves/practice` token, which discovery, pull and auto-sync
        // follow, is held iff this host also has a configured local practice
        // source. Fail closed on a corrupt `practice/config.json`: no token, no
        // watcher (status answers with the config error).
        let (practice_source_configured, practice_config_corrupt) =
            match agent_practice::snapshot::load_host_config(&data_dir) {
                Ok(c) => (!c.source.trim().is_empty(), false),
                Err(e) => {
                    let _ = writeln!(
                        ctx.err(),
                        "warning: unreadable practice/config.json (disabling practice serve and watcher): {e:#}"
                    );
                    (false, true)
                }
            };
        let practice_allowed = agent_bus::remote_ops_allows(&args.remote_ops, agent_bus::OP_PRACTICE);
        let serve_practice = practice_source_configured && practice_allowed;
        let bus_dir = PathBuf::from(cfg.bus_dir());
        // Check all bus Unix socket path lengths up front (`bus.sock`,
        // `stream.sock`, `control.sock`) so an overlong data dir fails immediately
        // with a clear error instead of Zenoh's bare SUN_LEN (frictions #80, #101).
        let (stream_path, control_path) = check_bus_dir_socket_paths(&bus_dir)?;
        let effective_dp_port = if args.dp_port > 0 {
            args.dp_port
        } else {
            agent_bus::dp::DEFAULT_DP_PORT
        };
        let dp_port_setting =
            (effective_dp_port != agent_bus::dp::DEFAULT_DP_PORT).then_some(effective_dp_port);
        let dp_gso_setting = if args.dp_gso.is_empty() || args.dp_gso == "auto" {
            String::new()
        } else {
            parse_dp_gso_value(&args.dp_gso)?
        };
        let dp_is_hub = !args.dp_disabled && !args.dp_listen.is_empty();
        let dp_enabled = !args.dp_disabled && (dp_is_hub || args.listen.is_empty());
        let daemon_dp = agent_bus::DaemonDpConfig {
            dp_listen: (!args.dp_listen.is_empty()).then(|| args.dp_listen.clone()),
            dp_port: dp_port_setting,
            dp_edge: args.dp_edge,
            dp_gso: (!dp_gso_setting.is_empty()).then(|| dp_gso_setting.clone()),
            dp_disabled: args.dp_disabled,
            ..Default::default()
        };
        let serves_stream = remote_ops_serves_stream(&args.remote_ops);
        Ok(Self {
            host,
            bus_dir,
            data_dir,
            task_store_setting,
            non_agent_namespaces_setting,
            serve_non_agent_namespaces,
            serve_tasks,
            practice_source_configured,
            practice_config_corrupt,
            practice_allowed,
            serve_practice,
            serves_stream,
            stream_path,
            control_path,
            effective_dp_port,
            dp_port_setting,
            dp_gso_setting,
            dp_is_hub,
            dp_enabled,
            daemon_dp,
        })
    }

    pub(super) fn active_bus_settings(&self, args: &BusRunArgs) -> BusSettings {
        BusSettings {
            listen: args.listen.clone(),
            remote_ops: args.remote_ops.clone(),
            task_store: self.task_store_setting,
            non_agent_namespaces: self.non_agent_namespaces_setting,
            dp_listen: args.dp_listen.clone(),
            dp_port: self.dp_port_setting,
            dp_edge: args.dp_edge,
            dp_gso: self.dp_gso_setting.clone(),
            dp_disabled: args.dp_disabled,
        }
    }
}

pub(super) fn start_store_backstop(
    db_path: &Path,
) -> (
    Option<agent_bus::StoreBackstop>,
    Option<store_watch::StoreFileWatcher>,
    store_watch::StoreBackstopStatus,
) {
    match agent_store::StoreSeqReader::open(db_path) {
        Ok(seq_reader) => {
            let seq_reader = Arc::new(seq_reader);
            let (backstop, store_wake) = agent_bus::StoreBackstop::new(Arc::new(move || {
                store_watch::read_bus_snapshot(&seq_reader)
            }));
            match store_watch::StoreFileWatcher::start(db_path, store_wake) {
                Ok(watcher) => {
                    let status = watcher.status_handle();
                    let status_hook = status.clone();
                    let retry_hook = watcher.retry_barrier_handle();
                    let backstop = backstop
                        .with_state_hook(Arc::new(move |st| {
                            status_hook.set_reader_state(st);
                        }))
                        .with_retry_barrier(retry_hook);
                    (Some(backstop), Some(watcher), status)
                }
                Err(e) => {
                    let reason = format!("{e:#}");
                    eprintln!("agent bus: store backstop watcher not started: {reason}");
                    (None, None, store_watch::StoreBackstopStatus::stopped(reason))
                }
            }
        }
        Err(e) => {
            let reason = format!("{e:#}");
            eprintln!("agent bus: store backstop seq reader not started: {reason}");
            (None, None, store_watch::StoreBackstopStatus::stopped(reason))
        }
    }
}

pub(super) fn start_stream_server(
    ctx: &Ctx,
    scfg: &ServeConfig,
    nc: &agent_bus::Conn,
    args: &BusRunArgs,
) -> anyhow::Result<(Option<bus_stream::StreamServer>, String)> {
    // Serve the generic credit-windowed bus byte stream on `<data dir>/bus/stream.sock`
    // alongside the bus, stopping cleanly when `serve_bus` stops.
    let stream_lock = bus_stream::stream_lock_path(&scfg.bus_dir);
    let stream_svc = Arc::clone(ctx.service()?);
    let serve_remote_transcript =
        agent_bus::remote_ops_allows(&args.remote_ops, agent_bus::OP_TRANSCRIPT);
    let stream_resolver: Arc<dyn agent_bus::ServiceResolver> = Arc::new(
        bus_stream::BusServiceResolver::new(
            scfg.host.clone(),
            scfg.serve_non_agent_namespaces,
            Arc::clone(&stream_svc),
        )
        .with_ctx_share(ctx.share()?)
        .with_serve_remote_transcript(serve_remote_transcript)
        .with_bus(nc.clone())
        .with_on_history(Arc::new(move || {
            stream_svc.publish_changed(agent_bus::CHANGED_HISTORY);
        })),
    );
    let stream_cfg = bus_stream::StreamServerConfig {
        own_host: scfg.host.clone(),
        bus_dir: scfg.bus_dir.clone(),
        connect: ctx.bus_connector(),
        serve_target: scfg.serves_stream,
        resolver: Some(stream_resolver),
        open_timeout: bus_stream::DEFAULT_STREAM_OPEN_TIMEOUT,
    };
    let channel_audit = {
        let audit_svc = Arc::clone(ctx.service()?);
        let audit_store = Arc::clone(audit_svc.storage());
        let audit_host = scfg.host.clone();
        let audit_build = audit_svc.build_id().to_string();
        bus_stream::new_channel_audit_handler(
            audit_store,
            audit_host,
            audit_build,
            Some(Arc::new(move || {
                audit_svc.publish_changed(agent_bus::CHANGED_HISTORY);
            })),
        )
    };
    let stream_dp_cfg = bus_stream::StreamDpConfig {
        enabled: scfg.dp_enabled,
        is_hub: scfg.dp_is_hub,
        dp_port: scfg.effective_dp_port,
        channel_audit: Some(channel_audit),
        shared_caps: None,
    };
    let stream_server = match bus_stream::StreamServer::start_with_dp(
        &scfg.stream_path,
        Some(&stream_lock),
        stream_cfg,
        stream_dp_cfg,
    ) {
        Ok(s) => Some(s),
        Err(e) => {
            eprintln!(
                "agent bus: stream server not started on {}: {e:#}",
                scfg.stream_path.display()
            );
            None
        }
    };
    let stream_socket_str = scfg.stream_path.to_string_lossy().into_owned();
    Ok((stream_server, stream_socket_str))
}

/// Borrowed handles needed to configure and launch the local `control.sock` server.
pub(super) struct ControlServerInputs<'a> {
    pub(super) scfg: &'a ServeConfig,
    pub(super) d: &'a agent_bus::Daemon,
    pub(super) nc: &'a agent_bus::Conn,
    pub(super) rpc: &'a Arc<agent_bus::RpcServer>,
    pub(super) host_ver: &'a Arc<agent_bus::HostVersionState>,
    pub(super) version_funnel: &'a agent_bus::HostVersionFunnel,
    pub(super) stream_socket_str: &'a str,
}

pub(super) fn start_control_server(
    ctx: &Ctx,
    inputs: ControlServerInputs<'_>,
) -> anyhow::Result<(Option<bus_control::ControlServer>, String)> {
    // Serve local multiplexed fleet control (`control.sock`) alongside
    // `stream.sock`, dispatching local RPCs in-process through `rpc`, pushing
    // post-bump own-host events from `version_funnel.fanout()`, and
    // auto-clearing client focus on EOF.
    let scfg = inputs.scfg;
    let control_lock = bus_control::control_lock_path(&scfg.bus_dir);
    let control_cfg = bus_control::ControlServerConfig {
        own_host: scfg.host.clone(),
        bus_dir: scfg.bus_dir.clone(),
        default_termd_namespace: ctx.cfg().termd_namespace.clone(),
        stream_socket: inputs.stream_socket_str.to_string(),
        data_socket: (scfg.dp_enabled && inputs.d.dp_error().is_empty())
            .then(|| agent_bus::dp::data_socket_path(&scfg.bus_dir)),
        nc: inputs.nc.clone(),
        rpc: Arc::clone(inputs.rpc),
        host_ver: Arc::clone(inputs.host_ver),
        funnel_fanout: inputs.version_funnel.fanout(),
        store: Arc::clone(ctx.store()?),
        service: Some(Arc::clone(ctx.service()?)),
        ctx_share: Some(ctx.share()?),
        serves_tasks: scfg.serve_tasks,
        max_event_out_bytes: bus_control::DEFAULT_MAX_CONTROL_EVENT_OUT_BYTES,
        #[cfg(test)]
        sock_sndbuf: None,
    };
    let control_server = match bus_control::ControlServer::start_with_lock(
        &scfg.control_path,
        Some(&control_lock),
        control_cfg,
    ) {
        Ok(s) => Some(s),
        Err(e) => {
            eprintln!(
                "agent bus: control server not started on {}: {e:#}",
                scfg.control_path.display()
            );
            None
        }
    };
    let control_socket_str = scfg.control_path.to_string_lossy().into_owned();
    Ok((control_server, control_socket_str))
}

pub(super) fn start_gone_watchers(
    ctx: &Ctx,
    nc: &agent_bus::Conn,
    host: &str,
) -> anyhow::Result<(bus_gone::GoneWatchers, Vec<agent_bus::CallbackSubscription>)> {
    // Agents whose terminal closes are recorded gone, one watcher per active
    // termd namespace. Followed from now for namespaces already running, and on
    // the first lifecycle or status event naming any namespace not yet followed
    // (a spawn starts a namespace): events, never an interval.
    let gone = bus_gone::GoneWatchers::new(
        &ctx.cfg().termd_namespace,
        Arc::clone(ctx.service()?),
        bus_gone::stderr_log(),
    );
    gone.ensure_all();
    let mut gone_triggers = Vec::new();
    {
        // A spawn may have started a termd (or a newer one): dial even one found too old.
        // A removal prunes any non-default namespace watcher that no longer has stored
        // agents, without starting a watcher on the removed agent's namespace.
        let gone = gone.clone();
        gone_triggers.push(nc.subscribe_callback(
            &agent_bus::subject_lifecycle(host, "*"),
            move |m| match agent_bus::decode_agent_change(&m) {
                Ok(ev) => gone.handle_agent_change(&ev),
                Err(_) => gone.ensure_all(),
            },
        )?);
    }
    {
        let gone = gone.clone();
        gone_triggers.push(nc.subscribe_callback(
            &agent_bus::subject_all_status(host),
            move |m| match agent_bus::decode_status_event(&m) {
                Ok(ev) => gone.ensure_agent(&ev.agent),
                Err(_) => gone.ensure_all(),
            },
        )?);
    }
    Ok((gone, gone_triggers))
}

pub(super) fn start_config_watcher(
    ctx: &Ctx,
    scfg: &ServeConfig,
    nc: &agent_bus::Conn,
    invalidate_manage: &Arc<dyn Fn() + Send + Sync>,
) -> anyhow::Result<(
    Option<store_watch::ConfigFileWatcher>,
    store_watch::ConfigWatcherStatus,
)> {
    // Event-driven config file watcher: reloads `<data dir>/config.json` live
    // into the running bus without timers or polling. Disabled when the bus was
    // started with `--backend-config`, so data-dir edits cannot overwrite the
    // explicit file's settings.
    if !ctx.globals.backend_config.is_empty() {
        return Ok((
            None,
            store_watch::ConfigWatcherStatus::disabled("--backend-config"),
        ));
    }
    let status = store_watch::ConfigWatcherStatus::new_running();
    let data_dir_cfg = scfg.data_dir.to_string_lossy().into_owned();
    let svc_cfg = Arc::clone(ctx.service()?);
    let invalidate_cfg = Arc::clone(invalidate_manage);
    let status_cb = status.clone();
    let log_cb = bus_gone::stderr_log();
    let initial_file_cfg = agent_base::config::load_from_data_dir_with_meta(&data_dir_cfg)
        .map(|l| l.config)
        .unwrap_or_else(|_| svc_cfg.config().clone());
    let reload_state = Arc::new(Mutex::new(store_watch::BusConfigReloadState::new(
        initial_file_cfg,
        ctx.changed("quiet").then_some(ctx.globals.quiet),
    )));
    let reload_state_cb = Arc::clone(&reload_state);
    let svc_post = Arc::clone(&svc_cfg);
    let data_dir_post = data_dir_cfg.clone();
    let inv_post = Arc::clone(&invalidate_cfg);
    let status_post = status.clone();
    let log_post = bus_gone::stderr_log();
    // Publish `changed{roster}` onto `nc` when `spawn.*` defaults change so
    // it flows through `HostVersionFunnel` (bumping `host_ver`, invalidating
    // manage cache, and pushing a stamped event to `control.sock` subscribers
    // and remote peers).
    let nc_spawn_cb = nc.clone();
    let host_spawn_cb = scfg.host.clone();
    let nc_spawn_post = nc.clone();
    let host_spawn_post = scfg.host.clone();
    match store_watch::ConfigFileWatcher::start(
        &scfg.data_dir,
        status.clone(),
        Arc::new(move || {
            store_watch::reload_bus_config(
                &data_dir_cfg,
                &svc_cfg,
                &reload_state_cb,
                invalidate_cfg.as_ref(),
                Some(&|| {
                    root::publish_changed_on(
                        &nc_spawn_cb,
                        &host_spawn_cb,
                        agent_bus::CHANGED_ROSTER,
                        "config",
                    );
                }),
                &status_cb,
                log_cb.as_ref(),
            );
        }),
    ) {
        Ok(w) => {
            // Reload once right after arming the OS watch to catch any edit
            // that landed between `Ctx::setup` and watcher startup.
            store_watch::reload_bus_config(
                &data_dir_post,
                &svc_post,
                &reload_state,
                inv_post.as_ref(),
                Some(&|| {
                    root::publish_changed_on(
                        &nc_spawn_post,
                        &host_spawn_post,
                        agent_bus::CHANGED_ROSTER,
                        "config",
                    );
                }),
                &status_post,
                log_post.as_ref(),
            );
            Ok((Some(w), status))
        }
        Err(e) => {
            let reason = format!("{e:#}");
            eprintln!(
                "agent bus: config watcher not started for {}: {reason}",
                scfg.data_dir.display()
            );
            Ok((None, store_watch::ConfigWatcherStatus::stopped(reason)))
        }
    }
}

/// Owned snapshotter moved into the `rmux/<host>/local/bus` queryable handler
/// to assemble live [`BusInfo`] replies on demand.
pub(super) struct BusInfoBuilder<F, S, C> {
    pub(super) d: Arc<agent_bus::Daemon>,
    pub(super) conn: agent_bus::Conn,
    pub(super) last_trusted: std::sync::Mutex<agent_bus::TrustedPeersResponse>,
    pub(super) host: String,
    pub(super) remote_ops: Vec<String>,
    pub(super) remote_ops_mode: String,
    pub(super) listen: String,
    pub(super) serve_tasks: bool,
    pub(super) task_store_setting: Option<bool>,
    pub(super) serve_non_agent_namespaces: bool,
    pub(super) non_agent_namespaces_setting: Option<bool>,
    pub(super) host_ver: Arc<agent_bus::HostVersionState>,
    pub(super) version_funnel_label: F,
    pub(super) store_backstop_status: store_watch::StoreBackstopStatus,
    pub(super) config_watcher_status: store_watch::ConfigWatcherStatus,
    pub(super) installs: Option<Arc<bus_installs::InstallWatcher>>,
    pub(super) install_watcher_err: Option<String>,
    pub(super) reconciler: Option<Arc<bus_reconcile::HubReconciler>>,
    pub(super) reconciler_err: Option<String>,
    pub(super) stream_status: S,
    pub(super) stream_socket: String,
    pub(super) control_status: C,
    pub(super) control_socket: String,
    pub(super) dp_enabled: bool,
    pub(super) dp_sock: PathBuf,
    pub(super) dp_startup_err: String,
    pub(super) dp_listen: String,
    pub(super) dp_port_setting: Option<u16>,
    pub(super) dp_edge: bool,
    pub(super) dp_gso: String,
    pub(super) dp_disabled: bool,
}

impl<F, S, C> BusInfoBuilder<F, S, C>
where
    F: Fn() -> String,
    S: Fn() -> (bool, agent_bus::StreamCounts),
    C: Fn() -> (bool, String),
{
    pub(super) fn build(&self) -> BusInfo {
        let (bus_instance, current_host_ver) = self.host_ver.snapshot();
        let version_funnel_status = (self.version_funnel_label)();
        let store_backstop_status = self.store_backstop_status.label();
        let config_watcher_status = self.config_watcher_status.label();
        let install_watcher_status = match (&self.installs, &self.install_watcher_err) {
            (Some(w), _) => w.status_label(),
            (None, Some(err)) => format!("stopped: {err}"),
            (None, None) => String::new(),
        };
        let reconciler_status = match (&self.reconciler, &self.reconciler_err) {
            (Some(r), _) => r.status_label(),
            (None, Some(err)) => format!("stopped: {err}"),
            (None, None) => String::new(),
        };
        let (stream_serving, stream_counts) = (self.stream_status)();
        let (control_serving, control_status) = (self.control_status)();
        let data_plane = if self.dp_enabled {
            match agent_bus::dp::DpIpcClient::status(&self.dp_sock) {
                Ok(stats) => BusDataPlaneStatus::from_stats(stats),
                Err(e) => BusDataPlaneStatus {
                    error: if !self.dp_startup_err.is_empty() {
                        self.dp_startup_err.clone()
                    } else {
                        format!("dp.sock unreachable: {e:#}")
                    },
                    ..BusDataPlaneStatus::default()
                },
            }
        } else {
            BusDataPlaneStatus::default()
        };
        let peers = match self.conn.trusted_peers(std::time::Duration::from_secs(2)) {
            Ok(live) => {
                *self.last_trusted.lock().unwrap_or_else(|e| e.into_inner()) = live.clone();
                live
            }
            Err(agent_bus::TrustedPeersError::Unanswered) => {
                // Older agent-busd predating live trust reload / local/trusted:
                // its live applied peers remain the startup snapshot.
                self.last_trusted
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .clone()
            }
            Err(err) => {
                eprintln!(
                    "agent bus: failed to query live trusted peers from agent-busd: {err:#}"
                );
                self.last_trusted
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .clone()
            }
        };
        BusInfo {
            host: self.host.clone(),
            bus_instance,
            host_ver: current_host_ver,
            client_url: self.d.client_url().to_string(),
            leaf_addr: self.d.leaf_addr().to_string(),
            linked_peers: self.d.linked_peers() as i64,
            trusted: peers.trusted,
            one_way: peers.one_way,
            remote_ops: self.remote_ops.clone(),
            remote_ops_mode: self.remote_ops_mode.clone(),
            listen: self.listen.clone(),
            task_store: self.serve_tasks,
            task_store_setting: self.task_store_setting,
            non_agent_namespaces: self.serve_non_agent_namespaces,
            non_agent_namespaces_setting: self.non_agent_namespaces_setting,
            dp_listen: self.dp_listen.clone(),
            dp_port_setting: self.dp_port_setting,
            dp_edge: self.dp_edge,
            dp_gso: self.dp_gso.clone(),
            dp_disabled: self.dp_disabled,
            install_watcher_status,
            reconciler_status,
            version_funnel_status,
            store_backstop_status,
            config_watcher_status,
            stream_socket: self.stream_socket.clone(),
            stream_serving,
            stream_counts,
            data_plane,
            control_socket: self.control_socket.clone(),
            control_serving,
            control_status,
        }
    }
}
