//! `agent bus run`, [`run_settings`], [`serve_bus`], and [`serve_bus_with_log`].

use std::os::fd::AsRawFd;
use std::os::unix::net::UnixStream;
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use agent_bus::DaemonConfig;
use clap::ArgAction;

use crate::cli::bus_control;
use crate::cli::bus_gone;
use crate::cli::bus_identity::{
    BusOpsSource, BusSettings, bus_settings_path, check_bus_settings_from,
    clean_parsed_remote_ops, load_bus_settings, parse_dp_gso_value,
    parse_non_agent_namespaces_value, parse_task_store_value, validate_dp_listen, validate_dp_port,
    warn_practice_store_missing_op, warn_task_store_missing_op,
};
use crate::cli::bus_installs;
use crate::cli::bus_outbox;
use crate::cli::bus_practice;
use crate::cli::bus_reconcile;
use crate::cli::bus_restart;
use crate::cli::bus_stream;
use crate::cli::bus_termd_ns;
use crate::cli::command::{ArgRule, Def, Doc};
use crate::cli::index_remote;
use crate::cli::manage;
use crate::cli::remote_ops;
use crate::cli::root::{self, Ctx};

use super::bus_macos;
use super::connect::connect_own_bus;
use super::serve_subsystems::{
    BusInfoBuilder, ControlServerInputs, ServeConfig, start_config_watcher, start_control_server,
    start_gone_watchers, start_store_backstop, start_stream_server,
};
use super::signals::{BusStop, wait_stop_bounded, wait_stop_or_exit};

// `agent bus run`

pub const BUS_RUN: Doc = Doc {
    use_line: "run",
    short: "Run the bus in the foreground",
    long: r#"Run serves the bus until interrupted. "agent bus start" runs it in a
background session, and "agent bus service install" from boot, as
"agent bus run --saved": the settings agent bus start and restart save."#,
    example: "  agent bus run --listen 0.0.0.0:7422",
    args: ArgRule::None,
    ..Doc::DEFAULT
};

/// The flags and arguments of `agent bus run`.
#[derive(clap::Args, Debug, Clone)]
pub struct BusRunArgs {
    #[arg(
        long = "listen",
        value_name = "string",
        default_value = "",
        help = "Accept peer links on this address (makes this host the hub), e.g. 0.0.0.0:7422"
    )]
    pub listen: String,
    #[arg(
        long = "remote-ops",
        value_name = "strings",
        value_delimiter = ',',
        action = ArgAction::Append,
        default_values = [agent_bus::REMOTE_OPS_DEFAULT],
        help = "Ops peers may call on this host: default, all, or an explicit list",
    )]
    pub remote_ops: Vec<String>,
    #[arg(
        long = "task-store",
        value_name = "string",
        default_value = "",
        help = "Serve the fleet task store role: on or off (default: on when --listen is set, off otherwise)"
    )]
    pub task_store: String,
    #[arg(
        long = "non-agent-namespaces",
        value_name = "string",
        default_value = "",
        help = "Serve non-agent termd namespaces (rs-stage, default, etc.) over stream: on or off (default: on)"
    )]
    pub non_agent_namespaces: String,
    #[arg(
        long = "dp-listen",
        value_name = "string",
        default_value = "",
        help = "Accept Data Plane QUIC links on this UDP address (hub), e.g. 0.0.0.0:7423"
    )]
    pub dp_listen: String,
    #[arg(
        long = "dp-port",
        value_name = "int",
        default_value_t = agent_bus::dp::DEFAULT_DP_PORT,
        help = "Default Data Plane UDP port for dialing the hub"
    )]
    pub dp_port: u16,
    #[arg(
        long = "dp-edge",
        help = "Use tight-RAM Data Plane flow-control budgets for edge devices"
    )]
    pub dp_edge: bool,
    #[arg(
        long = "dp-gso",
        value_name = "string",
        default_value = "auto",
        help = "Data Plane UDP GSO mode: auto, on, or off"
    )]
    pub dp_gso: String,
    #[arg(
        long = "dp-disabled",
        help = "Disable the QUIC Data Plane (use Zenoh BusStream only)"
    )]
    pub dp_disabled: bool,
    #[arg(
        long = "saved",
        help = "For the flags not given, use the settings agent bus start saved (what the systemd unit runs)"
    )]
    pub saved: bool,
    /// The positional arguments, checked against BUS_RUN.args.
    #[arg(hide = true)]
    pub args: Vec<String>,
}

impl Default for BusRunArgs {
    fn default() -> Self {
        Self {
            listen: String::new(),
            remote_ops: Vec::new(),
            task_store: String::new(),
            non_agent_namespaces: String::new(),
            dp_listen: String::new(),
            dp_port: agent_bus::dp::DEFAULT_DP_PORT,
            dp_edge: false,
            dp_gso: "auto".to_string(),
            dp_disabled: false,
            saved: false,
            args: Vec::new(),
        }
    }
}

pub fn bus_run_def() -> Def {
    leaf!(BUS_RUN, BusRunArgs, run_bus_run)
}

pub fn run_bus_run(ctx: &Ctx, args: &BusRunArgs) -> anyhow::Result<()> {
    let stop = BusStop::for_signals()?;
    let args = run_settings(ctx, args, &|f| ctx.changed(f))?;
    let log_path = std::path::Path::new(&ctx.cfg().bus_dir()).join(agent_bus::BUS_LOG_FILE);
    serve_bus_with_log(ctx, &args, None, &stop, Some(&log_path))
}

/// What bus run runs with: its flags, and with --saved the saved settings
/// for the flags not given (changed says which were).
pub fn run_settings(
    ctx: &Ctx,
    args: &BusRunArgs,
    changed: &dyn Fn(&str) -> bool,
) -> anyhow::Result<BusRunArgs> {
    let mut args = args.clone();
    clean_parsed_remote_ops(&mut args.remote_ops);
    if changed("task-store") || !args.task_store.is_empty() {
        let _ = parse_task_store_value(&args.task_store)?;
    }
    if changed("non-agent-namespaces") || !args.non_agent_namespaces.is_empty() {
        let _ = parse_non_agent_namespaces_value(&args.non_agent_namespaces)?;
    }
    if changed("dp-listen") || !args.dp_listen.is_empty() {
        validate_dp_listen(&args.dp_listen)?;
    }
    if changed("dp-port") {
        validate_dp_port(args.dp_port)?;
    }
    if changed("dp-gso") || !args.dp_gso.is_empty() {
        args.dp_gso = parse_dp_gso_value(&args.dp_gso)?;
    }
    let mut ops_from_saved = false;
    if args.saved
        && let Some(s) = load_bus_settings(ctx)?
    {
        if !changed("listen") {
            args.listen = s.listen;
        }
        if !changed("remote-ops") {
            args.remote_ops = s.remote_ops;
            ops_from_saved = true;
        }
        if !changed("task-store") {
            args.task_store = match s.task_store {
                Some(true) => "on".to_string(),
                Some(false) => "off".to_string(),
                None => String::new(),
            };
        }
        if !changed("non-agent-namespaces") {
            args.non_agent_namespaces = match s.non_agent_namespaces {
                Some(true) => "on".to_string(),
                Some(false) => "off".to_string(),
                None => String::new(),
            };
        }
        if !changed("dp-listen") {
            args.dp_listen = s.dp_listen;
        }
        if !changed("dp-port")
            && let Some(p) = s.dp_port
        {
            args.dp_port = p;
        }
        if !changed("dp-edge") {
            args.dp_edge = s.dp_edge;
        }
        if !changed("dp-gso") && !s.dp_gso.is_empty() {
            args.dp_gso = s.dp_gso;
        }
        if !changed("dp-disabled") {
            args.dp_disabled = s.dp_disabled;
        }
    }
    let task_store = if args.task_store.is_empty() {
        None
    } else {
        Some(parse_task_store_value(&args.task_store)?)
    };
    let non_agent_namespaces = if args.non_agent_namespaces.is_empty() {
        None
    } else {
        Some(parse_non_agent_namespaces_value(
            &args.non_agent_namespaces,
        )?)
    };
    let dp_port = (args.dp_port != 0 && args.dp_port != agent_bus::dp::DEFAULT_DP_PORT)
        .then_some(args.dp_port);
    let dp_gso = if args.dp_gso.is_empty() || args.dp_gso == "auto" {
        String::new()
    } else {
        args.dp_gso.clone()
    };
    let settings_path = bus_settings_path(ctx);
    let ops_source = if ops_from_saved {
        BusOpsSource::SavedFile(&settings_path)
    } else {
        BusOpsSource::Flag
    };
    check_bus_settings_from(
        &BusSettings {
            listen: args.listen.clone(),
            remote_ops: args.remote_ops.clone(),
            task_store,
            non_agent_namespaces,
            dp_listen: args.dp_listen.clone(),
            dp_port,
            dp_edge: args.dp_edge,
            dp_gso,
            dp_disabled: args.dp_disabled,
        },
        ops_source,
    )?;
    Ok(args)
}

fn init_bus_run_logging(log_path: &std::path::Path) {
    let Ok(writer) = agent_bus::SingleWriteAppendFile::open(log_path) else {
        return;
    };
    // Fixed, explicit filter (never reads ambient RUST_LOG and omits bare
    // `warn`) so `agent bus run` appends only its own `wake-timeline:` lines.
    let filter = tracing_subscriber::EnvFilter::new("agent_bus=info,agent::cli::bus_stream=info");
    let _ = tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_ansi(false)
        .with_writer(writer)
        .try_init();
}

/// Serves the bus as bus run does, with agent-busd at busd (None: beside
/// this binary, else on PATH), until stop says to.
pub fn serve_bus(
    ctx: &Ctx,
    args: &BusRunArgs,
    busd: Option<std::path::PathBuf>,
    stop: &BusStop,
) -> anyhow::Result<()> {
    serve_bus_with_log(ctx, args, busd, stop, None)
}

/// Like [`serve_bus`], optionally initialising `agent bus run` tracing to
/// `log_path` (an explicit path, e.g. `<bus_dir>/bus.log`, or `None` for tests
/// that do not want a global file subscriber).
pub fn serve_bus_with_log(
    ctx: &Ctx,
    args: &BusRunArgs,
    busd: Option<std::path::PathBuf>,
    stop: &BusStop,
    log_path: Option<&std::path::Path>,
) -> anyhow::Result<()> {
    let cfg = ctx.cfg();
    let scfg = ServeConfig::from_args(ctx, args)?;
    let host = scfg.host.clone();
    let resolved_remote_ops = agent_bus::resolve_remote_ops(&args.remote_ops);
    let remote_ops_mode = agent_bus::symbolic_remote_ops_mode(&args.remote_ops)
        .unwrap_or("")
        .to_string();
    // On macOS the daemon spawns agent-busd as its own responsible process
    // when it can hold the Local Network permission (Go: runBusDisclaimed,
    // for the agent binary itself), and agent-busd watches this process
    // (Go: watchBusParent).
    let d = Arc::new(agent_bus::start_daemon_with_dp(
        DaemonConfig {
            dir: cfg.bus_dir().into(),
            host: host.clone(),
            leaf_listen: args.listen.clone(),
            remote_ops: Some(resolved_remote_ops.clone()),
            busd_path: busd.clone(),
        },
        scfg.daemon_dp.clone(),
    )?);
    if let Some(path) = log_path {
        init_bus_run_logging(path);
    }

    let Some(nc) = connect_own_bus(ctx, &d, stop)? else {
        d.shutdown();
        return ctx.write_out("agent bus stopping\n");
    };

    // Ensure the local SQLite store is opened and migrated (creating
    // `store_meta` + write-sequence triggers and WAL/SHM sidecars) BEFORE
    // arming the OS store file watcher and snapshotting initial `seen_store_seq`.
    let _ = ctx.store()?;
    let db_path = agent_store::canonicalize_db_path(&cfg.database_path);
    let (store_backstop, store_watcher, store_backstop_status) = start_store_backstop(&db_path);

    // Local callers may use every op except `tasks` when this host does not
    // hold the task store role; peers are limited to --remote-ops by the link
    // permissions agent-busd sets.
    let host_ver = Arc::new(agent_bus::HostVersionState::new());
    let manage_invalidator: Arc<OnceLock<Arc<dyn Fn() + Send + Sync>>> = Arc::new(OnceLock::new());
    let inv_slot = Arc::clone(&manage_invalidator);
    // Subscribe to all seven own-host event keys and flush before accepting any
    // RPC traffic, starting watchers, or declaring `alive`, so every subsequent
    // state change bumps `host_ver` and invalidates `OP_MANAGE`'s reply cache
    // in FIFO order when relevant. The store backstop runs inside the same
    // single funnel controller.
    let version_funnel = agent_bus::HostVersionFunnel::start_with_backstop(
        &nc,
        &host,
        Arc::clone(&host_ver),
        Some(Arc::new(move |ev| {
            if ev.invalidates_manage
                && let Some(invalidate) = inv_slot.get()
            {
                invalidate();
            }
        })),
        store_backstop,
    )?;
    let version_funnel_status = version_funnel.status_handle();
    let restart_ctrl = bus_restart::RestartController::new(
        host.clone(),
        nc.clone(),
        ctx.share()?,
        bus_gone::stderr_log(),
    );
    ctx.service()?.set_remote_ops(resolved_remote_ops.clone());
    let dp_nudge_handler: agent_service::DpNudgeFn = {
        let bus_dir = scfg.bus_dir.clone();
        let own_host = host.clone();
        let dp_enabled = scfg.dp_enabled;
        let effective_dp_port = scfg.effective_dp_port;
        Box::new(move |rpc_ctx, req| {
            let Some(caller) = rpc_ctx.caller() else {
                anyhow::bail!("dp_nudge requires a bus-verified caller");
            };
            bus_stream::handle_dp_nudge(
                &bus_dir,
                &own_host,
                dp_enabled,
                effective_dp_port,
                &caller.host,
                req,
            )
        })
    };
    let handler = Arc::new(remote_ops::bus_handler_with_restart_version_ns_and_dp(
        ctx,
        Some(Arc::clone(&restart_ctrl)),
        Some(Arc::clone(&host_ver)),
        Some(manage::StreamServing {
            stream: scfg.serves_stream,
            non_agent_namespaces: scfg.serve_non_agent_namespaces,
        }),
        Some(dp_nudge_handler),
    )?);
    let served_ops: Vec<&str> = agent_bus::ALL_OPS
        .iter()
        .copied()
        .filter(|&op| {
            (op != agent_bus::OP_TASKS || scfg.serve_tasks)
                && (op != agent_bus::OP_PRACTICE || scfg.practice_allowed)
        })
        .collect();
    let rpc_handler: Arc<dyn agent_bus::Handler> = Arc::clone(&handler) as _;
    let rpc = Arc::new(agent_bus::serve_rpc(&nc, &host, rpc_handler, &served_ops)?);
    let invalidate_manage = rpc.manage_cache_invalidator();
    let _ = manage_invalidator.set(Arc::clone(&invalidate_manage));
    // Unconditional post-set invalidation closes any weakly-ordered (ARM64)
    // window between `serve_rpc` and `manage_invalidator.set`.
    invalidate_manage();

    let peers = agent_bus::load_peers(cfg.bus_dir()).unwrap_or_default();
    let trusted: Vec<String> = peers.iter().map(|p| p.host.clone()).collect();
    let mut client_focus_sub = serve_client_focus(ctx, &nc, &host)?;
    let (mut stream_server, stream_socket_str) = start_stream_server(ctx, &scfg, &nc, args)?;
    let stream_status = stream_server
        .as_ref()
        .map(bus_stream::StreamServer::status_handle);
    let (mut control_server, control_socket_str) = start_control_server(
        ctx,
        ControlServerInputs {
            scfg: &scfg,
            d: &d,
            nc: &nc,
            rpc: &rpc,
            host_ver: &host_ver,
            version_funnel: &version_funnel,
            stream_socket_str: &stream_socket_str,
        },
    )?;
    let control_status = control_server
        .as_ref()
        .map(bus_control::ControlServer::status_handle);
    // Says this host's index answers other hosts (agent index search over the
    // bus): held while it runs, when peers may call index and the index
    // configuration names the pg store (Postgres itself isn't asked: a bus up
    // before its database still says so, and a search meanwhile gets an error).
    let mut serves_index = if resolved_remote_ops.iter().any(|o| o == agent_bus::OP_INDEX)
        && index_remote::serves_an_index()
    {
        Some(nc.declare_alive(&agent_bus::subject_serves(&host, agent_bus::OP_INDEX))?)
    } else {
        None
    };
    // On the hub, drain this host's own pending outbox (including legacy
    // friction and findings queued by the v3 migration) locally BEFORE
    // declaring `serves/tasks`. Only typed validation errors are acked
    // `refused`; any transient error leaves entries pending, is logged, and
    // `serves/tasks` is still declared.
    if scfg.serve_tasks {
        bus_outbox::OutboxWatcher::drain_local_at_start(
            &host,
            ctx.service()?,
            &bus_gone::stderr_log(),
        );
    }
    // Says this host serves the fleet task store (`OP_TASKS`): held while it
    // runs iff the same `serve_tasks` check declared the `tasks` queryable.
    let mut serves_tasks = if scfg.serve_tasks {
        Some(nc.declare_alive(&agent_bus::subject_serves(&host, agent_bus::OP_TASKS))?)
    } else {
        None
    };
    // Says this host is a practice store (`OP_PRACTICE` serves its snapshot):
    // held while it runs iff it has a source and `practice` is allowed.
    let mut serves_practice = if scfg.serve_practice {
        Some(nc.declare_alive(&agent_bus::subject_serves(&host, agent_bus::OP_PRACTICE))?)
    } else {
        None
    };
    let (gone, gone_triggers) = start_gone_watchers(ctx, &nc, &host)?;
    // HostView.termd_namespaces lists what stream serves: while it serves, a termd namespace
    // starting or stopping publishes changed{agents}, so its readers refetch.
    let _termd_ns_watch = if scfg.serves_stream {
        let (nc, host) = (nc.clone(), host.clone());
        bus_termd_ns::TermdNsWatcher::start(move |_| {
            root::publish_changed_on(&nc, &host, agent_bus::CHANGED_AGENTS, "termd");
        })
        .inspect_err(|e| eprintln!("agent bus: termd namespace watcher not started: {e:#}"))
        .ok()
    } else {
        None
    };
    // Event-driven install watcher: runs only while this host serves the fleet
    // task store (`serve_tasks`), verifying landed `rmuxai` tasks against each
    // host's running build on `Alive(up)`, task/source changes, and own host at start.
    let (installs, install_watcher_err) = if scfg.serve_tasks {
        let (w, err) = bus_installs::InstallWatcher::start_or_log(
            nc.clone(),
            Arc::clone(ctx.service()?),
            bus_gone::stderr_log(),
        );
        (w.map(Arc::new), err)
    } else {
        (None, None)
    };
    // Model-free task & fleet reconciler: runs only while this host serves
    // the fleet task store (`serve_tasks`), delivering one-shot check-in and
    // stall alerts over normal `send` and auto-clearing resolved keys.
    let (reconciler, reconciler_err) = if scfg.serve_tasks {
        let (r, err) = bus_reconcile::HubReconciler::start_or_log(
            nc.clone(),
            Arc::clone(ctx.service()?),
            bus_gone::stderr_log(),
        );
        (r.map(Arc::new), err)
    } else {
        (None, None)
    };
    // Event-driven practice cache watcher: runs on hosts that do not have a
    // local practice source configured, syncing snapshots from `serves/practice`
    // on liveliness and `CHANGED_PRACTICE` events (zero timers, zero disk writes
    // until a store host publishes a snapshot).
    let practice_watcher = if !scfg.practice_source_configured && !scfg.practice_config_corrupt {
        bus_practice::PracticeWatcher::start_or_log(
            nc.clone(),
            host.clone(),
            scfg.data_dir.clone(),
            bus_gone::stderr_log(),
        )
    } else {
        None
    };
    // Event-driven local task outbox delivery watcher: runs on every host
    // (hub drains locally on kicks; leaf drains over `OP_TASKS` on
    // `serves/tasks` liveliness put, start, and `outbox_appended` kicks).
    let outbox_watcher = if scfg.serve_tasks {
        bus_outbox::OutboxWatcher::start_hub_or_log(
            host.clone(),
            Arc::clone(ctx.service()?),
            bus_gone::stderr_log(),
        )
    } else {
        bus_outbox::OutboxWatcher::start_leaf_or_log(
            nc.clone(),
            host.clone(),
            Arc::clone(ctx.store()?),
            bus_gone::stderr_log(),
        )
    };
    if let (Some(control), Some(ow)) = (control_server.as_ref(), outbox_watcher.as_ref()) {
        control.set_outbox_kick(ow.kick_handle());
    }
    let (config_watcher, config_watcher_status) =
        start_config_watcher(ctx, &scfg, &nc, &invalidate_manage)?;
    let info_builder = BusInfoBuilder {
        d: Arc::clone(&d),
        conn: nc.clone(),
        // Until agent-busd says so itself, no peer counts as held to one way.
        last_trusted: std::sync::Mutex::new(agent_bus::TrustedPeersResponse {
            trusted: trusted.clone(),
            one_way: Vec::new(),
        }),
        host: host.clone(),
        remote_ops: resolved_remote_ops,
        remote_ops_mode,
        listen: args.listen.clone(),
        serve_tasks: scfg.serve_tasks,
        task_store_setting: scfg.task_store_setting,
        serve_non_agent_namespaces: scfg.serve_non_agent_namespaces,
        non_agent_namespaces_setting: scfg.non_agent_namespaces_setting,
        host_ver: Arc::clone(&host_ver),
        version_funnel_label: move || version_funnel_status.label(),
        store_backstop_status,
        config_watcher_status,
        installs: installs.as_ref().map(Arc::clone),
        install_watcher_err,
        reconciler: reconciler.as_ref().map(Arc::clone),
        reconciler_err,
        stream_status: move || match &stream_status {
            Some(h) => (h.is_serving(), h.counts()),
            None => (false, agent_bus::StreamCounts::default()),
        },
        stream_socket: stream_socket_str,
        control_status: move || match &control_status {
            Some(h) => (h.is_serving(), h.status_label()),
            None => (false, "stopped".to_string()),
        },
        control_socket: control_socket_str,
        dp_enabled: scfg.dp_enabled,
        dp_sock: agent_bus::dp::dp_socket_path(&scfg.bus_dir),
        dp_startup_err: d.dp_error().to_string(),
        dp_listen: args.dp_listen.clone(),
        dp_port_setting: scfg.dp_port_setting,
        dp_edge: args.dp_edge,
        dp_gso: scfg.dp_gso_setting.clone(),
        dp_disabled: args.dp_disabled,
    };
    let (mut status_sub, mut alive) = match (|| -> anyhow::Result<_> {
        let mut status_sub = nc.serve(&agent_bus::subject_local(&host, "bus"), move |m| {
            if let Ok(data) = serde_json::to_vec(&info_builder.build()) {
                let _ = m.respond(data);
            }
        })?;
        // Declared strictly after `local/bus` is served so `BusStartWaiter`'s
        // `alive_watch` wakes only once readiness probes can succeed, and
        // readers following `rmux/*/alive` see this host up only once every
        // local server and RPC op is serving.
        match nc.declare_alive(&agent_bus::subject_alive(&host)) {
            Ok(alive) => Ok((status_sub, alive)),
            Err(e) => {
                let _ = status_sub.unsubscribe();
                Err(e)
            }
        }
    })() {
        Ok(pair) => pair,
        Err(e) => {
            if let Some(mut control) = control_server.take() {
                control.stop();
            }
            if let Some(mut stream) = stream_server.take() {
                stream.stop();
            }
            for mut t in gone_triggers {
                let _ = t.unsubscribe();
            }
            if let Some(cw) = config_watcher {
                cw.stop();
            }
            if let Some(pw) = practice_watcher {
                pw.stop();
            }
            if let Some(ow) = outbox_watcher {
                ow.stop();
            }
            restart_ctrl.stop();
            if let Some(installs) = installs {
                installs.stop();
            }
            if let Some(reconciler) = reconciler {
                reconciler.stop();
            }
            gone.stop();
            if let Some(t) = serves_index.as_mut() {
                let _ = t.undeclare();
            }
            if let Some(t) = serves_tasks.as_mut() {
                let _ = t.undeclare();
            }
            if let Some(t) = serves_practice.as_mut() {
                let _ = t.undeclare();
            }
            let _ = client_focus_sub.unsubscribe();
            rpc.stop();
            if let Some(watcher) = store_watcher {
                watcher.stop();
            }
            version_funnel.stop();
            return Err(e);
        }
    };

    let mut line = format!(
        "agent bus for {}: clients on {}",
        agent_base::gostd::strconv::quote(&host),
        d.client_url()
    );
    if !d.leaf_addr().is_empty() {
        line += &format!(", peer links on {}", d.leaf_addr());
    }
    line += &format!("; trusted peers: {}\n", trusted.join(", "));
    ctx.write_out(&line)?;
    let active_bus_settings = scfg.active_bus_settings(args);
    warn_task_store_missing_op(ctx, &active_bus_settings);
    warn_practice_store_missing_op(ctx, &active_bus_settings);
    // TODO(lead): agent_bus::daemon's start_pipeless also prints its own
    // LOCAL_NETWORK_WARNING on macOS (naming "the agent binary"), so a Mac
    // with a plist-less agent-busd gets the note twice; the CLI's (naming
    // agent-busd) should be the only one.
    bus_macos::warn_local_network(ctx, busd.as_deref(), &peers, &args.listen);

    let (exit_rx, exit_tx) = UnixStream::pair()?;
    exit_rx.set_nonblocking(true)?;
    exit_tx.set_nonblocking(true)?;
    d.on_exit(move || drop(exit_tx));

    // Until interrupted, or agent-busd exits under it. Both events wake
    // poll(2) immediately with no idle polling.
    let mut died = None;
    while !stop.is_stopped() {
        if let Err(e) = d.check_alive() {
            // A Ctrl-C or cgroup SIGTERM can reach agent-busd slightly before
            // our own signal lands: keep the bounded 200 ms grace, made
            // wakeable on `stop` so an arriving signal ends it immediately.
            wait_stop_bounded(stop, Duration::from_millis(200));
            if !stop.is_stopped() {
                died = Some(e);
            }
            break;
        }
        wait_stop_or_exit(stop, exit_rx.as_raw_fd());
    }
    // Stop control.sock and stream.sock first while agent-busd, nc, rpc, and
    // version_funnel are still up so active clients EOF, auto-clear client
    // focus over nc, undeclare liveliness tokens, close remote streams, and
    // unlink their sockets before the bus tears down.
    if let Some(mut control) = control_server.take() {
        control.stop();
    }
    if let Some(mut stream) = stream_server.take() {
        stream.stop();
    }
    for mut t in gone_triggers {
        let _ = t.unsubscribe();
    }
    gone.stop();
    if let Some(installs) = installs {
        installs.stop();
    }
    if let Some(reconciler) = reconciler {
        reconciler.stop();
    }
    if let Some(cw) = config_watcher {
        cw.stop();
    }
    if let Some(pw) = practice_watcher {
        pw.stop();
    }
    if let Some(ow) = outbox_watcher {
        ow.stop();
    }
    restart_ctrl.stop();
    let _ = alive.undeclare();
    if let Some(t) = serves_index.as_mut() {
        let _ = t.undeclare();
    }
    if let Some(t) = serves_tasks.as_mut() {
        let _ = t.undeclare();
    }
    if let Some(t) = serves_practice.as_mut() {
        let _ = t.undeclare();
    }
    let _ = status_sub.unsubscribe();
    let _ = client_focus_sub.unsubscribe();
    rpc.stop();
    if let Some(watcher) = store_watcher {
        watcher.stop();
    }
    version_funnel.stop();
    nc.close();
    d.shutdown();
    if let Some(e) = died {
        return Err(e.context("agent-busd stopped"));
    }
    ctx.write_out("agent bus stopping\n")
}

/// Answers queries for this host's display-client focus (`rmux/<host>/focus/<client>`, or
/// `focus/*` for every client) from the store: a JSON array of records, a cleared one for a
/// client that never had focus. Any linked host may ask (the access lists allow it).
fn serve_client_focus(
    ctx: &Ctx,
    nc: &agent_bus::Conn,
    host: &str,
) -> anyhow::Result<agent_bus::CallbackSubscription> {
    let store = Arc::clone(ctx.store()?);
    let host = host.to_string();
    let prefix = agent_bus::subject_client_focus(&host, "");
    nc.serve(&agent_bus::subject_client_focus(&host, "*"), move |m| {
        let Some(client) = m.subject.strip_prefix(&prefix) else {
            return;
        };
        let records = if client == "*" {
            agent_fleet::client_focus::list(&store)
        } else {
            agent_fleet::client_focus::get(&store, &host, client).map(|r| vec![r])
        };
        // A query this can't answer (a client name that isn't one, the store failing) is
        // dropped, which ends it at once for the caller.
        if let Ok(data) = records.and_then(|r| agent_bus::encode_client_focus_reply(&r)) {
            let _ = m.respond(data);
        }
    })
}
