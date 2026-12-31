//! `agent bus status`, [`BusInfo`], [`BusDataPlaneStatus`], and status formatting.

use std::collections::BTreeMap;
use std::time::Duration;

use serde::{Deserialize, Deserializer, Serialize};

use crate::cli::bus_control;
use crate::cli::bus_service;
use crate::cli::bus_stream;
use crate::cli::command::{ArgRule, Def, Doc};
use crate::cli::remote::trusted_hosts;
use crate::cli::root::Ctx;
use crate::cli::ssh::ssh_dest_for;

use super::bus_session;
use super::connect::query_bus;
use super::proc::stale_busd_binary;
use super::setup::bus_set_up;

/// A JSON array that may be null (a Go nil slice) as empty.
fn null_as_empty<'de, D: Deserializer<'de>>(d: D) -> Result<Vec<String>, D::Error> {
    Ok(Option::<Vec<String>>::deserialize(d)?.unwrap_or_default())
}

fn default_true() -> bool {
    true
}

fn is_zero_u64(v: &u64) -> bool {
    *v == 0
}

/// Fleet Data Plane (`rmux-dp/1`) status surfaced in `agent bus status` (human + `--json`).
#[derive(Serialize, Deserialize, Debug, Clone, Default, PartialEq, Eq)]
pub struct BusDataPlaneStatus {
    pub enabled: bool,
    pub listening: bool,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub listen_addr: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub error: String,
    pub active_conns: usize,
    pub active_streams: usize,
    pub active_streams_in: usize,
    pub active_streams_out: usize,
    #[serde(default)]
    pub active_channels: usize,
    #[serde(default)]
    pub active_channels_in: usize,
    #[serde(default)]
    pub active_channels_out: usize,
    #[serde(default)]
    pub active_listeners: usize,
    pub streams_opened_total: u64,
    pub fallback_count: u64,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub udp_failed_peers: BTreeMap<String, String>,
}

impl BusDataPlaneStatus {
    pub(crate) fn from_stats(stats: agent_bus::dp::DpStats) -> Self {
        Self {
            enabled: true,
            listening: stats.listening,
            listen_addr: stats.listen_addr,
            error: String::new(),
            active_conns: stats.active_connections,
            active_streams: stats.active_streams_in + stats.active_streams_out,
            active_streams_in: stats.active_streams_in,
            active_streams_out: stats.active_streams_out,
            active_channels: stats.active_channels_in + stats.active_channels_out,
            active_channels_in: stats.active_channels_in,
            active_channels_out: stats.active_channels_out,
            active_listeners: stats.active_listeners,
            streams_opened_total: stats.streams_opened_total,
            fallback_count: stats.fallback_zenoh_total,
            udp_failed_peers: stats.udp_failed_peers,
        }
    }
}

/// Derives whether incoming stream serving (both Zenoh `StreamTarget` and QUIC
/// `dp.sock` target resolver) is enabled from the effective `--remote-ops` list.
pub(crate) fn remote_ops_serves_stream(ops: &[String]) -> bool {
    agent_bus::remote_ops_allows(ops, agent_bus::OP_STREAM)
}

/// The bus's answer on its local-only status subject (Go: busInfo).
#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct BusInfo {
    #[serde(default)]
    pub host: String,
    /// Random UUID v4 identifying this `agent bus run` process lifetime.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub bus_instance: String,
    /// Monotonic per-host state version (`>= 1` while served).
    #[serde(default, skip_serializing_if = "is_zero_u64")]
    pub host_ver: u64,
    #[serde(default)]
    pub client_url: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub leaf_addr: String,
    #[serde(default)]
    pub linked_peers: i64,
    #[serde(default, deserialize_with = "null_as_empty")]
    pub trusted: Vec<String>,
    /// The trusted peers the running `agent-busd` holds to one way (agent bus one-way).
    #[serde(
        default,
        deserialize_with = "null_as_empty",
        skip_serializing_if = "Vec::is_empty"
    )]
    pub one_way: Vec<String>,
    #[serde(default, deserialize_with = "null_as_empty")]
    pub remote_ops: Vec<String>,
    /// Symbolic `--remote-ops` mode when configured symbolically (`"default"` or `"all"`),
    /// preserved across `agent bus restart` and `agent bus service` so upgrades automatically
    /// inherit new default ops instead of freezing an older op list.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub remote_ops_mode: String,
    /// The --listen it runs with, so agent bus restart can start it again the
    /// same way.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub listen: String,
    /// Whether this bus actively serves the fleet task store (`OP_TASKS` + `serves/tasks`).
    #[serde(default)]
    pub task_store: bool,
    /// Explicit `--task-store on|off` setting, if overridden from the `--listen` default.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub task_store_setting: Option<bool>,
    /// Whether this bus serves non-agent termd namespaces (`rs-stage`, `default`, etc.)
    /// over `stream` (default: on; `agents` is always served).
    #[serde(default = "default_true")]
    pub non_agent_namespaces: bool,
    /// Explicit `--non-agent-namespaces on|off` setting, if overridden from default.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub non_agent_namespaces_setting: Option<bool>,
    /// The `--dp-listen` it runs with, preserved across `agent bus restart`.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub dp_listen: String,
    /// Explicit `--dp-port` setting if overridden from default `7423`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dp_port_setting: Option<u16>,
    /// Whether `--dp-edge` is enabled.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub dp_edge: bool,
    /// Explicit `--dp-gso` setting (`"on"` or `"off"`).
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub dp_gso: String,
    /// Whether `--dp-disabled` is set.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub dp_disabled: bool,
    /// Live install watcher health when `task_store` is on: `"running"` or `"stopped: <reason>"`.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub install_watcher_status: String,
    /// Live hub reconciler health when `task_store` is on: `"running"` or `"stopped: <reason>"`.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub reconciler_status: String,
    /// Live host-version funnel health: `"running"` or `"stopped: <reason>"`.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub version_funnel_status: String,
    /// Live store-level version backstop watcher health: `"running"` or `"stopped: <reason>"`.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub store_backstop_status: String,
    /// Live `<data dir>/config.json` watcher health: `"running"`, `"error: <reason>"`, or `"stopped: <reason>"`.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub config_watcher_status: String,
    /// Absolute path of the bus byte stream socket (`<data dir>/bus/stream.sock`).
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub stream_socket: String,
    /// Whether the bus byte stream server is actively serving on `stream_socket`.
    #[serde(default)]
    pub stream_serving: bool,
    /// Active incoming/outgoing byte stream counts (total, by caller, by host).
    #[serde(default)]
    pub stream_counts: agent_bus::StreamCounts,
    /// Live QUIC Data Plane (`rmux-dp/1`) status and fallback counters.
    #[serde(default)]
    pub data_plane: BusDataPlaneStatus,
    /// Absolute path of the bus local control socket (`<data dir>/bus/control.sock`).
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub control_socket: String,
    /// Whether the bus local control server is actively serving and healthy on
    /// `control_socket`.
    #[serde(default)]
    pub control_serving: bool,
    /// Live local control server health: `"serving"`, `"stopped"`, or
    /// `"degraded: remote events stopped: <reason>"`.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub control_status: String,
}

impl Default for BusInfo {
    fn default() -> Self {
        Self {
            host: String::new(),
            bus_instance: String::new(),
            host_ver: 0,
            client_url: String::new(),
            leaf_addr: String::new(),
            linked_peers: 0,
            trusted: Vec::new(),
            one_way: Vec::new(),
            remote_ops: Vec::new(),
            remote_ops_mode: String::new(),
            listen: String::new(),
            task_store: false,
            task_store_setting: None,
            non_agent_namespaces: true,
            non_agent_namespaces_setting: None,
            dp_listen: String::new(),
            dp_port_setting: None,
            dp_edge: false,
            dp_gso: String::new(),
            dp_disabled: false,
            install_watcher_status: String::new(),
            reconciler_status: String::new(),
            version_funnel_status: String::new(),
            store_backstop_status: String::new(),
            config_watcher_status: String::new(),
            stream_socket: String::new(),
            stream_serving: false,
            stream_counts: agent_bus::StreamCounts::default(),
            data_plane: BusDataPlaneStatus::default(),
            control_socket: String::new(),
            control_serving: false,
            control_status: String::new(),
        }
    }
}

// `agent bus status`

pub const BUS_STATUS: Doc = Doc {
    use_line: "status",
    short: "Show whether the bus is running and which peers are linked",
    example: r#"  agent bus status
  agent bus status --json"#,
    args: ArgRule::None,
    ..Doc::DEFAULT
};

/// The flags and arguments of `agent bus status`.
#[derive(clap::Args, Debug, Clone)]
pub struct BusStatusArgs {
    #[arg(long = "json", help = "Print the bus status as JSON")]
    pub json: bool,
    /// The positional arguments, checked against BUS_STATUS.args.
    #[arg(hide = true)]
    pub args: Vec<String>,
}

pub fn bus_status_def() -> Def {
    leaf!(BUS_STATUS, BusStatusArgs, run_bus_status)
}

pub fn run_bus_status(ctx: &Ctx, args: &BusStatusArgs) -> anyhow::Result<()> {
    bus_status(ctx, args.json)
}

/// The bus status as --json prints it (Go: busStatusOut).
#[derive(Serialize, Debug, Default)]
struct BusStatusOut {
    host: String,
    /// Random UUID v4 identifying the running `agent bus run` process lifetime.
    #[serde(skip_serializing_if = "String::is_empty")]
    bus_instance: String,
    /// Monotonic per-host state version (`>= 1` while running).
    #[serde(skip_serializing_if = "is_zero_u64")]
    host_ver: u64,
    /// Has an identity ("agent bus init").
    set_up: bool,
    running: bool,
    #[serde(skip_serializing_if = "String::is_empty")]
    client_url: String,
    /// Where it accepts peer links, if it is the hub.
    #[serde(skip_serializing_if = "String::is_empty")]
    hub_addr: String,
    linked_peers: i64,
    trusted: Vec<String>,
    /// The trusted peers the running bus holds to one way (agent bus one-way).
    #[serde(skip_serializing_if = "Vec::is_empty")]
    one_way: Vec<String>,
    /// Peers set one-way that the running bus doesn't hold to it: they have full access.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    one_way_not_applied: Vec<String>,
    remote_ops: Vec<String>,
    #[serde(skip_serializing_if = "String::is_empty")]
    remote_ops_mode: String,
    /// Fleet task store role when running: "on", "off", or
    /// "off (tasks not in --remote-ops)".
    #[serde(skip_serializing_if = "String::is_empty")]
    task_store: String,
    /// Serving non-agent termd namespaces over `stream` when running:
    /// `"on"` or `"off"`.
    #[serde(skip_serializing_if = "String::is_empty")]
    non_agent_namespaces: String,
    /// Install watcher status when task_store is on ("running" or "stopped: ...").
    #[serde(skip_serializing_if = "String::is_empty")]
    install_watcher: String,
    /// Hub reconciler status when task_store is on ("running" or "stopped: ...").
    #[serde(skip_serializing_if = "String::is_empty")]
    reconciler: String,
    /// Host-version funnel status ("running" or "stopped: ...").
    #[serde(skip_serializing_if = "String::is_empty")]
    version_funnel: String,
    /// Store-level version backstop watcher status ("running" or "stopped: ...").
    #[serde(skip_serializing_if = "String::is_empty")]
    store_backstop: String,
    /// Config file live-reload watcher status ("running", "error: ...", or "stopped: ...").
    #[serde(skip_serializing_if = "String::is_empty")]
    config_watcher: String,
    /// Absolute path of the bus byte stream socket (`<data dir>/bus/stream.sock`),
    /// present whenever the bus is set up.
    #[serde(skip_serializing_if = "String::is_empty")]
    stream_socket: String,
    /// Bus byte stream server state: `"serving"` or `"stopped"`.
    stream: String,
    /// Active incoming/outgoing bus byte streams when the bus is running.
    #[serde(skip_serializing_if = "Option::is_none")]
    stream_counts: Option<agent_bus::StreamCounts>,
    /// Fleet Data Plane (`rmux-dp/1`) status and fallback counters when running.
    #[serde(skip_serializing_if = "Option::is_none")]
    data_plane: Option<BusDataPlaneStatus>,
    /// Absolute path of the bus local control socket (`<data dir>/bus/control.sock`),
    /// present whenever the bus is set up.
    #[serde(skip_serializing_if = "String::is_empty")]
    control_socket: String,
    /// Bus local control server state: `"serving"`, `"stopped"`, or
    /// `"degraded: remote events stopped: <reason>"`.
    control: String,
    /// Per trusted peer ssh destination (agent bus ssh): its set destination,
    /// or its name.
    ssh: BTreeMap<String, String>,
    /// This host's names before agent bus rename, oldest first; they still
    /// reach it.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    formerly: Vec<String>,
    /// The systemd user unit that runs it (agent bus service), if one does.
    #[serde(skip_serializing_if = "String::is_empty")]
    unit: String,
    /// True when the running `agent-busd` is still executing a replaced/deleted
    /// executable (`(deleted)` in `/proc/<pid>/exe`).
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    busd_stale_binary: bool,
    /// PID of `agent-busd` when `busd_stale_binary` is true.
    #[serde(skip_serializing_if = "Option::is_none")]
    busd_stale_pid: Option<i32>,
}

/// The peers this host's records set one-way that the running bus doesn't hold to it: it is
/// older than one-way links, or was never told (`--no-reload`).
fn one_way_not_applied(ctx: &Ctx, held: &[String]) -> Vec<String> {
    agent_bus::load_peers(ctx.cfg().bus_dir())
        .unwrap_or_default()
        .into_iter()
        .filter(|p| p.one_way && !held.contains(&p.host))
        .map(|p| p.host)
        .collect()
}

/// Each trusted peer's ssh destination, for bus status.
fn ssh_by_peer(ctx: &Ctx) -> BTreeMap<String, String> {
    trusted_hosts(ctx)
        .into_iter()
        .map(|h| {
            let d = ssh_dest_for(ctx, &h);
            (h, d)
        })
        .collect()
}

/// Status label for the task store role in `agent bus status` (text and `--json`).
fn task_store_status_label(info: &BusInfo) -> &'static str {
    if info.task_store {
        "on"
    } else if info
        .task_store_setting
        .unwrap_or(!info.listen.is_empty() || !info.leaf_addr.is_empty())
        && !agent_bus::remote_ops_allows(&info.remote_ops, agent_bus::OP_TASKS)
    {
        "off (tasks not in --remote-ops)"
    } else {
        "off"
    }
}

/// Status label for the local control server in `agent bus status` (text and
/// `--json`), preferring `info.control_status` and falling back to
/// `info.control_serving` for older `BusInfo` payloads.
pub(crate) fn control_status_label(info: &BusInfo) -> &str {
    if !info.control_status.is_empty() {
        &info.control_status
    } else if info.control_serving {
        "serving"
    } else {
        "stopped"
    }
}

/// agent bus status (Go: busStatus), also what start and restart print last.
/// bus status's line for a remote ops list that leaves out ops the default
/// serves (a list narrowed on purpose, or saved by an older `agent` before
/// those ops existed): which ones, and the restart that serves every op.
/// None when it serves them all.
pub(crate) fn left_out_ops(remote_ops: &[String]) -> Option<String> {
    let resolved = agent_bus::resolve_remote_ops(remote_ops);
    let missing: Vec<&str> = agent_bus::DEFAULT_REMOTE_OPS
        .iter()
        .copied()
        .filter(|op| !resolved.iter().any(|o| o == op))
        .collect();
    if missing.is_empty() {
        return None;
    }
    Some(format!(
        "  not served to peers (the default serves them): {}; to serve every op: agent bus restart --remote-ops {}\n",
        missing.join(", "),
        agent_bus::REMOTE_OPS_DEFAULT,
    ))
}

pub fn bus_status(ctx: &Ctx, json: bool) -> anyhow::Result<()> {
    let cfg = ctx.cfg();
    let info = query_bus(ctx, Duration::from_secs(2));
    let no_bus = matches!(&info, Err(e) if agent_bus::is_no_bus(e));
    let set_up = bus_set_up(ctx);
    let default_stream_socket =
        bus_stream::stream_socket_path(std::path::Path::new(&cfg.bus_dir()))
            .to_string_lossy()
            .into_owned();
    let default_control_socket =
        bus_control::control_socket_path(std::path::Path::new(&cfg.bus_dir()))
            .to_string_lossy()
            .into_owned();
    if json {
        let mut out = BusStatusOut {
            host: cfg.host.clone(),
            set_up,
            stream_socket: if set_up {
                default_stream_socket.clone()
            } else {
                String::new()
            },
            stream: "stopped".to_string(),
            control_socket: if set_up {
                default_control_socket.clone()
            } else {
                String::new()
            },
            control: "stopped".to_string(),
            ssh: ssh_by_peer(ctx),
            formerly: agent_bus::previous_hosts(cfg.bus_dir()),
            ..Default::default()
        };
        if no_bus {
            return ctx.print_json(&out);
        }
        let info = info?;
        out.task_store = task_store_status_label(&info).to_string();
        out.control = control_status_label(&info).to_string();
        out.non_agent_namespaces = if info.non_agent_namespaces {
            "on"
        } else {
            "off"
        }
        .to_string();
        out.install_watcher = info.install_watcher_status;
        out.reconciler = info.reconciler_status;
        out.version_funnel = info.version_funnel_status;
        out.store_backstop = info.store_backstop_status;
        out.config_watcher = info.config_watcher_status;
        out.stream_socket = if info.stream_socket.is_empty() {
            default_stream_socket
        } else {
            info.stream_socket
        };
        out.stream = if info.stream_serving {
            "serving"
        } else {
            "stopped"
        }
        .to_string();
        out.stream_counts = Some(info.stream_counts);
        out.data_plane = Some(info.data_plane);
        out.control_socket = if info.control_socket.is_empty() {
            default_control_socket
        } else {
            info.control_socket
        };
        out.running = true;
        out.bus_instance = info.bus_instance;
        out.host_ver = info.host_ver;
        out.client_url = info.client_url;
        out.hub_addr = info.leaf_addr;
        out.linked_peers = info.linked_peers;
        out.one_way_not_applied = one_way_not_applied(ctx, &info.one_way);
        out.trusted = info.trusted;
        out.one_way = info.one_way;
        out.remote_ops = info.remote_ops;
        out.remote_ops_mode = info.remote_ops_mode;
        out.unit = bus_service::running_unit(ctx).unwrap_or_default();
        if let Some((pid, _exe)) = stale_busd_binary(std::path::Path::new(&cfg.bus_dir())) {
            out.busd_stale_binary = true;
            out.busd_stale_pid = Some(pid);
        }
        return ctx.print_json(&out);
    }
    if no_bus {
        ctx.write_out(&format!("{}: bus not running\n", cfg.host))?;
        if set_up {
            ctx.write_out(&format!("  stream: stopped ({default_stream_socket})\n"))?;
            ctx.write_out(&format!("  control: stopped ({default_control_socket})\n"))?;
        }
        let session = bus_session();
        let exists = ctx
            .termd()
            .ok()
            .and_then(|t| t.session_exists(&session).ok())
            .unwrap_or(false);
        if exists {
            ctx.hint(format_args!(
                "session {session} exists, but runs no bus of this data dir ({}): likely another agent binary's bus",
                cfg.bus_dir()
            ));
        } else if let Some(unit) = bus_service::own_unit(ctx) {
            ctx.hint(format_args!(
                "start it: agent bus start (systemd unit {unit} runs it; journalctl --user -u {unit} shows why it stopped)"
            ));
        } else if set_up {
            ctx.hint("start it: agent bus start (add --listen 0.0.0.0:7422 on the hub)");
        } else {
            ctx.hint("set it up first: agent bus init (see agent bus --help)");
        }
        return Ok(());
    }
    let info = info?;
    let mut out = format!(
        "{}: bus running (clients on {})\n",
        info.host, info.client_url
    );
    let prev = agent_bus::previous_hosts(cfg.bus_dir());
    if !prev.is_empty() {
        out += &format!("  formerly: {} (agent bus rename)\n", prev.join(", "));
    }
    if !info.leaf_addr.is_empty() {
        out += &format!("  hub, accepting peer links on {}\n", info.leaf_addr);
    }
    out += &format!(
        "  linked peers: {}; trusted: {}\n",
        info.linked_peers,
        info.trusted.join(", ")
    );
    if !info.one_way.is_empty() {
        out += &format!(
            "  one-way (the others reach it, it reaches none of them): {}\n",
            info.one_way.join(", ")
        );
    }
    let loose = one_way_not_applied(ctx, &info.one_way);
    if !loose.is_empty() {
        out += &format!(
            "  WARNING: set one-way, but the running bus gives it full access: {} (agent bus restart, with a current agent-busd)\n",
            loose.join(", ")
        );
    }
    if !info.remote_ops_mode.is_empty() {
        out += &format!(
            "  remote ops allowed: {} ({})\n",
            info.remote_ops_mode,
            info.remote_ops.join(", ")
        );
    } else {
        out += &format!("  remote ops allowed: {}\n", info.remote_ops.join(", "));
    }
    if let Some(line) = left_out_ops(&info.remote_ops) {
        out += &line;
    }
    out += &format!("  task store: {}\n", task_store_status_label(&info));
    out += &format!(
        "  non-agent namespaces: {}\n",
        if info.non_agent_namespaces {
            "on"
        } else {
            "off (agents only)"
        }
    );
    let control_label = control_status_label(&info).to_string();
    let stream_sock = if info.stream_socket.is_empty() {
        default_stream_socket
    } else {
        info.stream_socket
    };
    if info.stream_serving {
        out += &format!(
            "  stream: serving ({stream_sock}; {})\n",
            bus_stream::format_stream_counts(&info.stream_counts)
        );
    } else {
        out += &format!("  stream: stopped ({stream_sock})\n");
    }
    out += &format!(
        "  data plane: {}\n",
        format_data_plane_status(&info.data_plane)
    );
    let control_sock = if info.control_socket.is_empty() {
        default_control_socket
    } else {
        info.control_socket
    };
    out += &format!("  control: {control_label} ({control_sock})\n");
    if !info.install_watcher_status.is_empty() {
        out += &format!("  install watcher: {}\n", info.install_watcher_status);
    }
    if !info.reconciler_status.is_empty() {
        out += &format!("  reconciler: {}\n", info.reconciler_status);
    }
    if !info.version_funnel_status.is_empty() {
        out += &format!("  version funnel: {}\n", info.version_funnel_status);
    }
    if !info.store_backstop_status.is_empty() {
        out += &format!("  store backstop: {}\n", info.store_backstop_status);
    }
    if !info.config_watcher_status.is_empty() {
        out += &format!("  config watcher: {}\n", info.config_watcher_status);
    }
    if let Some(unit) = bus_service::running_unit(ctx) {
        out += &format!("  run by systemd unit {unit} (agent bus service)\n");
    }
    if let Some((pid, exe)) = stale_busd_binary(std::path::Path::new(&cfg.bus_dir())) {
        out += &format!(
            "  warning: agent-busd (pid {pid}) is running a deleted binary ({exe}); run `agent bus restart`\n"
        );
    }
    let ssh = ssh_by_peer(ctx);
    if !ssh.is_empty() {
        let dests: Vec<String> = ssh.iter().map(|(h, d)| format!("{h} → {d}")).collect();
        out += &format!("  ssh (agent bus ssh): {}\n", dests.join(", "));
    }
    ctx.write_out(&out)
}

pub(crate) fn format_data_plane_status(dp: &BusDataPlaneStatus) -> String {
    if !dp.enabled {
        if !dp.error.is_empty() {
            return format!("failed ({})", dp.error);
        }
        return "disabled".to_string();
    }
    let role = if dp.listening {
        if dp.listen_addr.is_empty() {
            "listening".to_string()
        } else {
            format!("listening on {}", dp.listen_addr)
        }
    } else {
        "outbound-only".to_string()
    };
    let mut parts = vec![
        role,
        format!("conns: {}", dp.active_conns),
        format!(
            "streams: {} ({} in, {} out)",
            dp.active_streams, dp.active_streams_in, dp.active_streams_out
        ),
    ];
    if dp.active_channels > 0 || dp.active_listeners > 0 {
        parts.push(format!(
            "channels: {} ({} in, {} out); listeners: {}",
            dp.active_channels, dp.active_channels_in, dp.active_channels_out, dp.active_listeners
        ));
    }
    parts.push(format!("fallbacks: {}", dp.fallback_count));
    if !dp.udp_failed_peers.is_empty() {
        let failed: Vec<String> = dp
            .udp_failed_peers
            .iter()
            .map(|(h, r)| format!("{h} ({r})"))
            .collect();
        parts.push(format!("udp_failed: {}", failed.join(", ")));
    }
    format!("enabled ({})", parts.join("; "))
}
