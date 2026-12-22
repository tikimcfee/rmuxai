//! `agent bus`, `agent bus init`, `agent bus export`, `agent bus trust`, `agent bus run`, `agent bus start`, `agent bus stop`, `agent bus status` (Go: internal/cli/bus.go).
//!
//! `bus run` doesn't hold the bus's router itself: it runs `agent-busd` (the
//! Zenoh router, crates/agent-busd) as a child (agent_bus::start_daemon),
//! connects to it as a local client on its unix socket, and serves the RPC
//! ops and the local status key over that session.

use std::cell::RefCell;
use std::collections::{BTreeMap, HashMap};
use std::ffi::OsStr;
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd};
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicI32, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

use agent_base::gostd::time::format_duration;
use agent_base::gostd::{filepath, os};
use agent_base::util::{ExitWatch, shell_quote, wait_exits};
use agent_bus::{Conn, DaemonConfig, Identity};
use agent_store::gojson;
use clap::ArgAction;
use serde::{Deserialize, Deserializer, Serialize};

use super::bus_identity::{
    BusOpsSource, BusSettings, bus_settings_path, check_bus_settings_from,
    clean_parsed_remote_ops, load_bus_settings, parse_dp_gso_value,
    parse_non_agent_namespaces_value, parse_task_store_value, save_bus_settings,
    validate_dp_listen, validate_dp_port, warn_practice_store_missing_op,
    warn_task_store_missing_op,
};
use super::command::{ArgRule, Def, Doc};
use super::remote::trusted_hosts;
use super::root::Ctx;
use super::ssh::ssh_dest_for;

#[path = "bus_macos.rs"]
mod bus_macos;

/// The termd session `agent bus start` runs the bus in.
pub const BUS_SESSION: &str = "rmux-bus";

thread_local! {
    /// A test's own name for the bus session, to stay clear of a real bus
    /// (Go: tests assigning busSession).
    static TEST_BUS_SESSION: RefCell<Option<String>> = const { RefCell::new(None) };
}

/// The termd session `agent bus start` runs the bus in (Go: busSession).
pub fn bus_session() -> String {
    TEST_BUS_SESSION
        .with(|s| s.borrow().clone())
        .unwrap_or_else(|| BUS_SESSION.to_string())
}

/// Renames the bus session for this test's thread.
#[cfg(test)]
pub fn set_test_bus_session(name: Option<&str>) {
    TEST_BUS_SESSION.with(|s| *s.borrow_mut() = name.map(str::to_string));
}

// `agent bus`

pub const DOC: Doc = Doc {
    use_line: "bus",
    short: "Run and pair this host's agent bus",
    long: r#"The agent bus links hosts, so "name@host" commands, status events, and
"agent wait" work across machines. Each host runs one bus; one host (the hub)
accepts links from the others.

Pairing works like SSH keys: each host has its own TLS key and certificate, and
trusts a peer by installing the peer's public bundle. Nothing secret is copied.

  # on both hosts
  agent bus init                          # the hub adds: --url tls://<hub>:7422
  # exchange the printed .pub.json files (e.g. with scp), then on each host
  agent bus trust <peer>.pub.json
  # start: the hub listens for peers, the others connect to it
  agent bus start --listen 0.0.0.0:7422   # hub
  agent bus start                         # other hosts

Peers may only call the ops in --remote-ops on this host (default: every
op). With keys, spawn and resume among them, a linked host can type into
terminals here and start processes as this user (agent keys --host,
agent spawn name@<this host>, agent resume name@<this host>); with
cleanup, it can stop agents here (agent cleanup name@<this host>). A
shorter list narrows what peers may call, e.g. without those four:
--remote-ops status,capture,send,respond,logs,fleet,manage,roster,state.

Changing trust:

  agent bus untrust <peer>       # drop a peer; restarts the bus
  agent bus rename <new-name>    # rename this host, keeping its key,
                                 # and print what each peer runs:
  agent bus trust <new>.pub.json --renames <old>
  agent bus restart              # apply a trust, with the same settings

Coming back after a reboot (Linux):

  agent bus service install      # a systemd user unit runs the bus from boot

The bus reads trust when it starts, so a change applies when it restarts.

Only reaching other hosts needs a bus: everything on one host works without."#,
    example: r#"  agent bus status
  agent bus init && agent bus start
  agent bus untrust old-laptop
  agent bus rename studio"#,
    args: ArgRule::Any,
    ..Doc::DEFAULT
};

pub fn def() -> Def {
    Def::group(
        &DOC,
        vec![
            bus_init_def(),
            bus_export_def(),
            bus_trust_def(),
            bus_run_def(),
            bus_start_def(),
            bus_stop_def(),
            bus_status_def(),
            super::bus_identity::bus_untrust_def(),
            super::bus_identity::bus_rename_def(),
            super::bus_identity::bus_reissue_def(),
            super::bus_identity::bus_restart_def(),
            super::ssh::bus_ssh_def(),
            super::bus_service::def(),
            super::bus_announce::bus_announce_def(),
            super::bus_probe::bus_probe_def(),
            bus_ops_def(),
        ],
    )
}

// `agent bus ops`

pub const BUS_OPS: Doc = Doc {
    use_line: "ops",
    short: "List the bus ops this build serves by default",
    long: r#"Ops prints the bus RPC/stream operations compiled into this binary,
without contacting a running bus:

- plain output lists the default served ops, one per line;
- --json prints {"ops": [...], "default_remote_ops": [...]}
  from the bus contract's single list of ops so scripts can check what this
  build serves without parsing help text."#,
    example: r#"  agent bus ops
  agent bus ops --json"#,
    args: ArgRule::None,
    ..Doc::DEFAULT
};

/// The flags and arguments of `agent bus ops`.
#[derive(clap::Args, Debug, Clone)]
pub struct BusOpsArgs {
    #[arg(long = "json", help = "Output served bus ops as JSON")]
    pub json: bool,
    /// The positional arguments, checked against BUS_OPS.args.
    #[arg(hide = true)]
    pub args: Vec<String>,
}

pub fn bus_ops_def() -> Def {
    leaf!(BUS_OPS, BusOpsArgs, run_bus_ops)
}

#[derive(Serialize)]
struct BusOpsJson {
    ops: &'static [&'static str],
    default_remote_ops: &'static [&'static str],
}

pub fn run_bus_ops(ctx: &Ctx, args: &BusOpsArgs) -> anyhow::Result<()> {
    if args.json {
        return ctx.print_json(&BusOpsJson {
            ops: agent_bus::ALL_OPS,
            default_remote_ops: agent_bus::DEFAULT_REMOTE_OPS,
        });
    }
    let mut out = String::new();
    for op in agent_bus::DEFAULT_REMOTE_OPS {
        out.push_str(op);
        out.push('\n');
    }
    ctx.write_out(&out)
}

// `agent bus init`

pub const BUS_INIT: Doc = Doc {
    use_line: "init",
    short: "Create this host's bus key and certificate",
    example: r#"  agent bus init
  agent bus init --url tls://hub.example:7422   # on the hub"#,
    args: ArgRule::None,
    ..Doc::DEFAULT
};

/// The flags and arguments of `agent bus init`.
#[derive(clap::Args, Debug, Clone)]
pub struct BusInitArgs {
    #[arg(
        long = "url",
        value_name = "string",
        default_value = "",
        help = "Where this host accepts peer links, if it is the hub (tls://host:7422)"
    )]
    pub url: String,
    /// The positional arguments, checked against BUS_INIT.args.
    #[arg(hide = true)]
    pub args: Vec<String>,
}

pub fn bus_init_def() -> Def {
    leaf!(BUS_INIT, BusInitArgs, run_bus_init)
}

pub fn run_bus_init(ctx: &Ctx, args: &BusInitArgs) -> anyhow::Result<()> {
    let cfg = ctx.cfg();
    if bus_set_up(ctx) {
        anyhow::bail!(
            "this host ({}) already has a bus identity in {}: agent bus export prints its public bundle",
            cfg.host,
            cfg.bus_dir()
        );
    }
    let id = agent_bus::init_identity(cfg.bus_dir(), &cfg.host)?;
    let path = write_bundle(ctx, &id, &args.url)?;
    ctx.write_out(&format!(
        "Created bus identity for host {} in {}\nPublic bundle: {path}\n  certificate pin {}\nCopy it to each peer and run `agent bus trust` there.\n",
        agent_base::gostd::strconv::quote(&cfg.host),
        cfg.bus_dir(),
        id.cert_sha
    ))
}

// `agent bus export`

pub const BUS_EXPORT: Doc = Doc {
    use_line: "export",
    short: "Print this host's public bundle",
    example: r#"  agent bus export > hub.pub.json
  agent bus export --url tls://hub.example:7422"#,
    args: ArgRule::None,
    ..Doc::DEFAULT
};

/// The flags and arguments of `agent bus export`.
#[derive(clap::Args, Debug, Clone)]
pub struct BusExportArgs {
    #[arg(
        long = "url",
        value_name = "string",
        default_value = "",
        help = "Where this host accepts peer links, if it is the hub (tls://host:7422)"
    )]
    pub url: String,
    /// The positional arguments, checked against BUS_EXPORT.args.
    #[arg(hide = true)]
    pub args: Vec<String>,
}

pub fn bus_export_def() -> Def {
    leaf!(BUS_EXPORT, BusExportArgs, run_bus_export)
}

pub fn run_bus_export(ctx: &Ctx, args: &BusExportArgs) -> anyhow::Result<()> {
    let cfg = ctx.cfg();
    let id = agent_bus::load_identity(cfg.bus_dir(), &cfg.host)?;
    ctx.write_out(&bundle_json(&id, &args.url)?)
}

// `agent bus trust`

pub const BUS_TRUST: Doc = Doc {
    use_line: "trust <bundle.json | ->",
    short: "Trust a peer host's public bundle",
    long: r#"Trust installs a peer's public bundle (from its "agent bus init",
"agent bus export" or "agent bus rename"). Check the certificate pin it
prints against the peer's own output before relying on the link.
Re-trusting a host replaces its bundle. Restart the bus to apply: agent
bus restart.

A peer renamed with "agent bus rename" keeps its key: trust its new
bundle with --renames <old name>. That checks the bundle has the old
name's certificate pin, replaces the old bundle, rewrites this
host's references to the old name (its agents' spawned_by, friction
links, its ssh destination), keeps the old name as an alias, and restarts
the bus (--no-restart skips that)."#,
    example: r#"  agent bus trust hub.pub.json
  agent bus trust - < hub.pub.json
  agent bus trust new-name.pub.json --renames old-name"#,
    args: ArgRule::Exact(1),
    ..Doc::DEFAULT
};

/// The flags and arguments of `agent bus trust`.
#[derive(clap::Args, Debug, Clone)]
pub struct BusTrustArgs {
    #[arg(long = "no-restart", help = "With --renames: don't restart the bus")]
    pub no_restart: bool,
    #[arg(
        long = "renames",
        value_name = "string",
        default_value = "",
        help = "The peer's former name: its bundle has the same key under a new name (agent bus rename)"
    )]
    pub renames: String,
    /// The positional arguments, checked against BUS_TRUST.args.
    #[arg(hide = true)]
    pub args: Vec<String>,
}

pub fn bus_trust_def() -> Def {
    leaf!(BUS_TRUST, BusTrustArgs, super::bus_identity::run_bus_trust)
}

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
        default_values = agent_bus::DEFAULT_REMOTE_OPS,
        help = "Ops peers may call on this host",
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

/// Saves this host's public bundle next to its identity.
pub fn write_bundle(ctx: &Ctx, id: &Identity, url: &str) -> anyhow::Result<String> {
    let data = bundle_json(id, url)?;
    let path = filepath::join(&[&ctx.cfg().bus_dir(), &format!("{}.pub.json", id.host)]);
    os::write_file(&path, data.as_bytes(), 0o644)?;
    Ok(path)
}

/// This host's public bundle as "agent bus trust" reads it (Go:
/// json.MarshalIndent, with a newline).
fn bundle_json(id: &Identity, url: &str) -> anyhow::Result<String> {
    let data = serde_json::to_string_pretty(&id.public_bundle(url))?;
    Ok(gojson::escape_html(&data) + "\n")
}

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
    ops.iter().any(|o| o == agent_bus::OP_STREAM)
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
    #[serde(default, deserialize_with = "null_as_empty")]
    pub remote_ops: Vec<String>,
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
            remote_ops: Vec::new(),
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

/// Process-wide non-blocking self-pipe used by [`on_stop_signal`] so `SIGINT`
/// and `SIGTERM` wake `serve_bus`'s `poll(2)` immediately without polling.
/// Kept open for process lifetime so the signal handler can never race `close`
/// or raise `SIGPIPE`.
struct SignalPipe {
    rd: OwnedFd,
    wr: OwnedFd,
}

static SIGNAL_PIPE: OnceLock<SignalPipe> = OnceLock::new();

/// Set when SIGINT or SIGTERM arrives: bus run stops.
static STOP_SIGNALED: AtomicBool = AtomicBool::new(false);

/// Write end of [`SIGNAL_PIPE`], published once the pipe is initialized.
static STOP_SIGNAL_WR: AtomicI32 = AtomicI32::new(-1);

#[cfg(target_os = "linux")]
unsafe fn errno_ptr() -> *mut libc::c_int {
    // SAFETY: `__errno_location` returns the calling thread's errno slot and is
    // async-signal-safe on Linux (glibc and musl).
    unsafe { libc::__errno_location() }
}

#[cfg(target_os = "macos")]
unsafe fn errno_ptr() -> *mut libc::c_int {
    // SAFETY: `__error` returns the calling thread's errno slot and is
    // async-signal-safe on macOS.
    unsafe { libc::__error() }
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
pub(super) fn save_errno() -> libc::c_int {
    // SAFETY: reading this thread's errno is async-signal-safe.
    unsafe { *errno_ptr() }
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
pub(super) fn restore_errno(saved: libc::c_int) {
    // SAFETY: restoring this thread's errno is async-signal-safe.
    unsafe {
        *errno_ptr() = saved;
    }
}

#[cfg(not(any(target_os = "linux", target_os = "macos")))]
pub(super) fn save_errno() -> libc::c_int {
    0
}

#[cfg(not(any(target_os = "linux", target_os = "macos")))]
pub(super) fn restore_errno(_saved: libc::c_int) {}

fn write_stop_signal_byte(fd: RawFd) {
    let saved = save_errno();
    if fd >= 0 {
        let byte = [1u8];
        // SAFETY: `write(2)` is POSIX async-signal-safe; `fd` is non-blocking
        // and held open for the lifetime of the process by `SIGNAL_PIPE`.
        unsafe {
            let _ = libc::write(fd, byte.as_ptr().cast::<libc::c_void>(), 1);
        }
    }
    restore_errno(saved);
}

extern "C" fn on_stop_signal(_sig: libc::c_int) {
    let saved = save_errno();
    STOP_SIGNALED.store(true, Ordering::SeqCst);
    write_stop_signal_byte(STOP_SIGNAL_WR.load(Ordering::Acquire));
    restore_errno(saved);
}

/// Makes SIGINT and SIGTERM set STOP_SIGNALED and write to the self-pipe
/// instead of killing the process (Go: signal.NotifyContext(ctx, os.Interrupt,
/// syscall.SIGTERM)).
fn notify_stop_signals() {
    // SAFETY: installing a handler that only stores to an atomic and writes
    // one byte to a process-lifetime non-blocking pipe.
    unsafe {
        let mut sa: libc::sigaction = std::mem::zeroed();
        sa.sa_sigaction = on_stop_signal as *const () as libc::sighandler_t;
        libc::sigemptyset(&mut sa.sa_mask);
        libc::sigaction(libc::SIGINT, &sa, std::ptr::null_mut());
        libc::sigaction(libc::SIGTERM, &sa, std::ptr::null_mut());
    }
}

fn make_nonblocking_pipe() -> std::io::Result<(OwnedFd, OwnedFd)> {
    let mut fds = [0 as libc::c_int; 2];
    #[cfg(target_os = "linux")]
    {
        // SAFETY: `pipe2` initializes both descriptors on success.
        if unsafe { libc::pipe2(fds.as_mut_ptr(), libc::O_CLOEXEC | libc::O_NONBLOCK) } < 0 {
            return Err(std::io::Error::last_os_error());
        }
        // SAFETY: both descriptors are freshly created and owned.
        Ok(unsafe { (OwnedFd::from_raw_fd(fds[0]), OwnedFd::from_raw_fd(fds[1])) })
    }
    #[cfg(not(target_os = "linux"))]
    {
        // SAFETY: `pipe` initializes both descriptors on success.
        if unsafe { libc::pipe(fds.as_mut_ptr()) } < 0 {
            return Err(std::io::Error::last_os_error());
        }
        // SAFETY: both descriptors are freshly created and owned.
        let rd = unsafe { OwnedFd::from_raw_fd(fds[0]) };
        let wr = unsafe { OwnedFd::from_raw_fd(fds[1]) };
        for fd in [rd.as_raw_fd(), wr.as_raw_fd()] {
            // SAFETY: setting FD_CLOEXEC and O_NONBLOCK on descriptors we own.
            unsafe {
                if libc::fcntl(fd, libc::F_SETFD, libc::FD_CLOEXEC) < 0 {
                    return Err(std::io::Error::last_os_error());
                }
                let flags = libc::fcntl(fd, libc::F_GETFL);
                if flags < 0 || libc::fcntl(fd, libc::F_SETFL, flags | libc::O_NONBLOCK) < 0 {
                    return Err(std::io::Error::last_os_error());
                }
            }
        }
        Ok((rd, wr))
    }
}

/// Event-driven stop handle for [`serve_bus`]: wakes `poll(2)` immediately on
/// `SIGINT`/`SIGTERM` ([`BusStop::for_signals`]) or programmatic cancellation
/// ([`BusStop::new`] + [`BusStop::stop`]), with zero idle polling.
pub struct BusStop {
    kind: BusStopKind,
}

enum BusStopKind {
    Signals {
        rd: RawFd,
    },
    Manual {
        stopped: AtomicBool,
        rx: UnixStream,
        tx: Mutex<Option<UnixStream>>,
    },
}

impl BusStop {
    /// Creates a manual stop handle for tests; calling [`BusStop::stop`] wakes
    /// [`serve_bus`] immediately.
    pub fn new() -> anyhow::Result<Self> {
        let (rx, tx) = UnixStream::pair()?;
        rx.set_nonblocking(true)?;
        tx.set_nonblocking(true)?;
        Ok(Self {
            kind: BusStopKind::Manual {
                stopped: AtomicBool::new(false),
                rx,
                tx: Mutex::new(Some(tx)),
            },
        })
    }

    /// Installs `SIGINT`/`SIGTERM` handlers backed by a process-wide
    /// async-signal-safe self-pipe and returns a stop handle watching it.
    pub fn for_signals() -> anyhow::Result<Self> {
        let pipe = match SIGNAL_PIPE.get() {
            Some(p) => p,
            None => {
                let (rd, wr) = make_nonblocking_pipe()?;
                let _ = SIGNAL_PIPE.set(SignalPipe { rd, wr });
                SIGNAL_PIPE.get().expect("SIGNAL_PIPE just initialized")
            }
        };
        STOP_SIGNAL_WR.store(pipe.wr.as_raw_fd(), Ordering::Release);
        notify_stop_signals();
        Ok(Self {
            kind: BusStopKind::Signals {
                rd: pipe.rd.as_raw_fd(),
            },
        })
    }

    pub fn is_stopped(&self) -> bool {
        match &self.kind {
            BusStopKind::Signals { .. } => STOP_SIGNALED.load(Ordering::SeqCst),
            BusStopKind::Manual { stopped, .. } => stopped.load(Ordering::SeqCst),
        }
    }

    /// Triggers a manual stop handle (idempotent, never raises `SIGPIPE`).
    pub fn stop(&self) {
        if let BusStopKind::Manual { stopped, tx, .. } = &self.kind {
            stopped.store(true, Ordering::SeqCst);
            // Closing the peer socket makes `rx` immediately readable (EOF/POLLHUP).
            tx.lock().unwrap().take();
        }
    }

    fn poll_fd(&self) -> RawFd {
        match &self.kind {
            BusStopKind::Signals { rd } => *rd,
            BusStopKind::Manual { rx, .. } => rx.as_raw_fd(),
        }
    }

    fn drain(&self) {
        if let BusStopKind::Signals { rd } = &self.kind {
            let mut buf = [0u8; 64];
            // SAFETY: `rd` is a non-blocking pipe owned by `SIGNAL_PIPE`.
            while unsafe { libc::read(*rd, buf.as_mut_ptr().cast(), buf.len()) } > 0 {}
        }
    }
}

fn wait_stop_or_exit(stop: &BusStop, exit_fd: RawFd) {
    let mut fds = [
        libc::pollfd {
            fd: stop.poll_fd(),
            events: libc::POLLIN,
            revents: 0,
        },
        libc::pollfd {
            fd: exit_fd,
            events: libc::POLLIN,
            revents: 0,
        },
    ];
    // SAFETY: `fds` references valid open descriptors owned by `stop` and caller.
    let rc = unsafe { libc::poll(fds.as_mut_ptr(), fds.len() as libc::nfds_t, -1) };
    if rc > 0 && fds[0].revents != 0 {
        stop.drain();
    }
}

fn wait_stop_bounded(stop: &BusStop, max_wait: Duration) {
    let deadline = Instant::now() + max_wait;
    while !stop.is_stopped() {
        let left = deadline.saturating_duration_since(Instant::now());
        if left.is_zero() {
            return;
        }
        let mut pfd = libc::pollfd {
            fd: stop.poll_fd(),
            events: libc::POLLIN,
            revents: 0,
        };
        let ms = libc::c_int::try_from(left.as_millis().max(1)).unwrap_or(libc::c_int::MAX);
        // SAFETY: `pfd` references `stop`'s open descriptor.
        let rc = unsafe { libc::poll(&mut pfd, 1, ms) };
        if rc > 0 {
            stop.drain();
            return;
        }
        if rc == 0 {
            return;
        }
        if std::io::Error::last_os_error().raw_os_error() != Some(libc::EINTR) {
            return;
        }
    }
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
        task_store_wanted && args.remote_ops.iter().any(|o| o == agent_bus::OP_TASKS);
    let data_dir = std::path::PathBuf::from(agent_base::gostd::filepath::dir(&cfg.database_path));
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
    let practice_allowed = args.remote_ops.iter().any(|o| o == agent_bus::OP_PRACTICE);
    let serve_practice = practice_source_configured && practice_allowed;
    // Check all bus Unix socket path lengths up front (`bus.sock`,
    // `stream.sock`, `control.sock`) so an overlong data dir fails immediately
    // with a clear error instead of Zenoh's bare SUN_LEN (frictions #80, #101).
    let (stream_path, control_path) =
        check_bus_dir_socket_paths(std::path::Path::new(&cfg.bus_dir()))?;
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
    // On macOS the daemon spawns agent-busd as its own responsible process
    // when it can hold the Local Network permission (Go: runBusDisclaimed,
    // for the agent binary itself), and agent-busd watches this process
    // (Go: watchBusParent).
    let d = Arc::new(agent_bus::start_daemon_with_dp(
        DaemonConfig {
            dir: cfg.bus_dir().into(),
            host: host.clone(),
            leaf_listen: args.listen.clone(),
            remote_ops: Some(args.remote_ops.clone()),
            busd_path: busd.clone(),
        },
        daemon_dp,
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
    let (store_backstop, store_watcher, store_backstop_status) =
        match agent_store::StoreSeqReader::open(&db_path) {
            Ok(seq_reader) => {
                let seq_reader = Arc::new(seq_reader);
                let (backstop, store_wake) = agent_bus::StoreBackstop::new(Arc::new(move || {
                    super::store_watch::read_bus_snapshot(&seq_reader)
                }));
                match super::store_watch::StoreFileWatcher::start(&db_path, store_wake) {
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
                        (
                            None,
                            None,
                            super::store_watch::StoreBackstopStatus::stopped(reason),
                        )
                    }
                }
            }
            Err(e) => {
                let reason = format!("{e:#}");
                eprintln!("agent bus: store backstop seq reader not started: {reason}");
                (
                    None,
                    None,
                    super::store_watch::StoreBackstopStatus::stopped(reason),
                )
            }
        };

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
    let restart_ctrl = super::bus_restart::RestartController::new(
        host.clone(),
        nc.clone(),
        ctx.share()?,
        super::bus_gone::stderr_log(),
    );
    let serves_stream = remote_ops_serves_stream(&args.remote_ops);
    ctx.service()?.set_remote_ops(args.remote_ops.clone());
    let dp_nudge_handler: agent_service::DpNudgeFn = {
        let bus_dir = std::path::PathBuf::from(cfg.bus_dir());
        let own_host = host.clone();
        Box::new(move |rpc_ctx, req| {
            let Some(caller) = rpc_ctx.caller() else {
                anyhow::bail!("dp_nudge requires a bus-verified caller");
            };
            super::bus_stream::handle_dp_nudge(
                &bus_dir,
                &own_host,
                dp_enabled,
                effective_dp_port,
                &caller.host,
                req,
            )
        })
    };
    let handler = Arc::new(
        super::remote_ops::bus_handler_with_restart_version_ns_and_dp(
            ctx,
            Some(Arc::clone(&restart_ctrl)),
            Some(Arc::clone(&host_ver)),
            Some(super::manage::StreamServing {
                stream: serves_stream,
                non_agent_namespaces: serve_non_agent_namespaces,
            }),
            Some(dp_nudge_handler),
        )?,
    );
    let served_ops: Vec<&str> = agent_bus::ALL_OPS
        .iter()
        .copied()
        .filter(|&op| {
            (op != agent_bus::OP_TASKS || serve_tasks)
                && (op != agent_bus::OP_PRACTICE || practice_allowed)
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
    // Serve the generic credit-windowed bus byte stream on `<data dir>/bus/stream.sock`
    // alongside the bus, stopping cleanly when `serve_bus` stops.
    let stream_lock = super::bus_stream::stream_lock_path(std::path::Path::new(&cfg.bus_dir()));
    let stream_svc = Arc::clone(ctx.service()?);
    let serve_remote_transcript = args.remote_ops.iter().any(|o| o == agent_bus::OP_TRANSCRIPT);
    let stream_resolver: Arc<dyn agent_bus::ServiceResolver> = Arc::new(
        super::bus_stream::BusServiceResolver::new(
            host.clone(),
            serve_non_agent_namespaces,
            Arc::clone(&stream_svc),
        )
        .with_ctx_share(ctx.share()?)
        .with_serve_remote_transcript(serve_remote_transcript)
        .with_bus(nc.clone())
        .with_on_history(Arc::new(move || {
            stream_svc.publish_changed(agent_bus::CHANGED_HISTORY);
        })),
    );
    let stream_cfg = super::bus_stream::StreamServerConfig {
        own_host: host.clone(),
        bus_dir: std::path::PathBuf::from(cfg.bus_dir()),
        connect: ctx.bus_connector(),
        serve_target: serves_stream,
        resolver: Some(stream_resolver),
        open_timeout: super::bus_stream::DEFAULT_STREAM_OPEN_TIMEOUT,
    };
    let channel_audit = {
        let audit_svc = Arc::clone(ctx.service()?);
        let audit_store = Arc::clone(audit_svc.storage());
        let audit_host = host.clone();
        let audit_build = audit_svc.build_id().to_string();
        super::bus_stream::new_channel_audit_handler(
            audit_store,
            audit_host,
            audit_build,
            Some(Arc::new(move || {
                audit_svc.publish_changed(agent_bus::CHANGED_HISTORY);
            })),
        )
    };
    let stream_dp_cfg = super::bus_stream::StreamDpConfig {
        enabled: dp_enabled,
        is_hub: dp_is_hub,
        dp_port: effective_dp_port,
        channel_audit: Some(channel_audit),
        shared_caps: None,
    };
    let mut stream_server = match super::bus_stream::StreamServer::start_with_dp(
        &stream_path,
        Some(&stream_lock),
        stream_cfg,
        stream_dp_cfg,
    ) {
        Ok(s) => Some(s),
        Err(e) => {
            eprintln!(
                "agent bus: stream server not started on {}: {e:#}",
                stream_path.display()
            );
            None
        }
    };
    let stream_status = stream_server
        .as_ref()
        .map(super::bus_stream::StreamServer::status_handle);
    let stream_socket_str = stream_path.to_string_lossy().into_owned();
    // Serve local multiplexed fleet control (`control.sock`) alongside
    // `stream.sock`, dispatching local RPCs in-process through `rpc`, pushing
    // post-bump own-host events from `version_funnel.fanout()`, and
    // auto-clearing client focus on EOF.
    let control_lock = super::bus_control::control_lock_path(std::path::Path::new(&cfg.bus_dir()));
    let control_cfg = super::bus_control::ControlServerConfig {
        own_host: host.clone(),
        bus_dir: std::path::PathBuf::from(cfg.bus_dir()),
        default_termd_namespace: cfg.termd_namespace.clone(),
        stream_socket: stream_socket_str.clone(),
        data_socket: (dp_enabled && d.dp_error().is_empty())
            .then(|| agent_bus::dp::data_socket_path(std::path::Path::new(&cfg.bus_dir()))),
        nc: nc.clone(),
        rpc: Arc::clone(&rpc),
        host_ver: Arc::clone(&host_ver),
        funnel_fanout: version_funnel.fanout(),
        store: Arc::clone(ctx.store()?),
        service: Some(Arc::clone(ctx.service()?)),
        ctx_share: Some(ctx.share()?),
        serves_tasks: serve_tasks,
        max_event_out_bytes: super::bus_control::DEFAULT_MAX_CONTROL_EVENT_OUT_BYTES,
        #[cfg(test)]
        sock_sndbuf: None,
    };
    let mut control_server = match super::bus_control::ControlServer::start_with_lock(
        &control_path,
        Some(&control_lock),
        control_cfg,
    ) {
        Ok(s) => Some(s),
        Err(e) => {
            eprintln!(
                "agent bus: control server not started on {}: {e:#}",
                control_path.display()
            );
            None
        }
    };
    let control_status = control_server
        .as_ref()
        .map(super::bus_control::ControlServer::status_handle);
    let control_socket_str = control_path.to_string_lossy().into_owned();
    // Says this host's index answers other hosts (agent index search over the
    // bus): held while it runs, when peers may call index and the index
    // configuration names the pg store (Postgres itself isn't asked: a bus up
    // before its database still says so, and a search meanwhile gets an error).
    let mut serves_index = if args.remote_ops.iter().any(|o| o == agent_bus::OP_INDEX)
        && super::index_remote::serves_an_index()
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
    if serve_tasks {
        super::bus_outbox::OutboxWatcher::drain_local_at_start(
            &host,
            ctx.service()?,
            &super::bus_gone::stderr_log(),
        );
    }
    // Says this host serves the fleet task store (`OP_TASKS`): held while it
    // runs iff the same `serve_tasks` check declared the `tasks` queryable.
    let mut serves_tasks = if serve_tasks {
        Some(nc.declare_alive(&agent_bus::subject_serves(&host, agent_bus::OP_TASKS))?)
    } else {
        None
    };
    // Says this host is a practice store (`OP_PRACTICE` serves its snapshot):
    // held while it runs iff it has a source and `practice` is allowed.
    let mut serves_practice = if serve_practice {
        Some(nc.declare_alive(&agent_bus::subject_serves(&host, agent_bus::OP_PRACTICE))?)
    } else {
        None
    };
    // Agents whose terminal closes are recorded gone, one watcher per active
    // termd namespace. Followed from now for namespaces already running, and on
    // the first lifecycle or status event naming any namespace not yet followed
    // (a spawn starts a namespace): events, never an interval.
    let gone = super::bus_gone::GoneWatchers::new(
        &cfg.termd_namespace,
        Arc::clone(ctx.service()?),
        super::bus_gone::stderr_log(),
    );
    gone.ensure_all();
    let mut gone_triggers = Vec::new();
    {
        // A spawn may have started a termd (or a newer one): dial even one found too old.
        // A removal prunes any non-default namespace watcher that no longer has stored
        // agents, without starting a watcher on the removed agent's namespace.
        let gone = gone.clone();
        gone_triggers.push(nc.subscribe_callback(
            &agent_bus::subject_lifecycle(&host, "*"),
            move |m| match agent_bus::decode_agent_change(&m) {
                Ok(ev) => gone.handle_agent_change(&ev),
                Err(_) => gone.ensure_all(),
            },
        )?);
    }
    {
        let gone = gone.clone();
        gone_triggers.push(nc.subscribe_callback(
            &agent_bus::subject_all_status(&host),
            move |m| match agent_bus::decode_status_event(&m) {
                Ok(ev) => gone.ensure_agent(&ev.agent),
                Err(_) => gone.ensure_all(),
            },
        )?);
    }
    // HostView.termd_namespaces lists what stream serves: while it serves, a termd namespace
    // starting or stopping publishes changed{agents}, so its readers refetch.
    let _termd_ns_watch = if serves_stream {
        let (nc, host) = (nc.clone(), host.clone());
        super::bus_termd_ns::TermdNsWatcher::start(move |_| {
            super::root::publish_changed_on(&nc, &host, agent_bus::CHANGED_AGENTS, "termd");
        })
        .inspect_err(|e| eprintln!("agent bus: termd namespace watcher not started: {e:#}"))
        .ok()
    } else {
        None
    };
    // Event-driven install watcher: runs only while this host serves the fleet
    // task store (`serve_tasks`), verifying landed `rmuxai` tasks against each
    // host's running build on `Alive(up)`, task/source changes, and own host at start.
    let (installs, install_watcher_err) = if serve_tasks {
        let (w, err) = super::bus_installs::InstallWatcher::start_or_log(
            nc.clone(),
            Arc::clone(ctx.service()?),
            super::bus_gone::stderr_log(),
        );
        (w.map(Arc::new), err)
    } else {
        (None, None)
    };
    // Model-free task & fleet reconciler: runs only while this host serves
    // the fleet task store (`serve_tasks`), delivering one-shot check-in and
    // stall alerts over normal `send` and auto-clearing resolved keys.
    let (reconciler, reconciler_err) = if serve_tasks {
        let (r, err) = super::bus_reconcile::HubReconciler::start_or_log(
            nc.clone(),
            Arc::clone(ctx.service()?),
            super::bus_gone::stderr_log(),
        );
        (r.map(Arc::new), err)
    } else {
        (None, None)
    };
    // Event-driven practice cache watcher: runs on hosts that do not have a
    // local practice source configured, syncing snapshots from `serves/practice`
    // on liveliness and `CHANGED_PRACTICE` events (zero timers, zero disk writes
    // until a store host publishes a snapshot).
    let practice_watcher = if !practice_source_configured && !practice_config_corrupt {
        super::bus_practice::PracticeWatcher::start_or_log(
            nc.clone(),
            host.clone(),
            data_dir.clone(),
            super::bus_gone::stderr_log(),
        )
    } else {
        None
    };
    // Event-driven local task outbox delivery watcher: runs on every host
    // (hub drains locally on kicks; leaf drains over `OP_TASKS` on
    // `serves/tasks` liveliness put, start, and `outbox_appended` kicks).
    let outbox_watcher = if serve_tasks {
        super::bus_outbox::OutboxWatcher::start_hub_or_log(
            host.clone(),
            Arc::clone(ctx.service()?),
            super::bus_gone::stderr_log(),
        )
    } else {
        super::bus_outbox::OutboxWatcher::start_leaf_or_log(
            nc.clone(),
            host.clone(),
            Arc::clone(ctx.store()?),
            super::bus_gone::stderr_log(),
        )
    };
    if let (Some(control), Some(ow)) = (control_server.as_ref(), outbox_watcher.as_ref()) {
        control.set_outbox_kick(ow.kick_handle());
    }
    // Event-driven config file watcher: reloads `<data dir>/config.json` live
    // into the running bus without timers or polling. Disabled when the bus was
    // started with `--backend-config`, so data-dir edits cannot overwrite the
    // explicit file's settings.
    let (config_watcher, config_watcher_status) = if !ctx.globals.backend_config.is_empty() {
        (
            None,
            super::store_watch::ConfigWatcherStatus::disabled("--backend-config"),
        )
    } else {
        let status = super::store_watch::ConfigWatcherStatus::new_running();
        let data_dir_cfg = data_dir.to_string_lossy().into_owned();
        let svc_cfg = Arc::clone(ctx.service()?);
        let invalidate_cfg = Arc::clone(&invalidate_manage);
        let status_cb = status.clone();
        let log_cb = super::bus_gone::stderr_log();
        let initial_file_cfg = agent_base::config::load_from_data_dir_with_meta(&data_dir_cfg)
            .map(|l| l.config)
            .unwrap_or_else(|_| svc_cfg.config().clone());
        let reload_state = Arc::new(Mutex::new(super::store_watch::BusConfigReloadState::new(
            initial_file_cfg,
            ctx.changed("quiet").then_some(ctx.globals.quiet),
        )));
        let reload_state_cb = Arc::clone(&reload_state);
        let svc_post = Arc::clone(&svc_cfg);
        let data_dir_post = data_dir_cfg.clone();
        let inv_post = Arc::clone(&invalidate_cfg);
        let status_post = status.clone();
        let log_post = super::bus_gone::stderr_log();
        // Publish `changed{roster}` onto `nc` when `spawn.*` defaults change so
        // it flows through `HostVersionFunnel` (bumping `host_ver`, invalidating
        // manage cache, and pushing a stamped event to `control.sock` subscribers
        // and remote peers).
        let nc_spawn_cb = nc.clone();
        let host_spawn_cb = host.clone();
        let nc_spawn_post = nc.clone();
        let host_spawn_post = host.clone();
        match super::store_watch::ConfigFileWatcher::start(
            &data_dir,
            status.clone(),
            Arc::new(move || {
                super::store_watch::reload_bus_config(
                    &data_dir_cfg,
                    &svc_cfg,
                    &reload_state_cb,
                    invalidate_cfg.as_ref(),
                    Some(&|| {
                        super::root::publish_changed_on(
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
                super::store_watch::reload_bus_config(
                    &data_dir_post,
                    &svc_post,
                    &reload_state,
                    inv_post.as_ref(),
                    Some(&|| {
                        super::root::publish_changed_on(
                            &nc_spawn_post,
                            &host_spawn_post,
                            agent_bus::CHANGED_ROSTER,
                            "config",
                        );
                    }),
                    &status_post,
                    log_post.as_ref(),
                );
                (Some(w), status)
            }
            Err(e) => {
                let reason = format!("{e:#}");
                eprintln!(
                    "agent bus: config watcher not started for {}: {reason}",
                    data_dir.display()
                );
                (
                    None,
                    super::store_watch::ConfigWatcherStatus::stopped(reason),
                )
            }
        }
    };
    let info = {
        let d = Arc::clone(&d);
        let (host, trusted) = (host.clone(), trusted.clone());
        let (remote_ops, listen) = (args.remote_ops.clone(), args.listen.clone());
        let host_ver_info = Arc::clone(&host_ver);
        let funnel_status_info = version_funnel_status.clone();
        let store_backstop_info = store_backstop_status.clone();
        let config_watcher_info = config_watcher_status.clone();
        let installs_ref = installs.as_ref().map(Arc::clone);
        let install_err = install_watcher_err.clone();
        let reconciler_ref = reconciler.as_ref().map(Arc::clone);
        let rec_err = reconciler_err.clone();
        let stream_handle = stream_status.clone();
        let stream_sock = stream_socket_str.clone();
        let control_handle = control_status.clone();
        let control_sock = control_socket_str.clone();
        let dp_sock_info = agent_bus::dp::dp_socket_path(std::path::Path::new(&cfg.bus_dir()));
        let dp_startup_err_info = d.dp_error().to_string();
        let dp_listen_info = args.dp_listen.clone();
        let dp_edge_info = args.dp_edge;
        let dp_gso_info = dp_gso_setting.clone();
        let dp_disabled_info = args.dp_disabled;
        move || {
            let (bus_instance, current_host_ver) = host_ver_info.snapshot();
            let version_funnel_status = funnel_status_info.label();
            let store_backstop_status = store_backstop_info.label();
            let config_watcher_status = config_watcher_info.label();
            let install_watcher_status = match (&installs_ref, &install_err) {
                (Some(w), _) => w.status_label(),
                (None, Some(err)) => format!("stopped: {err}"),
                (None, None) => String::new(),
            };
            let reconciler_status = match (&reconciler_ref, &rec_err) {
                (Some(r), _) => r.status_label(),
                (None, Some(err)) => format!("stopped: {err}"),
                (None, None) => String::new(),
            };
            let (stream_serving, stream_counts) = match &stream_handle {
                Some(h) => (h.is_serving(), h.counts()),
                None => (false, agent_bus::StreamCounts::default()),
            };
            let (control_serving, control_status) = match &control_handle {
                Some(h) => (h.is_serving(), h.status_label()),
                None => (false, "stopped".to_string()),
            };
            let data_plane = if dp_enabled {
                match agent_bus::dp::DpIpcClient::status(&dp_sock_info) {
                    Ok(stats) => BusDataPlaneStatus::from_stats(stats),
                    Err(e) => BusDataPlaneStatus {
                        error: if !dp_startup_err_info.is_empty() {
                            dp_startup_err_info.clone()
                        } else {
                            format!("dp.sock unreachable: {e:#}")
                        },
                        ..BusDataPlaneStatus::default()
                    },
                }
            } else {
                BusDataPlaneStatus::default()
            };
            BusInfo {
                host: host.clone(),
                bus_instance,
                host_ver: current_host_ver,
                client_url: d.client_url().to_string(),
                leaf_addr: d.leaf_addr().to_string(),
                linked_peers: d.linked_peers() as i64,
                trusted: trusted.clone(),
                remote_ops: remote_ops.clone(),
                listen: listen.clone(),
                task_store: serve_tasks,
                task_store_setting,
                non_agent_namespaces: serve_non_agent_namespaces,
                non_agent_namespaces_setting,
                dp_listen: dp_listen_info.clone(),
                dp_port_setting,
                dp_edge: dp_edge_info,
                dp_gso: dp_gso_info.clone(),
                dp_disabled: dp_disabled_info,
                install_watcher_status,
                reconciler_status,
                version_funnel_status,
                store_backstop_status,
                config_watcher_status,
                stream_socket: stream_sock.clone(),
                stream_serving,
                stream_counts,
                data_plane,
                control_socket: control_sock.clone(),
                control_serving,
                control_status,
            }
        }
    };
    let (mut status_sub, mut alive) = match (|| -> anyhow::Result<_> {
        let mut status_sub = nc.serve(&agent_bus::subject_local(&host, "bus"), move |m| {
            if let Ok(data) = serde_json::to_vec(&info()) {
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
    let active_bus_settings = BusSettings {
        listen: args.listen.clone(),
        remote_ops: args.remote_ops.clone(),
        task_store: task_store_setting,
        non_agent_namespaces: non_agent_namespaces_setting,
        dp_listen: args.dp_listen.clone(),
        dp_port: dp_port_setting,
        dp_edge: args.dp_edge,
        dp_gso: dp_gso_setting,
        dp_disabled: args.dp_disabled,
    };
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

// `agent bus start`

pub const BUS_START: Doc = Doc {
    use_line: "start",
    short: "Start the bus in the background (session rmux-bus)",
    long: r#"Start runs the bus in background session rmux-bus.

It saves the --listen, --remote-ops, --task-store and
--non-agent-namespaces it starts with (in bus/settings.json), and a
later start without them uses the saved ones: on the hub, agent bus
start after a reboot listens for peers again, and peers may call the
same ops. The task store role (--task-store on|off) defaults to on when
--listen is set (the hub) and off on leaves. Non-agent termd namespaces
(--non-agent-namespaces on|off: rs-stage, default, etc. over
stream) default to on; agents is always served. A flag given
changes just that setting, and is saved. agent bus restart takes the
same flags."#,
    example: r#"  agent bus start
  agent bus start --listen 0.0.0.0:7422   # on the hub, once; saved after
  agent bus start --task-store on         # serve the fleet task store on this host
  agent bus start --non-agent-namespaces off  # serve only the agents namespace over stream
  agent bus start --remote-ops status,capture,send,respond,logs,fleet,manage,roster,state   # narrowed: no keys, spawn, resume or cleanup"#,
    args: ArgRule::None,
    ..Doc::DEFAULT
};

/// The flags and arguments of `agent bus start`.
#[derive(clap::Args, Debug, Clone)]
pub struct BusStartArgs {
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
        default_values = agent_bus::DEFAULT_REMOTE_OPS,
        help = "Ops peers may call on this host",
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
    /// The positional arguments, checked against BUS_START.args.
    #[arg(hide = true)]
    pub args: Vec<String>,
}

impl Default for BusStartArgs {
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
            args: Vec::new(),
        }
    }
}

pub fn bus_start_def() -> Def {
    leaf!(BUS_START, BusStartArgs, run_bus_start)
}

pub fn run_bus_start(ctx: &Ctx, args: &BusStartArgs) -> anyhow::Result<()> {
    bus_start(ctx, args, &|f| ctx.changed(f), &start_bus_session)
}

/// agent bus start, with changed saying which flags were given (`ctx.changed`)
/// and `start_session` starting the non-systemd bus session.
pub fn bus_start(
    ctx: &Ctx,
    args: &BusStartArgs,
    changed: &dyn Fn(&str) -> bool,
    start_session: &dyn Fn(&Ctx, &BusSettings) -> anyhow::Result<()>,
) -> anyhow::Result<()> {
    let session = bus_session();
    if ctx.termd()?.session_exists(&session).unwrap_or(false) {
        check_own_bus_session(ctx)?;
        anyhow::bail!(
            "the bus is already running in session {session} (agent bus status shows it; agent bus restart restarts it)"
        );
    }
    let (s, from) = start_settings(ctx, args, changed)?;
    // With the bus service installed, the unit runs it, not a session.
    if let Some(unit) = super::bus_service::own_unit(ctx) {
        if query_bus(ctx, Duration::from_secs(1)).is_ok() {
            anyhow::bail!(
                "the bus is already running (agent bus status shows it; agent bus restart restarts it)"
            );
        }
        let host = ctx.cfg().host.clone();
        bus_run_command(ctx, &host, &s)?;
        super::bus_service::start(ctx, &unit, &host, &s)?;
        ctx.write_out(&format!(
            "Bus started under systemd unit {unit} ({s}{from})\n"
        ))?;
        warn_task_store_missing_op(ctx, &s);
        warn_practice_store_missing_op(ctx, &s);
        return bus_status(ctx, false);
    }
    start_session(ctx, &s)?;
    if let Err(e) = save_bus_settings(ctx, &s) {
        return Err(e.context(format!(
            "the bus started ({s}), but saving its settings failed"
        )));
    }
    ctx.write_out(&format!(
        "Bus started in session {} ({s}{from})\n",
        agent_base::gostd::strconv::quote(&session)
    ))?;
    warn_task_store_missing_op(ctx, &s);
    warn_practice_store_missing_op(ctx, &s);
    bus_status(ctx, false)
}

/// What agent bus start runs with: the flags given, and for the rest the
/// saved settings, or the defaults if none were saved. The second value says
/// where they came from, for start's output. changed says which flags were
/// given (ctx.changed).
pub fn start_settings(
    ctx: &Ctx,
    args: &BusStartArgs,
    changed: &dyn Fn(&str) -> bool,
) -> anyhow::Result<(BusSettings, String)> {
    let task_store = if changed("task-store") || !args.task_store.is_empty() {
        Some(parse_task_store_value(&args.task_store)?)
    } else {
        None
    };
    let non_agent_namespaces =
        if changed("non-agent-namespaces") || !args.non_agent_namespaces.is_empty() {
            Some(parse_non_agent_namespaces_value(
                &args.non_agent_namespaces,
            )?)
        } else {
            None
        };
    let dp_port = if changed("dp-port") {
        validate_dp_port(args.dp_port)?;
        Some(args.dp_port)
    } else if args.dp_port != 0 && args.dp_port != agent_bus::dp::DEFAULT_DP_PORT {
        Some(args.dp_port)
    } else {
        None
    };
    let dp_gso = if changed("dp-gso") || (!args.dp_gso.is_empty() && args.dp_gso != "auto") {
        let parsed = parse_dp_gso_value(&args.dp_gso)?;
        if parsed == "auto" {
            String::new()
        } else {
            parsed
        }
    } else {
        String::new()
    };
    let mut s = BusSettings {
        listen: args.listen.clone(),
        remote_ops: args.remote_ops.clone(),
        task_store,
        non_agent_namespaces,
        dp_listen: args.dp_listen.clone(),
        dp_port,
        dp_edge: args.dp_edge,
        dp_gso,
        dp_disabled: args.dp_disabled,
    };
    clean_parsed_remote_ops(&mut s.remote_ops);
    let mut from = String::new();
    let mut ops_from_saved = false;
    if let Some(saved) = load_bus_settings(ctx)? {
        if !changed("listen") {
            s.listen = saved.listen;
        }
        if !changed("remote-ops") {
            s.remote_ops = saved.remote_ops;
            ops_from_saved = true;
        }
        if !changed("task-store") {
            s.task_store = saved.task_store;
        }
        if !changed("non-agent-namespaces") {
            s.non_agent_namespaces = saved.non_agent_namespaces;
        }
        if !changed("dp-listen") {
            s.dp_listen = saved.dp_listen;
        }
        if !changed("dp-port") {
            s.dp_port = saved.dp_port;
        }
        if !changed("dp-edge") {
            s.dp_edge = saved.dp_edge;
        }
        if !changed("dp-gso") {
            s.dp_gso = saved.dp_gso;
        }
        if !changed("dp-disabled") {
            s.dp_disabled = saved.dp_disabled;
        }
        from = "; saved settings".to_string();
        if changed("listen")
            || changed("remote-ops")
            || changed("task-store")
            || changed("non-agent-namespaces")
            || changed("dp-listen")
            || changed("dp-port")
            || changed("dp-edge")
            || changed("dp-gso")
            || changed("dp-disabled")
        {
            from = "; saved settings, with the flags given".to_string();
        }
    }
    let settings_path = bus_settings_path(ctx);
    let ops_source = if ops_from_saved {
        BusOpsSource::SavedFile(&settings_path)
    } else {
        BusOpsSource::Flag
    };
    check_bus_settings_from(&s, ops_source)?;
    Ok((s, from))
}

/// Explicit per-session env passed when creating or respawning the `rmux-bus`
/// terminal so `agent bus run` keeps its configured namespaces and termd
/// binaries even though `caller_env` scrubs `RMUXAI_*` and `G3D_*` prefixes
/// (friction #72).
pub(crate) fn bus_session_env(ctx: &Ctx) -> HashMap<String, String> {
    let cfg = ctx.cfg();
    let mut env = HashMap::new();
    if !cfg.termd_namespace.is_empty() {
        env.insert("RMUXAI_TERMD_NS".into(), cfg.termd_namespace.clone());
    }
    if !cfg.termd_binary.is_empty() {
        env.insert("G3D_TERMD_BIN".into(), cfg.termd_binary.clone());
    }
    if !cfg.g3d_binary.is_empty() {
        env.insert("G3D_BIN".into(), cfg.g3d_binary.clone());
    }
    env
}

/// Non-rc, non-history interactive shell argv for `rmux-bus` so starting or
/// restarting the bus never stalls on user shell rc files or `~/.zsh_history`
/// lock contention (e.g. zsh `sharehistory` 10 s lock waits on macOS), while
/// keeping `rmux-bus` attachable with its preserved environment/cwd and
/// retaining screen output if the bus exits immediately on startup.
pub(crate) fn bus_shell_argv() -> Vec<String> {
    let prefix = std::env::var("PREFIX").ok();
    bus_shell_argv_for(cfg!(target_os = "macos"), prefix.as_deref(), |p| {
        is_executable_file(Path::new(p))
    })
}

pub(super) fn bus_shell_argv_for(
    prefer_zsh: bool,
    prefix: Option<&str>,
    mut is_exec: impl FnMut(&str) -> bool,
) -> Vec<String> {
    if prefer_zsh {
        for zsh in ["/bin/zsh", "/usr/bin/zsh"] {
            if is_exec(zsh) {
                return vec![zsh.to_string(), "-f".to_string(), "-d".to_string()];
            }
        }
    }
    if let Some(pfx) = prefix.filter(|s| !s.is_empty()) {
        let p = PathBuf::from(pfx).join("bin/bash");
        let s = p.to_string_lossy().into_owned();
        if is_exec(&s) {
            return vec![
                s,
                "--noprofile".to_string(),
                "--norc".to_string(),
                "+o".to_string(),
                "history".to_string(),
            ];
        }
    }
    for bash in ["/bin/bash", "/usr/bin/bash"] {
        if is_exec(bash) {
            return vec![
                bash.to_string(),
                "--noprofile".to_string(),
                "--norc".to_string(),
                "+o".to_string(),
                "history".to_string(),
            ];
        }
    }
    if !prefer_zsh {
        for zsh in ["/bin/zsh", "/usr/bin/zsh"] {
            if is_exec(zsh) {
                return vec![zsh.to_string(), "-f".to_string(), "-d".to_string()];
            }
        }
    }
    if is_exec("/bin/sh") {
        return vec!["/bin/sh".to_string()];
    }
    vec!["sh".to_string()]
}

fn is_executable_file(path: &Path) -> bool {
    use std::os::unix::fs::PermissionsExt;
    std::fs::metadata(path).is_ok_and(|m| m.is_file() && (m.permissions().mode() & 0o111) != 0)
}

/// Starts the bus in a new session with s, and waits for it to answer.
/// If the bus exits without coming up (or typing into the new session fails),
/// removes the empty session so `agent bus start` never leaves a stranded shell.
pub(super) fn start_bus_session(ctx: &Ctx, s: &BusSettings) -> anyhow::Result<()> {
    let host = ctx.cfg().host.clone();
    let run = bus_run_command(ctx, &host, s)?;
    let log = BusLogMark::now(ctx);
    ctx.termd()?.create_session_with_argv(
        &bus_session(),
        &bus_shell_argv(),
        &bus_session_env(ctx),
    )?;
    if let Err(err) = run_bus_in(ctx, &host, &run, &log) {
        cleanup_empty_bus_session_on_exit(ctx, &err);
        return Err(err);
    }
    Ok(())
}

/// Checks every Unix socket placed under `bus_dir` (`bus.sock`,
/// `stream.sock`, `control.sock`) against `sockaddr_un.sun_path` up front so
/// `bus start`, `bus restart`, and `bus run` fail before spawning sessions or
/// hitting Zenoh's bare SUN_LEN error (frictions #80, #101).
pub(crate) fn check_bus_dir_socket_paths(
    bus_dir: &std::path::Path,
) -> anyhow::Result<(std::path::PathBuf, std::path::PathBuf)> {
    agent_bus::check_bus_socket_path_len(bus_dir)?;
    agent_bus::check_socket_path_len(&agent_bus::dp::dp_socket_path(bus_dir))?;
    agent_bus::check_socket_path_len(&agent_bus::dp::data_socket_path(bus_dir))?;
    let stream_path = super::bus_stream::stream_socket_path(bus_dir);
    agent_bus::check_socket_path_len(&stream_path)?;
    let control_path = super::bus_control::control_socket_path(bus_dir);
    agent_bus::check_socket_path_len(&control_path)?;
    Ok((stream_path, control_path))
}

/// The command line that runs the bus as host with s, checking first that
/// it can (Go: busRunCommand).
pub fn bus_run_command(ctx: &Ctx, host: &str, s: &BusSettings) -> anyhow::Result<String> {
    let cfg = ctx.cfg();
    check_bus_dir_socket_paths(std::path::Path::new(&cfg.bus_dir()))?;
    agent_bus::load_identity(cfg.bus_dir(), host)?;
    if cfg.agent_binary.is_empty() {
        anyhow::bail!("can't locate the agent binary to run the bus");
    }
    // Pin the host, so the bus runs as the identity that started it even if
    // AGENT_HOST isn't set in the session's shell.
    let mut run = vec![
        "env".to_string(),
        format!("AGENT_HOST={}", shell_quote(host)),
        shell_quote(&cfg.agent_binary),
        "bus".to_string(),
        "run".to_string(),
        "--remote-ops".to_string(),
        shell_quote(&s.remote_ops.join(",")),
    ];
    if !s.listen.is_empty() {
        run.push("--listen".to_string());
        run.push(shell_quote(&s.listen));
    }
    if let Some(on) = s.task_store {
        run.push("--task-store".to_string());
        run.push(if on { "on" } else { "off" }.to_string());
    }
    if let Some(on) = s.non_agent_namespaces {
        run.push("--non-agent-namespaces".to_string());
        run.push(if on { "on" } else { "off" }.to_string());
    }
    if !s.dp_listen.is_empty() {
        run.push("--dp-listen".to_string());
        run.push(shell_quote(&s.dp_listen));
    }
    if let Some(port) = s.dp_port
        && port != agent_bus::dp::DEFAULT_DP_PORT
    {
        run.push("--dp-port".to_string());
        run.push(port.to_string());
    }
    if s.dp_edge {
        run.push("--dp-edge".to_string());
    }
    if !s.dp_gso.is_empty() && s.dp_gso != "auto" {
        run.push("--dp-gso".to_string());
        run.push(shell_quote(&s.dp_gso));
    }
    if s.dp_disabled {
        run.push("--dp-disabled".to_string());
    }
    Ok(run.join(" "))
}

/// Total budget for `serve_bus` to open its own Zenoh client session right
/// after starting `agent-busd`. `LOCAL_CONNECT_TIMEOUT` (500ms) is tuned for
/// fast-failing CLI hooks, whereas under heavy load a freshly started
/// `agent-busd` can take >500ms to open its first client session.
const OWN_BUS_CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
const OWN_BUS_CONNECT_ATTEMPT_TIMEOUT: Duration = Duration::from_secs(2);
const OWN_BUS_CONNECT_MAX_ATTEMPTS: usize = 3;

/// Per-attempt session-open / watch-setup cap inside [`BusStartWaiter`].
/// Larger than `LOCAL_CONNECT_TIMEOUT` (500ms) so a bus starting under heavy
/// load connects on the first try while still staying bounded by the wait's
/// overall deadline.
const BUS_START_CONNECT_TIMEOUT: Duration = Duration::from_secs(2);

fn is_connect_open_timeout(err: &anyhow::Error) -> bool {
    agent_bus::is_timeout(err)
        || err
            .chain()
            .any(|e| e.to_string().contains("didn't open a session within"))
}

fn connect_own_bus(
    ctx: &Ctx,
    d: &agent_bus::Daemon,
    stop: &BusStop,
) -> anyhow::Result<Option<Conn>> {
    connect_own_bus_with(
        OWN_BUS_CONNECT_TIMEOUT,
        OWN_BUS_CONNECT_ATTEMPT_TIMEOUT,
        OWN_BUS_CONNECT_MAX_ATTEMPTS,
        stop,
        || d.check_alive(),
        |attempt_timeout| ctx.bus_connect_timeout(attempt_timeout),
    )
}

/// Testable core of [`connect_own_bus`]: retries transient session-open
/// timeouts up to `budget` / `max_attempts` while `agent-busd` stays alive
/// and `stop` has not fired.
pub(super) fn connect_own_bus_with(
    budget: Duration,
    attempt_cap: Duration,
    max_attempts: usize,
    stop: &BusStop,
    check_alive: impl Fn() -> anyhow::Result<()>,
    mut connect: impl FnMut(Duration) -> anyhow::Result<Conn>,
) -> anyhow::Result<Option<Conn>> {
    let deadline = Instant::now() + budget;
    let mut attempt = 0usize;
    loop {
        if stop.is_stopped() {
            return Ok(None);
        }
        if let Err(e) = check_alive() {
            return Err(e.context("agent-busd stopped"));
        }
        let left = deadline.saturating_duration_since(Instant::now());
        let timeout = left.min(attempt_cap);
        attempt += 1;
        match connect(timeout) {
            Ok(nc) => return Ok(Some(nc)),
            Err(err) => {
                if stop.is_stopped() {
                    return Ok(None);
                }
                if let Err(e) = check_alive() {
                    return Err(e.context("agent-busd stopped"));
                }
                let still_has_budget =
                    !deadline.saturating_duration_since(Instant::now()).is_zero();
                if is_connect_open_timeout(&err) && attempt < max_attempts && still_has_budget {
                    continue;
                }
                return Err(err.context("connecting to own bus"));
            }
        }
    }
}

/// A connection to this host's bus as host (this host's name, or the one
/// rename just gave it).
pub(super) fn connect_as(ctx: &Ctx, host: &str) -> anyhow::Result<Conn> {
    connect_as_timeout(ctx, host, agent_bus::LOCAL_CONNECT_TIMEOUT)
}

/// Like [`connect_as`], bounding local Zenoh session open by `timeout`.
pub(super) fn connect_as_timeout(
    ctx: &Ctx,
    host: &str,
    timeout: Duration,
) -> anyhow::Result<Conn> {
    if host == ctx.cfg().host {
        return ctx.bus_connect_timeout(timeout);
    }
    agent_bus::connect_local_timeout(ctx.cfg().bus_dir(), host, timeout)
}

/// Whether this host's bus, as host, is up: agent-busd takes connections, and the agent bus
/// run under it answers its local status (`rmux/<host>/local/bus`). agent-busd's socket
/// comes up first, so a connection alone isn't the bus up: what the caller asks next (bus
/// status, an op) would find nothing answering yet.
pub(super) fn bus_answers(ctx: &Ctx, host: &str) -> bool {
    let Ok(nc) = connect_as(ctx, host) else {
        return false;
    };
    let ok = nc
        .request(
            &agent_bus::subject_local(host, "bus"),
            Vec::new(),
            Duration::from_millis(500),
        )
        .is_ok();
    nc.close();
    ok
}

/// How long bus start, restart and rename wait for the bus they started to
/// answer. On macOS the first launch of a newly installed, newly signed
/// agent and agent-busd can take seconds of signature checks, so it is
/// generous; a bus that fails exits, and that is reported as soon as it is
/// seen. agent-busd's own wait for its ready file
/// (agent_bus::BUSD_READY_TIMEOUT) is shorter, so its error shows here.
pub const BUS_START_TIMEOUT: Duration = Duration::from_secs(30);

/// How long the wait goes before it says the bus is still starting.
const BUS_START_NOTE_AFTER: Duration = Duration::from_secs(5);

/// The timing of wait_for_bus (tests shorten it).
#[derive(Debug, Clone, Copy)]
pub struct BusWaitTiming {
    pub timeout: Duration,
    pub note_after: Duration,
}

impl Default for BusWaitTiming {
    fn default() -> Self {
        BusWaitTiming {
            timeout: BUS_START_TIMEOUT,
            note_after: BUS_START_NOTE_AFTER,
        }
    }
}

/// How wait_for_bus ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BusWait {
    /// The bus answered.
    Up,
    /// The bus command has exited: the shell said so after it, or the
    /// session is gone.
    Exited,
    /// The timeout passed while the bus command still ran: it may yet come up.
    StillStarting,
    /// The timeout passed, and whether the bus command still runs couldn't
    /// be read.
    NoAnswer,
    /// The timeout passed with the bus command neither seen running nor
    /// exited: the shell may not have read it yet, or it exited and the
    /// marker was missed (a shell that doesn't print it, or a screen that
    /// scrolled it away).
    NotSeen,
}

/// What a look at the bus session finds of the bus command.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BusProc {
    /// It runs there.
    Running,
    /// It doesn't run there (not yet, or no more), and hasn't been seen to
    /// exit (its marker not printed yet, or missed).
    NotSeen,
    /// It ran and is done: the shell printed BUS_EXITED_MARKER after it, or
    /// the session is gone.
    Done,
    /// The processes can't be read.
    Unknown,
}

/// Waits for the bus to answer (`answers`), checking with `look` whether the
/// bus command has exited in its session, and calling `note` once if the wait
/// reaches `timing.note_after`. Only `Done` (an exit seen) ends the wait
/// early: a command not seen running may not have started yet (a shell or a
/// newly signed binary slow to start), so it waits to the timeout. Between
/// checks it parks in `wait_until(next_deadline)` on OS events rather than
/// polling on a timer.
pub fn wait_for_bus(
    timing: BusWaitTiming,
    answers: &dyn Fn() -> bool,
    look: &dyn Fn() -> BusProc,
    note: &mut dyn FnMut(),
    wait_until: &mut dyn FnMut(Instant),
) -> BusWait {
    let start = Instant::now();
    wait_for_bus_with_clock(
        timing,
        answers,
        look,
        note,
        &|| start.elapsed(),
        &mut |until| wait_until(start + until),
    )
}

/// Testable core of [`wait_for_bus`] parameterized by a monotonic elapsed
/// clock and event-wait callback (zero sleeps).
pub(super) fn wait_for_bus_with_clock(
    timing: BusWaitTiming,
    answers: &dyn Fn() -> bool,
    look: &dyn Fn() -> BusProc,
    note: &mut dyn FnMut(),
    elapsed: &dyn Fn() -> Duration,
    wait_until: &mut dyn FnMut(Duration),
) -> BusWait {
    let mut noted = false;
    loop {
        if answers() {
            return BusWait::Up;
        }
        let found = look();
        if found == BusProc::Done {
            // One more look: it may have come up and handed over just now.
            if answers() {
                return BusWait::Up;
            }
            return BusWait::Exited;
        }
        let now = elapsed();
        if now >= timing.timeout {
            return match found {
                BusProc::Running => BusWait::StillStarting,
                BusProc::NotSeen => BusWait::NotSeen,
                _ => BusWait::NoAnswer,
            };
        }
        if !noted && now >= timing.note_after {
            noted = true;
            note();
        }
        let next = if !noted {
            timing.note_after.min(timing.timeout)
        } else {
            timing.timeout
        };
        wait_until(next);
    }
}

/// What the shell prints on a line of its own once the bus command has
/// exited, however it ended: run_bus_in types BUS_EXITED_ECHO after it.
pub const BUS_EXITED_MARKER: &str = "rmux-bus-exited";

/// Typed after the bus command. The empty quotes split the marker as typed,
/// so the command's own echo (or its wrapped tail) never shows the marker
/// whole; sh, bash, zsh and fish all print it joined.
pub const BUS_EXITED_ECHO: &str = "; echo rmux-bus\"\"-exited";

/// How many lines of screen are exactly BUS_EXITED_MARKER.
pub fn bus_exited_markers(screen: &str) -> usize {
    screen
        .lines()
        .filter(|l| l.trim() == BUS_EXITED_MARKER)
        .count()
}

/// Looks for the bus command run in session: Done if the session is gone or
/// the screen shows one more exit marker than before (the count before it
/// was typed), else Running if bus_runs_in finds it, NotSeen, or Unknown.
pub fn look_for_bus(termd: &dyn agent_termd::Ops, session: &str, before: usize) -> BusProc {
    if !termd.session_exists(session).unwrap_or(true) {
        return BusProc::Done;
    }
    if termd
        .capture(session, 0)
        .is_ok_and(|screen| bus_exited_markers(&screen) > before)
    {
        return BusProc::Done;
    }
    match bus_runs_in(termd, session) {
        Some(true) => BusProc::Running,
        Some(false) => BusProc::NotSeen,
        None => BusProc::Unknown,
    }
}

/// Whether `agent bus run` runs in session (a process under its shell whose
/// command line has the words "bus run"): Some(false) if the session is gone
/// or nothing under it does, None if the processes, or a command line under
/// the shell, can't be read.
pub fn bus_runs_in(termd: &dyn agent_termd::Ops, session: &str) -> Option<bool> {
    let pane = match termd.first_pane(session) {
        Ok(p) => p,
        Err(_) => {
            return match termd.session_exists(session) {
                Ok(false) => Some(false),
                _ => None,
            };
        }
    };
    if pane.pid <= 0 {
        return None;
    }
    let tree = agent_base::util::read_proc_tree().ok()?;
    bus_runs_in_tree(&tree, pane.pid, agent_base::util::proc_args_state)
}

/// Pure core of [`bus_runs_in`]: inspects descendants of `root_pid` in `tree`
/// using `read_args`. A descendant that has already exited (`ProcArgs::Gone`)
/// between the tree snapshot and argument read is ignored rather than treated
/// as unreadable.
pub(super) fn bus_runs_in_tree(
    tree: &agent_base::util::ProcTree,
    root_pid: i32,
    mut read_args: impl FnMut(i32) -> agent_base::util::ProcArgs,
) -> Option<bool> {
    let mut unreadable = false;
    for &pid in tree.keys() {
        if !tree.depth(pid, root_pid).is_some_and(|d| d > 0) {
            continue;
        }
        match read_args(pid) {
            agent_base::util::ProcArgs::Args(args) if is_bus_run_args(&args) => return Some(true),
            agent_base::util::ProcArgs::Args(_) | agent_base::util::ProcArgs::Gone => {}
            agent_base::util::ProcArgs::Unreadable => unreadable = true,
        }
    }
    (!unreadable).then_some(false)
}

/// The processes of the bus in session: everything under its shell (the
/// session runs only the bus: `agent bus run` and the agent-busd under it),
/// read at one moment, with no command line read (macOS reads those with a
/// ps that can be slow). None runs if the session is gone.
fn bus_processes_in(termd: &dyn agent_termd::Ops, session: &str) -> anyhow::Result<Vec<i32>> {
    let pane = match termd.first_pane(session) {
        Ok(p) => p,
        Err(e) => {
            return match termd.session_exists(session) {
                Ok(false) => Ok(Vec::new()),
                _ => Err(e),
            };
        }
    };
    if pane.pid <= 0 {
        anyhow::bail!("session {session} reports no shell process");
    }
    let tree = agent_base::util::read_proc_tree()?;
    let mut pids: Vec<i32> = tree
        .keys()
        .copied()
        .filter(|&pid| tree.depth(pid, pane.pid).is_some_and(|d| d > 0))
        .collect();
    pids.sort_unstable();
    Ok(pids)
}

/// Watched bus processes and, when `busd.ready` identifies our running
/// `agent-busd`, its [`agent_bus::RuntimeOwner`] so a forced `SIGKILL` can
/// still clean up stale runtime files safely.
pub(super) struct WatchedBusProcesses {
    pub(super) watches: Vec<ExitWatch>,
    pub(super) busd_owner: Option<agent_bus::RuntimeOwner>,
    /// Non-fatal error while inspecting the `rmux-bus` session process tree.
    /// Recorded here rather than short-circuiting so `busd.ready` is still
    /// verified and watched independently.
    pub(super) session_err: Option<anyhow::Error>,
}

/// Checks whether `proc_exe` reports an unlinked/replaced executable (Linux
/// appends `" (deleted)"` to `/proc/<pid>/exe` after the binary on disk is
/// replaced).
pub(super) fn exe_is_deleted(exe: Option<&Path>) -> bool {
    exe.is_some_and(|p| p.to_string_lossy().ends_with(" (deleted)"))
}

#[cfg(test)]
thread_local! {
    pub(super) static TEST_STALE_BUSD: std::cell::RefCell<Option<Option<(i32, String)>>> =
        const { std::cell::RefCell::new(None) };
}

/// Checks whether our verified `agent-busd` for `bus_dir` is still executing a
/// replaced/unlinked binary (`(deleted)` in `/proc/<pid>/exe`), returning
/// `Some((pid, exe_path))` when stale.
pub(super) fn stale_busd_binary(bus_dir: &Path) -> Option<(i32, String)> {
    #[cfg(test)]
    if let Some(override_val) = TEST_STALE_BUSD.with(|c| c.borrow().clone()) {
        return override_val;
    }
    let pid = agent_bus::ready_pid(bus_dir)?;
    if !is_our_busd_pid(pid, bus_dir) {
        return None;
    }
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    let exe = agent_base::util::proc_exe(pid);
    #[cfg(not(any(target_os = "linux", target_os = "macos")))]
    let exe: Option<PathBuf> = None;
    if exe_is_deleted(exe.as_deref()) {
        return Some((pid, exe?.to_string_lossy().into_owned()));
    }
    None
}

/// Checks whether a process executable path and command line belong to our
/// `agent-busd` for `bus_dir`. Pure helper for [`is_our_busd_pid`].
pub(super) fn is_busd_command(exe: Option<&Path>, args: &[String], bus_dir: &Path) -> bool {
    let exe_ok = match exe {
        Some(p) => {
            let lossy = p.to_string_lossy();
            let trimmed = lossy.strip_suffix(" (deleted)").unwrap_or(&lossy);
            Path::new(trimmed).file_name() == Some(OsStr::new(agent_bus::BUSD_BINARY_NAME))
        }
        None => args
            .first()
            .and_then(|a| Path::new(a).file_name())
            .is_some_and(|n| n == OsStr::new(agent_bus::BUSD_BINARY_NAME)),
    };
    if !exe_ok {
        return false;
    }
    args_match_bus_dir(args, bus_dir)
}

fn args_match_bus_dir(args: &[String], bus_dir: &Path) -> bool {
    for (i, arg) in args.iter().enumerate() {
        if let Some(val) = arg.strip_prefix("--dir=")
            && paths_same_dir(val, bus_dir)
        {
            return true;
        }
        if arg == "--dir"
            && let Some(next) = args.get(i + 1)
        {
            if paths_same_dir(next, bus_dir) {
                return true;
            }
            // Fallback when `proc_args` comes from whitespace-split `ps` on a
            // path containing spaces: join words up to the next `--flag`.
            let rest = &args[i + 1..];
            let end = rest
                .iter()
                .position(|w| w.starts_with("--"))
                .unwrap_or(rest.len());
            if end > 1 && paths_same_dir(&rest[..end].join(" "), bus_dir) {
                return true;
            }
        }
    }
    false
}

fn paths_same_dir(candidate: &str, bus_dir: &Path) -> bool {
    let cand = Path::new(candidate);
    if cand == bus_dir {
        return true;
    }
    match (std::fs::canonicalize(cand), std::fs::canonicalize(bus_dir)) {
        (Ok(a), Ok(b)) => a == b,
        _ => false,
    }
}

/// Verifies that `pid` is our `agent-busd` running for `bus_dir` (checking both
/// executable identity and `--dir <bus_dir>`).
pub(super) fn is_our_busd_pid(pid: i32, bus_dir: &Path) -> bool {
    if pid <= 0 {
        return false;
    }
    let Some(args) = agent_base::util::proc_args(pid) else {
        return false;
    };
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    let exe = agent_base::util::proc_exe(pid);
    #[cfg(not(any(target_os = "linux", target_os = "macos")))]
    let exe: Option<PathBuf> = None;
    is_busd_command(exe.as_deref(), &args, bus_dir)
}

/// Kernel exit watches on the bus's processes in `session` (`bus_processes_in`)
/// plus, if `<bus_dir>/busd.ready` names a verified `agent-busd` for `bus_dir`
/// not already in the session tree (e.g. a `setsid()` or reparented daemon), a
/// watch on that daemon too. Each watch is verified again after opening so a
/// recycled PID is never waited on or signalled.
pub(super) fn watch_bus_processes_in(
    bus_dir: &Path,
    termd: &dyn agent_termd::Ops,
    session: &str,
) -> anyhow::Result<WatchedBusProcesses> {
    let mut watches = Vec::new();
    let mut session_err = None;
    match bus_processes_in(termd, session) {
        Ok(pids) => {
            let mut session_watches = Vec::new();
            let mut open_err = None;
            for pid in pids {
                match ExitWatch::open(pid) {
                    Ok(Some(w)) => session_watches.push(w),
                    Ok(None) => {}
                    Err(e) => {
                        open_err = Some(anyhow::anyhow!(
                            "watching process {pid} for its exit: {e}"
                        ));
                        break;
                    }
                }
            }
            if let Some(e) = open_err {
                session_err = Some(e);
            } else if !session_watches.is_empty() {
                match bus_processes_in(termd, session) {
                    Ok(still) => {
                        session_watches.retain(|w| still.contains(&w.pid()));
                        watches = session_watches;
                    }
                    Err(e) => {
                        // Drop unverified session watches rather than keeping
                        // potentially recycled PIDs, while still proceeding to
                        // check `busd.ready`.
                        session_err = Some(e);
                    }
                }
            }
        }
        Err(e) => {
            session_err = Some(e);
        }
    }

    let mut busd_owner = None;
    if let Some(bpid) = agent_bus::ready_pid(bus_dir)
        && is_our_busd_pid(bpid, bus_dir)
    {
        if watches.iter().any(|w| w.pid() == bpid) {
            busd_owner = Some(agent_bus::RuntimeOwner::now(bus_dir, bpid));
        } else if let Some(w) = ExitWatch::open(bpid)
            .map_err(|e| anyhow::anyhow!("watching agent-busd {bpid} for its exit: {e}"))?
        {
            // Re-verify after opening the kernel watch so a PID recycled right
            // before ExitWatch::open is never kept or signalled.
            if agent_bus::ready_pid(bus_dir) == Some(bpid) && is_our_busd_pid(bpid, bus_dir) {
                busd_owner = Some(agent_bus::RuntimeOwner::now(bus_dir, bpid));
                watches.push(w);
            }
        }
    }

    Ok(WatchedBusProcesses {
        watches,
        busd_owner,
        session_err,
    })
}

/// Whether a command line (as its words) runs `agent bus run`: the words
/// "bus" and "run" next to each other (the env that starts it has them too).
pub fn is_bus_run_args(args: &[String]) -> bool {
    args.windows(2).any(|w| w[0] == "bus" && w[1] == "run")
}

/// How much of bus.log a failed start shows: its last lines written since
/// the start began, at most this many.
const BUS_LOG_TAIL_LINES: usize = 20;

/// The most of bus.log a failed start reads, from its end.
const BUS_LOG_TAIL_BYTES: u64 = 16 * 1024;

/// Where this host's bus.log (agent-busd's log) ended when a start, restart
/// or rename began, so a failure can show what was written since.
#[derive(Debug, Clone)]
pub struct BusLogMark {
    path: String,
    at: u64,
    /// The file marked (device, inode), None if there was none.
    file: Option<(u64, u64)>,
}

impl BusLogMark {
    /// Marks where bus.log ends now (0 if there is none yet).
    pub fn now(ctx: &Ctx) -> BusLogMark {
        use std::os::unix::fs::MetadataExt;
        let path = filepath::join(&[&ctx.cfg().bus_dir(), agent_bus::BUS_LOG_FILE]);
        let m = std::fs::metadata(&path).ok();
        BusLogMark {
            path,
            at: m.as_ref().map_or(0, |m| m.len()),
            file: m.map(|m| (m.dev(), m.ino())),
        }
    }

    /// The last lines written to bus.log since the mark, control characters
    /// removed; empty if none were. A log replaced since (another file), or
    /// now shorter than the mark, is read from its start; one cut in place
    /// and grown past the mark again is read from the mark, missing what came
    /// before it.
    pub fn tail(&self) -> String {
        use std::io::{Read, Seek, SeekFrom};
        use std::os::unix::fs::MetadataExt;
        let Ok(mut f) = std::fs::File::open(&self.path) else {
            return String::new();
        };
        let Ok(m) = f.metadata() else {
            return String::new();
        };
        let len = m.len();
        let same = self.file.is_some_and(|id| id == (m.dev(), m.ino()));
        let from = if !same || len < self.at { 0 } else { self.at };
        let start = from.max(len.saturating_sub(BUS_LOG_TAIL_BYTES));
        if f.seek(SeekFrom::Start(start)).is_err() {
            return String::new();
        }
        let mut buf = Vec::new();
        if f.take(len - start).read_to_end(&mut buf).is_err() {
            return String::new();
        }
        let text = String::from_utf8_lossy(&buf);
        let mut lines: Vec<&str> = text.lines().collect();
        // Started inside a line: drop that line's end.
        if start > from && !lines.is_empty() {
            lines.remove(0);
        }
        lines.retain(|l| !l.contains(agent_bus::WAKE_TIMELINE_PREFIX));
        let keep = lines.len().saturating_sub(BUS_LOG_TAIL_LINES);
        let tail = lines[keep..]
            .iter()
            .map(|l| agent_base::util::sanitize_terminal(&agent_base::util::strip_terminal_escapes(l)))
            .collect::<Vec<_>>()
            .join("\n");
        tail.trim().to_string()
    }

    /// The tail, labeled for an error message.
    fn report(&self) -> String {
        match self.tail() {
            t if t.is_empty() => format!("\n(nothing new in {})", self.path),
            t => format!("\n{} since this start:\n{t}", self.path),
        }
    }
}

/// Types run into the bus session's shell and waits for the bus to answer:
/// it returns once it does, says once on stderr that it's still starting
/// past BUS_START_NOTE_AFTER, and gives up when the bus exits or after
/// BUS_START_TIMEOUT, saying which, with the session's screen and what
/// bus.log got since log was marked.
pub fn run_bus_in(ctx: &Ctx, host: &str, run: &str, log: &BusLogMark) -> anyhow::Result<()> {
    run_bus_in_with(ctx, host, run, log, BusWaitTiming::default())
}

/// Identity of `<bus_dir>/bus.sock` by `(dev, ino, ctime_ns)` so unlinking and
/// rebinding the socket with a reused inode is noticed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct SockId {
    pub(super) dev: u64,
    pub(super) ino: u64,
    pub(super) ctime_ns: i128,
}

type SockIdReader = Box<dyn Fn(&std::path::Path) -> Option<SockId>>;

fn read_bus_sock_id(bus_dir: &std::path::Path) -> Option<SockId> {
    use std::os::unix::fs::MetadataExt;
    let md = std::fs::symlink_metadata(bus_dir.join("bus.sock")).ok()?;
    Some(SockId {
        dev: md.dev(),
        ino: md.ino(),
        ctime_ns: i128::from(md.ctime()) * 1_000_000_000 + i128::from(md.ctime_nsec()),
    })
}

struct MatchWatchState {
    watch: Option<agent_bus::QueryableMatchWatch>,
    alive_watch: Option<agent_bus::AliveWatch>,
    conn: Conn,
    sock_id: Option<SockId>,
}

impl Drop for MatchWatchState {
    fn drop(&mut self) {
        self.watch = None;
        self.alive_watch = None;
        self.conn.close();
    }
}

/// Event-driven waiter for [`run_bus_in_with`]: multiplexes `BusDirWatcher`
/// (inotify/kqueue on `bus_dir`), a Zenoh `matching_listener` on
/// `rmux/<host>/local/bus` once `bus.sock` accepts connections, `g3d-termd`
/// session output/close activity, and an `ExitWatch` on the session shell PID
/// inside a single `poll(2)` bounded by the request/note deadline. Every wake
/// and watch re-arm checks current state directly (level-triggered) and runs
/// the readiness probe on the same Zenoh session holding the matching watch.
pub(super) struct BusStartWaiter {
    bus_dir: std::path::PathBuf,
    host: String,
    termd_ns: String,
    session: String,
    dir_watcher: super::bus_dir_watch::BusDirWatcher,
    session_watch: Option<agent_termd::SessionActivityWatch>,
    session_watch_pending: bool,
    session_watch_retry_ready: bool,
    session_watch_noted: bool,
    pane_exit: Option<ExitWatch>,
    pane_exited: bool,
    match_pipe: Option<(OwnedFd, Arc<OwnedFd>)>,
    match_pending: Arc<AtomicBool>,
    match_watch: Option<MatchWatchState>,
    connect_pending: bool,
    connect_failed_this_cycle: bool,
    /// True once at least one readiness probe has run while `is_matching()` was
    /// true on the current `match_watch`.
    matched_probe_ran: bool,
    /// True once the single immediate post-failure re-probe has been used for
    /// the current matched session; subsequent retries wake strictly on events
    /// (`rmux/<host>/alive` liveliness Put, `bus_dir`, session output, or
    /// `note_after`/`timeout`), with zero polling timers.
    matched_immediate_retry_used: bool,
    sock_id_reader: SockIdReader,
}

impl BusStartWaiter {
    pub(super) fn open(
        ctx: &Ctx,
        host: &str,
        termd: &dyn agent_termd::Ops,
        session: &str,
        deadline: Instant,
    ) -> Self {
        let bus_dir = std::path::PathBuf::from(ctx.cfg().bus_dir());
        let dir_watcher = super::bus_dir_watch::BusDirWatcher::open(&bus_dir);
        let termd_ns = termd.namespace().to_string();
        let pane_exit = termd
            .first_pane(session)
            .ok()
            .and_then(|p| ExitWatch::open(p.pid).ok().flatten());
        let mut waiter = Self {
            bus_dir,
            host: host.to_string(),
            termd_ns: termd_ns.clone(),
            session: session.to_string(),
            dir_watcher,
            session_watch: None,
            session_watch_pending: !termd_ns.is_empty(),
            session_watch_retry_ready: false,
            session_watch_noted: false,
            pane_exit,
            pane_exited: false,
            match_pipe: make_nonblocking_pipe()
                .ok()
                .map(|(rd, wr)| (rd, Arc::new(wr))),
            match_pending: Arc::new(AtomicBool::new(false)),
            match_watch: None,
            connect_pending: false,
            connect_failed_this_cycle: false,
            matched_probe_ran: false,
            matched_immediate_retry_used: false,
            sock_id_reader: Box::new(read_bus_sock_id),
        };
        if waiter.session_watch_pending {
            waiter.ensure_session_watch(ctx, deadline);
        }
        waiter
    }

    #[cfg(test)]
    pub(super) fn with_sock_id_reader(
        mut self,
        reader: impl Fn(&std::path::Path) -> Option<SockId> + 'static,
    ) -> Self {
        self.sock_id_reader = Box::new(reader);
        self
    }

    #[cfg(test)]
    pub(super) fn connect_pending(&self) -> bool {
        self.connect_pending
    }

    fn ensure_session_watch(&mut self, ctx: &Ctx, deadline: Instant) {
        if !self.session_watch_pending
            || self.session_watch.is_some()
            || self.termd_ns.is_empty()
        {
            return;
        }
        let left = deadline.saturating_duration_since(Instant::now());
        if left.is_zero() {
            return;
        }
        match agent_termd::watch_session_activity_with(&self.termd_ns, &self.session, left) {
            Ok(sw) => {
                self.session_watch = Some(sw);
                self.session_watch_pending = false;
            }
            Err(e) => {
                self.session_watch_pending = true;
                if !self.session_watch_noted {
                    self.session_watch_noted = true;
                    let _ = writeln!(
                        ctx.err(),
                        "note: couldn't watch session {} activity ({e:#}); retrying on bus events",
                        self.session
                    );
                }
            }
        }
    }

    /// Ensures `match_watch` holds a live Zenoh session and queryable match
    /// listener for the current `bus.sock` `(dev, ino, ctime_ns)`. Returns
    /// `true` when a new session/watch was just armed so the caller knows to
    /// re-check readiness immediately.
    fn ensure_queryable_watch(&mut self, ctx: &Ctx, deadline: Instant) -> bool {
        let Some((_, ref wake_wr)) = self.match_pipe else {
            return false;
        };
        let cur_id = (self.sock_id_reader)(&self.bus_dir);
        if let Some(mw) = &self.match_watch {
            if !self.connect_pending && mw.sock_id == cur_id && !mw.conn.is_closed() {
                self.connect_failed_this_cycle = false;
                return false;
            }
            self.match_watch = None;
            self.matched_probe_ran = false;
            self.matched_immediate_retry_used = false;
        }
        let left = deadline.saturating_duration_since(Instant::now());
        if left.is_zero() {
            self.connect_pending = true;
            self.connect_failed_this_cycle = true;
            return false;
        }
        let connect_timeout = left.min(BUS_START_CONNECT_TIMEOUT);
        let nc = match connect_as_timeout(ctx, &self.host, connect_timeout) {
            Ok(nc) => nc,
            Err(_) => {
                self.connect_pending = true;
                self.connect_failed_this_cycle = true;
                return false;
            }
        };
        let left = deadline.saturating_duration_since(Instant::now());
        if left.is_zero() {
            nc.close();
            self.connect_pending = true;
            self.connect_failed_this_cycle = true;
            return false;
        }
        let pending = Arc::clone(&self.match_pending);
        let wr = Arc::clone(wake_wr);
        let subject = agent_bus::subject_local(&self.host, "bus");
        let watch_timeout = left.min(BUS_START_CONNECT_TIMEOUT);
        let watch = match nc.watch_queryable_timeout(&subject, watch_timeout, move || {
            if !pending.swap(true, Ordering::SeqCst) {
                super::bus_sock::wake_fd(wr.as_raw_fd());
            }
        }) {
            Ok(watch) => watch,
            Err(_) => {
                nc.close();
                self.connect_pending = true;
                self.connect_failed_this_cycle = true;
                return false;
            }
        };
        // Also watch the own-bus liveliness token (`rmux/<host>/alive`), which
        // `serve_bus` declares once ready, so a failed probe after `matching`
        // wakes again purely on the readiness announcement with zero timers.
        let alive_left = deadline.saturating_duration_since(Instant::now());
        let alive_watch = if alive_left.is_zero() {
            None
        } else {
            let pending_alive = Arc::clone(&self.match_pending);
            let wr_alive = Arc::clone(wake_wr);
            let alive_key = agent_bus::subject_alive(&self.host);
            nc.watch_alive_timeout(
                &alive_key,
                alive_left.min(BUS_START_CONNECT_TIMEOUT),
                move || {
                    if !pending_alive.swap(true, Ordering::SeqCst) {
                        super::bus_sock::wake_fd(wr_alive.as_raw_fd());
                    }
                },
            )
            .ok()
        };
        self.connect_pending = false;
        self.connect_failed_this_cycle = false;
        self.matched_probe_ran = false;
        self.matched_immediate_retry_used = false;
        self.match_watch = Some(MatchWatchState {
            watch: Some(watch),
            alive_watch,
            conn: nc,
            sock_id: cur_id,
        });
        true
    }

    /// Probes bus readiness on the same Zenoh session that holds the matching
    /// watch, refreshing watches first so no file/socket transition is missed.
    pub(super) fn probe_bus(&mut self, ctx: &Ctx, deadline: Instant) -> bool {
        let host = self.host.clone();
        self.probe_bus_with(ctx, deadline, &mut |nc| {
            let left = deadline.saturating_duration_since(Instant::now());
            let req_timeout = left.min(Duration::from_millis(500));
            if req_timeout.is_zero() {
                return false;
            }
            nc.request(&agent_bus::subject_local(&host, "bus"), Vec::new(), req_timeout)
                .is_ok()
        })
    }

    /// Testable core of [`Self::probe_bus`] allowing tests to inject a
    /// readiness probe callback while keeping the same-session watch logic.
    pub(super) fn probe_bus_with(
        &mut self,
        ctx: &Ctx,
        deadline: Instant,
        probe: &mut dyn FnMut(&Conn) -> bool,
    ) -> bool {
        let _ = self.dir_watcher.refresh(&self.bus_dir);
        let _ = self.ensure_queryable_watch(ctx, deadline);
        let Some(mw) = self.match_watch.as_ref() else {
            return false;
        };
        let matching_before = mw.watch.as_ref().is_some_and(|w| w.is_matching());
        if probe(&mw.conn) {
            self.matched_probe_ran = false;
            self.matched_immediate_retry_used = false;
            return true;
        }
        let cur_id = (self.sock_id_reader)(&self.bus_dir);
        if mw.sock_id != cur_id || mw.conn.is_closed() {
            self.match_watch = None;
            self.connect_pending = true;
            self.connect_failed_this_cycle = false;
            self.matched_probe_ran = false;
            self.matched_immediate_retry_used = false;
        } else if matching_before || mw.watch.as_ref().is_some_and(|w| w.is_matching()) {
            self.matched_probe_ran = true;
        } else {
            self.matched_probe_ran = false;
            self.matched_immediate_retry_used = false;
        }
        false
    }

    pub(super) fn wait_until(&mut self, ctx: &Ctx, deadline: Instant) {
        if deadline.saturating_duration_since(Instant::now()).is_zero() {
            return;
        }
        // If `dir_watcher` upgraded (e.g. parent -> bus_dir) or re-armed after
        // a dead watch, return immediately so the caller re-checks files and
        // sockets created before the new watch was armed.
        if self.dir_watcher.refresh(&self.bus_dir) {
            self.connect_failed_this_cycle = false;
            self.session_watch_retry_ready = true;
            return;
        }
        if self.session_watch_pending && self.session_watch_retry_ready {
            self.session_watch_retry_ready = false;
            self.ensure_session_watch(ctx, deadline);
        }
        if !self.connect_failed_this_cycle && self.ensure_queryable_watch(ctx, deadline) {
            return;
        }

        // Level-triggered check: inspect `matching_status()` directly rather
        // than relying on another false->true edge. If matching flipped true
        // before any matched probe ran, return immediately without spending
        // the one-shot post-failure retry; if a matched probe already failed
        // once, allow one immediate re-probe, then park purely event-driven
        // (waking on `rmux/<host>/alive`, `bus_dir`, session output, or
        // `deadline` — zero polling timers).
        let is_matching = self
            .match_watch
            .as_ref()
            .and_then(|mw| mw.watch.as_ref())
            .is_some_and(|w| w.is_matching());
        if is_matching {
            if !self.matched_probe_ran {
                if let Some((rd, _)) = &self.match_pipe {
                    super::bus_sock::drain_fd(rd.as_raw_fd());
                    self.match_pending.store(false, Ordering::SeqCst);
                }
                self.connect_failed_this_cycle = false;
                return;
            }
            if !self.matched_immediate_retry_used {
                if let Some((rd, _)) = &self.match_pipe {
                    super::bus_sock::drain_fd(rd.as_raw_fd());
                    self.match_pending.store(false, Ordering::SeqCst);
                }
                self.matched_immediate_retry_used = true;
                self.connect_failed_this_cycle = false;
                return;
            }
        } else {
            self.matched_probe_ran = false;
            self.matched_immediate_retry_used = false;
        }

        let left = deadline.saturating_duration_since(Instant::now());
        if left.is_zero() {
            return;
        }
        let timeout_ms =
            libc::c_int::try_from(left.as_micros().div_ceil(1000)).unwrap_or(libc::c_int::MAX);

        let mut fds = [libc::pollfd {
            fd: -1,
            events: 0,
            revents: 0,
        }; 4];
        let mut count = 0usize;

        let dir_idx = self.dir_watcher.raw_fd().map(|fd| {
            let idx = count;
            fds[idx] = libc::pollfd {
                fd,
                events: libc::POLLIN,
                revents: 0,
            };
            count += 1;
            idx
        });
        let match_idx = self.match_pipe.as_ref().map(|(rd, _)| {
            let idx = count;
            fds[idx] = libc::pollfd {
                fd: rd.as_raw_fd(),
                events: libc::POLLIN,
                revents: 0,
            };
            count += 1;
            idx
        });
        let session_idx = self.session_watch.as_ref().map(|sw| {
            let idx = count;
            fds[idx] = libc::pollfd {
                fd: sw.raw_fd(),
                events: libc::POLLIN,
                revents: 0,
            };
            count += 1;
            idx
        });
        let pane_idx = if !self.pane_exited {
            self.pane_exit.as_ref().map(|ew| {
                let idx = count;
                fds[idx] = libc::pollfd {
                    fd: ew.raw_fd(),
                    events: libc::POLLIN,
                    revents: 0,
                };
                count += 1;
                idx
            })
        } else {
            None
        };

        // SAFETY: `fds[..count]` holds valid open descriptors owned by `self`.
        let rc = unsafe { libc::poll(fds.as_mut_ptr(), count as libc::nfds_t, timeout_ms) };
        self.connect_failed_this_cycle = false;
        self.session_watch_retry_ready = true;
        if rc <= 0 {
            return;
        }
        if let Some(idx) = dir_idx
            && fds[idx].revents != 0
        {
            self.dir_watcher.drain_events(fds[idx].revents);
        }
        if let Some(idx) = match_idx
            && fds[idx].revents != 0
            && let Some((rd, _)) = &self.match_pipe
        {
            super::bus_sock::drain_fd(rd.as_raw_fd());
            self.match_pending.store(false, Ordering::SeqCst);
        }
        if let Some(idx) = session_idx
            && fds[idx].revents != 0
        {
            if let Some(sw) = &self.session_watch {
                sw.drain();
            }
            if (fds[idx].revents & (libc::POLLHUP | libc::POLLERR | libc::POLLNVAL)) != 0 {
                self.session_watch = None;
                self.session_watch_pending = !self.termd_ns.is_empty();
                self.session_watch_retry_ready = false;
            }
        }
        if let Some(idx) = pane_idx
            && fds[idx].revents != 0
        {
            self.pane_exited = true;
        }
    }
}

impl Drop for BusStartWaiter {
    fn drop(&mut self) {
        self.match_watch = None;
    }
}

/// Typed error returned by [`run_bus_in_with`] when the bus exited in its
/// session without coming up (`BusWait::Exited`), allowing higher-level start
/// and restart flows to remove the stranded empty session while keeping it on
/// `StillStarting` / `NoAnswer` / `NotSeen`.
#[derive(Debug)]
struct BusExitedError(String);

impl std::fmt::Display for BusExitedError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for BusExitedError {}

/// Removes the bus session when `err` came from `BusWait::Exited`, so a failed
/// start or restart never leaves an empty `rmux-bus` shell behind.
pub(super) fn cleanup_empty_bus_session_on_exit(ctx: &Ctx, err: &anyhow::Error) {
    if err.chain().any(|e| e.is::<BusExitedError>())
        && let Ok(termd) = ctx.termd()
    {
        let _ = termd.kill_session(&bus_session());
    }
}

/// Removes the bus session when it exists with no bus process running inside.
pub(super) fn cleanup_empty_bus_session_if_idle(ctx: &Ctx) {
    let session = bus_session();
    if let Ok(termd) = ctx.termd()
        && bus_runs_in(termd.as_ref(), &session) == Some(false)
    {
        let _ = termd.kill_session(&session);
    }
}

/// run_bus_in with its timing (tests shorten it).
pub fn run_bus_in_with(
    ctx: &Ctx,
    host: &str,
    run: &str,
    log: &BusLogMark,
    timing: BusWaitTiming,
) -> anyhow::Result<()> {
    let session = bus_session();
    let termd = ctx.termd()?;
    let before = bus_exited_markers(&termd.capture(&session, 0).unwrap_or_default());
    let overall_deadline = Instant::now() + timing.timeout;
    let waiter = std::cell::RefCell::new(BusStartWaiter::open(
        ctx,
        host,
        termd.as_ref(),
        &session,
        overall_deadline,
    ));
    if let Err(err) = termd
        .send_keys(&session, &format!("{run}{BUS_EXITED_ECHO}"))
        .and_then(|()| termd.send_special_key(&session, "Enter"))
    {
        cleanup_empty_bus_session_if_idle(ctx);
        return Err(err);
    }
    let answers = || waiter.borrow_mut().probe_bus(ctx, overall_deadline);
    let look = || look_for_bus(termd.as_ref(), &session, before);
    let mut note = || {
        use std::io::Write;
        let _ = ctx.err().write_all(b"still starting...\n");
    };
    let output = || {
        let screen = termd
            .capture(&session, 20)
            .map(|o| o.trim().to_string())
            .unwrap_or_else(|e| format!("(can't read it: {e:#})"));
        format!("session output:\n{screen}{}", log.report())
    };
    let secs = timing.timeout.as_secs();
    let wait_res = wait_for_bus(timing, &answers, &look, &mut note, &mut |deadline| {
        waiter.borrow_mut().wait_until(ctx, deadline);
    });
    match wait_res {
        BusWait::Up => Ok(()),
        BusWait::Exited => Err(anyhow::Error::new(BusExitedError(format!(
            "the bus exited in session {session} without coming up; {}",
            output()
        )))),
        BusWait::StillStarting => anyhow::bail!(
            "the bus hasn't answered within {secs}s, but it is still starting in session {session}: it may yet come up (agent bus status shows whether it has); {}",
            output()
        ),
        BusWait::NoAnswer => anyhow::bail!(
            "the bus hasn't answered within {secs}s, and whether it still runs in session {session} can't be read: agent bus status shows whether it came up; {}",
            output()
        ),
        BusWait::NotSeen => anyhow::bail!(
            "the bus hasn't answered within {secs}s, and agent bus run is neither seen running in session {session} nor exited there (has its shell read the command?): agent bus status shows whether it came up; {}",
            output()
        ),
    }
}

/// Fails if this data dir's bus isn't running while the bus session exists.
/// The session name is the same for every data dir on the termd server, while
/// each bus records its address in its own data dir: the session then runs
/// another agent binary's bus (or a dead one), which isn't this binary's to
/// stop.
pub fn check_own_bus_session(ctx: &Ctx) -> anyhow::Result<()> {
    match ctx.bus_connect() {
        Ok(nc) => {
            nc.close();
            Ok(())
        }
        Err(e) if !agent_bus::is_no_bus(&e) => Err(e),
        Err(_) => {
            let session = bus_session();
            anyhow::bail!(
                "session {session} exists, but this data dir's bus ({}) isn't running: the session likely runs the bus of another agent binary with its own data dir, so it's left alone. If it's a dead bus of this one, `g3d --ns {} kill {session}`",
                ctx.cfg().bus_dir(),
                ctx.cfg().termd_namespace
            )
        }
    }
}

// `agent bus stop`

pub const BUS_STOP: Doc = Doc {
    use_line: "stop",
    short: "Stop the background bus",
    example: "  agent bus stop",
    args: ArgRule::None,
    ..Doc::DEFAULT
};

/// The flags and arguments of `agent bus stop`.
#[derive(clap::Args, Debug, Clone)]
pub struct BusStopArgs {
    /// The positional arguments, checked against BUS_STOP.args.
    #[arg(hide = true)]
    pub args: Vec<String>,
}

pub fn bus_stop_def() -> Def {
    leaf!(BUS_STOP, BusStopArgs, run_bus_stop)
}

pub fn run_bus_stop(ctx: &Ctx, _args: &BusStopArgs) -> anyhow::Result<()> {
    let session = bus_session();
    if !ctx.termd()?.session_exists(&session)? {
        if let Some(unit) = super::bus_service::running_unit(ctx) {
            super::bus_service::stop(&unit)?;
            return ctx.write_out(&format!(
                "Bus stopped (systemd unit {unit}: it starts again at boot, or with agent bus start)\n"
            ));
        }
        if query_bus(ctx, Duration::from_secs(1)).is_ok() {
            anyhow::bail!(
                "the bus is running, but not in session {session} (started with agent bus run?): stop it with Ctrl-C where it runs"
            );
        }
        anyhow::bail!(
            "no bus is running on host {} (no session {session}), so there is nothing to stop",
            ctx.cfg().host
        );
    }
    check_own_bus_session(ctx)?;
    stop_bus_session(ctx)?;
    ctx.write_out("Bus stopped\n")
}

/// Stops the bus running in its session and kills the session (agent bus
/// stop).
fn stop_bus_session(ctx: &Ctx) -> anyhow::Result<()> {
    stop_bus_session_with(ctx, false, BusStopTiming::default())
}

/// Stops the bus running in its session and leaves the session with a fresh
/// shell, preserving its starting environment, for run_bus_in to start it
/// again (restart, rename). If the old bus cannot be stopped, returns an error
/// without creating a fresh empty session.
pub fn pause_bus_session(ctx: &Ctx) -> anyhow::Result<()> {
    stop_bus_session_with(ctx, true, BusStopTiming::default())
}

/// Gives the bus session a fresh no-rc shell, or makes it again if it's gone.
fn respawn_bus_session(ctx: &Ctx) -> anyhow::Result<()> {
    let session = bus_session();
    let termd = ctx.termd()?;
    let env = bus_session_env(ctx);
    let argv = bus_shell_argv();
    if let Err(e) = termd.respawn_pane_with_argv_and_env(&session, &argv, &env) {
        let fresh = |e: anyhow::Error| {
            e.context(format!(
                "the bus is stopped, but its session {session} couldn't get a fresh shell"
            ))
        };
        if !format!("{e:#}").contains("not found") {
            return Err(fresh(e));
        }
        termd
            .create_session_with_argv(&session, &argv, &env)
            .map_err(fresh)?;
    }
    Ok(())
}

/// How long Ctrl-C has to stop the bus before its session is killed and
/// SIGTERM is sent directly to any surviving watched bus processes.
/// agent bus run gives agent-busd 5s after SIGTERM, and agent-busd gives
/// its links 2s to close: this bounds a bus that hangs, and a working one
/// never reaches it.
const BUS_STOP_TIMEOUT: Duration = Duration::from_secs(10);

/// How long surviving bus processes have after session kill + direct SIGTERM
/// before escalating to SIGKILL.
const BUS_KILL_TERM_TIMEOUT: Duration = Duration::from_secs(5);

/// How long surviving bus processes have after direct SIGKILL before giving up.
const BUS_KILL_SIGKILL_TIMEOUT: Duration = Duration::from_secs(5);

/// Timing budgets for stopping a running bus (tests shorten these).
#[derive(Debug, Clone, Copy)]
pub(super) struct BusStopTiming {
    pub(super) ctrl_c: Duration,
    pub(super) sigterm: Duration,
    pub(super) sigkill: Duration,
}

impl Default for BusStopTiming {
    fn default() -> Self {
        Self {
            ctrl_c: BUS_STOP_TIMEOUT,
            sigterm: BUS_KILL_TERM_TIMEOUT,
            sigkill: BUS_KILL_SIGKILL_TIMEOUT,
        }
    }
}

/// Stops the bus in `bus_session()` with event-driven escalation:
/// 1. Ctrl-C, waiting on kernel exit events up to `timing.ctrl_c`.
/// 2. If any watched process survives: kill `bus_session()` (without recreating
///    it yet) and send `SIGTERM` directly via [`ExitWatch::send_signal`] to
///    each verified surviving watch (reaching `setsid()`-detached `agent-busd`
///    on macOS where session kill cannot), waiting up to `timing.sigterm`.
/// 3. If any still survive: send `SIGKILL` via [`ExitWatch::send_signal`] and
///    wait up to `timing.sigkill`, cleaning up owned runtime files once exited.
///
/// Only recreates `bus_session()` (when `recreate_session` is true) once every
/// watched process has exited, so a failed stop never strands an empty session.
pub(super) fn stop_bus_session_with(
    ctx: &Ctx,
    recreate_session: bool,
    timing: BusStopTiming,
) -> anyhow::Result<()> {
    stop_bus_session_with_signaler(ctx, recreate_session, timing, |w, sig| w.send_signal(sig))
}

pub(super) fn stop_bus_session_with_signaler(
    ctx: &Ctx,
    recreate_session: bool,
    timing: BusStopTiming,
    mut signal_one: impl FnMut(&ExitWatch, i32) -> std::io::Result<bool>,
) -> anyhow::Result<()> {
    use std::io::Write;
    let session = bus_session();
    let termd = ctx.termd()?;
    let bus_dir = PathBuf::from(ctx.cfg().bus_dir());
    let watched = watch_bus_processes_in(&bus_dir, termd.as_ref(), &session).unwrap_or_else(|e| {
        let _ = writeln!(
            ctx.err(),
            "note: can't watch the bus's processes in session {session} ({e:#}), so this doesn't wait for them to exit"
        );
        WatchedBusProcesses {
            watches: Vec::new(),
            busd_owner: None,
            session_err: None,
        }
    });
    if let Some(e) = &watched.session_err {
        if watched.watches.is_empty() {
            let _ = writeln!(
                ctx.err(),
                "note: can't watch the bus's processes in session {session} ({e:#}), so this doesn't wait for them to exit"
            );
        } else {
            let _ = writeln!(
                ctx.err(),
                "note: can't watch the bus's processes in session {session} ({e:#}); still watching bus process {}",
                pid_list(&watched.watches),
            );
        }
    }
    let _ = termd.send_special_key(&session, "ctrl+c");
    let left = wait_exits(watched.watches, timing.ctrl_c).unwrap_or_else(|e| {
        let _ = writeln!(
            ctx.err(),
            "note: can't wait for the bus's processes in session {session} to exit ({e}), so this goes on without"
        );
        Vec::new()
    });
    if left.is_empty() {
        if recreate_session {
            return respawn_bus_session(ctx);
        }
        if let Err(e) = termd.kill_session(&session)
            && !format!("{e:#}").contains("not found")
        {
            return Err(e);
        }
        return Ok(());
    }

    let _ = writeln!(
        ctx.err(),
        "the bus in session {session} didn't stop within {} of Ctrl-C (still running: {}): killing its session and sending SIGTERM",
        format_duration(timing.ctrl_c),
        pid_list(&left),
    );

    // Snapshot the session's cwd/env before killing it so we can recreate it
    // ONLY after every old bus process has actually exited.
    let respawn_spec = if recreate_session {
        termd.session_respawn_spec(&session).ok().flatten()
    } else {
        None
    };

    if let Err(e) = termd.kill_session(&session)
        && !format!("{e:#}").contains("not found")
    {
        return Err(e);
    }

    signal_watched_bus_processes(ctx, &left, libc::SIGTERM, "SIGTERM", &mut signal_one);
    let left = wait_exits(left, timing.sigterm)
        .map_err(|e| anyhow::anyhow!("waiting for the old bus to exit after SIGTERM: {e}"))?;

    if left.is_empty() {
        if let Some(owner) = watched.busd_owner {
            agent_bus::remove_owned_runtime_files(&bus_dir, &owner);
        }
        let _ = writeln!(ctx.err(), "the old bus stopped after SIGTERM");
    } else {
        let _ = writeln!(
            ctx.err(),
            "the old bus still runs {} after SIGTERM (still running: {}): sending SIGKILL",
            format_duration(timing.sigterm),
            pid_list(&left),
        );
        signal_watched_bus_processes(ctx, &left, libc::SIGKILL, "SIGKILL", &mut signal_one);
        let left = wait_exits(left, timing.sigkill)
            .map_err(|e| anyhow::anyhow!("waiting for the old bus to exit after SIGKILL: {e}"))?;
        if !left.is_empty() {
            anyhow::bail!(
                "the old bus still runs {} after SIGKILL (processes {}): stop them before starting the bus again",
                format_duration(timing.sigkill),
                pid_list(&left),
            );
        }
        if let Some(owner) = watched.busd_owner {
            agent_bus::remove_owned_runtime_files(&bus_dir, &owner);
        }
        let _ = writeln!(ctx.err(), "the old bus stopped after SIGKILL");
    }

    if recreate_session {
        let env = bus_session_env(ctx);
        let argv = bus_shell_argv();
        let fresh = |e: anyhow::Error| {
            e.context(format!(
                "the bus is stopped, but its session {session} couldn't get a fresh shell"
            ))
        };
        match respawn_spec {
            Some(mut spec) => {
                spec.argv = Some(argv);
                termd
                    .create_session_from_spec(&session, &spec, &env)
                    .map_err(fresh)?;
            }
            None => termd
                .create_session_with_argv(&session, &argv, &env)
                .map_err(fresh)?,
        }
    }
    Ok(())
}

fn signal_watched_bus_processes(
    ctx: &Ctx,
    watches: &[ExitWatch],
    sig: i32,
    sig_name: &str,
    signal_one: &mut impl FnMut(&ExitWatch, i32) -> std::io::Result<bool>,
) {
    use std::io::Write;
    for w in watches {
        if let Err(e) = signal_one(w, sig) {
            let _ = writeln!(
                ctx.err(),
                "note: couldn't send {sig_name} to process {}: {e}",
                w.pid()
            );
        }
    }
}

/// The pids of watches, for a message: "12, 34".
fn pid_list(watches: &[ExitWatch]) -> String {
    watches
        .iter()
        .map(|w| w.pid().to_string())
        .collect::<Vec<_>>()
        .join(", ")
}

/// Asks this host's bus for its status, waiting up to timeout for the
/// answer. It returns agent_bus::ErrNoBus if no bus is running.
pub fn query_bus(ctx: &Ctx, timeout: Duration) -> anyhow::Result<BusInfo> {
    let nc = ctx.bus_connect()?;
    let res = nc.request(
        &agent_bus::subject_local(&ctx.cfg().host, "bus"),
        Vec::new(),
        timeout,
    );
    nc.close();
    let msg = res.map_err(|e| e.context("bus not answering"))?;
    Ok(serde_json::from_slice(&msg.data)?)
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
    remote_ops: Vec<String>,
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

/// Whether this host has a bus identity ("agent bus init").
pub fn bus_set_up(ctx: &Ctx) -> bool {
    let cfg = ctx.cfg();
    agent_bus::load_identity(cfg.bus_dir(), &cfg.host).is_ok()
}

/// Status label for the task store role in `agent bus status` (text and `--json`).
fn task_store_status_label(info: &BusInfo) -> &'static str {
    if info.task_store {
        "on"
    } else if info
        .task_store_setting
        .unwrap_or(!info.listen.is_empty() || !info.leaf_addr.is_empty())
        && !info.remote_ops.iter().any(|o| o == agent_bus::OP_TASKS)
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
    let missing: Vec<&str> = agent_bus::DEFAULT_REMOTE_OPS
        .iter()
        .copied()
        .filter(|op| !remote_ops.iter().any(|o| o == op))
        .collect();
    if missing.is_empty() {
        return None;
    }
    let mut all: Vec<String> = remote_ops
        .iter()
        .filter(|o| agent_bus::ALL_OPS.contains(&o.as_str()))
        .cloned()
        .collect();
    all.extend(missing.iter().map(|s| s.to_string()));
    Some(format!(
        "  not served to peers (the default serves them): {}; to serve every op: agent bus restart --remote-ops {}\n",
        missing.join(", "),
        all.join(",")
    ))
}

pub fn bus_status(ctx: &Ctx, json: bool) -> anyhow::Result<()> {
    let cfg = ctx.cfg();
    let info = query_bus(ctx, Duration::from_secs(2));
    let no_bus = matches!(&info, Err(e) if agent_bus::is_no_bus(e));
    let set_up = bus_set_up(ctx);
    let default_stream_socket =
        super::bus_stream::stream_socket_path(std::path::Path::new(&cfg.bus_dir()))
            .to_string_lossy()
            .into_owned();
    let default_control_socket =
        super::bus_control::control_socket_path(std::path::Path::new(&cfg.bus_dir()))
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
        out.trusted = info.trusted;
        out.remote_ops = info.remote_ops;
        out.unit = super::bus_service::running_unit(ctx).unwrap_or_default();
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
        } else if let Some(unit) = super::bus_service::own_unit(ctx) {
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
    out += &format!("  remote ops allowed: {}\n", info.remote_ops.join(", "));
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
            super::bus_stream::format_stream_counts(&info.stream_counts)
        );
    } else {
        out += &format!("  stream: stopped ({stream_sock})\n");
    }
    out += &format!("  data plane: {}\n", format_data_plane_status(&info.data_plane));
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
    if let Some(unit) = super::bus_service::running_unit(ctx) {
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

#[cfg(test)]
#[path = "bus_test.rs"]
pub(crate) mod bus_test;
