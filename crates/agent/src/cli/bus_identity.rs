//! `agent bus untrust`, `agent bus rename`, `agent bus restart`, and `agent bus
//! trust`'s run (Go: internal/cli/bus_identity.go).
//!
//! Changing trust, and renaming this host. agent-busd reloads peer trust
//! (TLS anchors, access control, leaf connect endpoints, and Data Plane peers)
//! live over `rmux/<host>/local/reload_trust`, so `trust`, `untrust`, and
//! `trust --renames` apply without restarting the bus. Own-host `rename`,
//! `reissue`, and `--remote-ops` changes still restart the bus.

use std::cell::RefCell;
use std::fmt;
use std::io::{Read as _, Write as _};
use std::time::Duration;

use agent_base::gostd::{filepath, os, strconv::quote};
use agent_bus::{PeerBundle, SameKeysError};
use clap::ArgAction;
use serde::{Deserialize, Deserializer, Serialize};

use super::bus::{
    BusLogMark, BusTrustArgs, bus_run_command, bus_session, bus_set_up, bus_status,
    check_own_bus_session, cleanup_empty_bus_session_if_idle, cleanup_empty_bus_session_on_exit,
    pause_bus_session, query_bus, run_bus_in, write_bundle,
};
use super::command::{ArgRule, Def, Doc};
use super::output::plural;
use super::remote::canonical_host;
use super::root::Ctx;
use super::ssh::{load_ssh_dests, save_ssh_dests};

// `agent bus untrust`

pub const BUS_UNTRUST: Doc = Doc {
    use_line: "untrust <host>",
    short: "Stop trusting a peer host",
    long: r#"Untrust removes a peer's bundle (bus/peers/<host>.json) and its ssh
destination (agent bus ssh), then reloads the running bus live so the
peer is dropped at once without restarting (--no-reload leaves that to
agent bus restart). Friction links and agents' spawned_by that name it
stay, as history.

Untrusting on one side is enough to cut the link: the hub refuses a peer
it doesn't pin, and a leaf no longer dials a hub it doesn't trust. The
other side keeps listing this host until it untrusts it too."#,
    example: r#"  agent bus untrust old-laptop
  agent bus untrust hub --no-reload"#,
    args: ArgRule::Exact(1),
    ..Doc::DEFAULT
};

/// The flags and arguments of `agent bus untrust`.
#[derive(clap::Args, Debug, Clone)]
pub struct BusUntrustArgs {
    #[arg(
        long = "no-reload",
        help = "Don't reload the running bus; agent bus restart applies the change"
    )]
    pub no_reload: bool,
    /// The positional arguments, checked against BUS_UNTRUST.args.
    #[arg(hide = true)]
    pub args: Vec<String>,
}

pub fn bus_untrust_def() -> Def {
    leaf!(BUS_UNTRUST, BusUntrustArgs, run_bus_untrust)
}

// `agent bus one-way`

pub const BUS_ONE_WAY: Doc = Doc {
    use_line: "one-way <host> <on|off>",
    short: "Let the fleet reach a host that may not reach the fleet",
    long: r#"One-way holds a trusted peer to one direction. The other hosts still open
terminals on it, send to and spawn agents there, read its logs and see it
in agent fleet. It can't call any host (this one or, through it, another),
open terminals or data channels on one, read their events, or offer itself
as the fleet's task store, index or practice source. It is for a host you
run but wouldn't let into the others, such as a public server.

Run it on the hub, which enforces it: nothing on the other host has to
cooperate. It is kept in this host's record of the peer
(bus/peers/<host>.json) and applied live, dropping the peer's links so it
comes back under the new rules (--no-reload skips that). Trusting the host
again or renaming it keeps it one-way; untrusting it forgets it.

An agent on a one-way host can't message the fleet, file tasks or search
another host's index, and alerts about it are shown (agent fleet), not
sent. What such a host sends back (terminal output, logs) is still text
from a machine you trust less. It does see which hosts are up."#,
    example: r#"  agent bus one-way web on
  agent bus one-way web off"#,
    args: ArgRule::Exact(2),
    ..Doc::DEFAULT
};

/// The flags and arguments of `agent bus one-way`.
#[derive(clap::Args, Debug, Clone)]
pub struct BusOneWayArgs {
    #[arg(
        long = "no-reload",
        help = "Don't reload the running bus; agent bus restart applies the change"
    )]
    pub no_reload: bool,
    /// The positional arguments, checked against BUS_ONE_WAY.args.
    #[arg(hide = true)]
    pub args: Vec<String>,
}

pub fn bus_one_way_def() -> Def {
    leaf!(BUS_ONE_WAY, BusOneWayArgs, run_bus_one_way)
}

// `agent bus rename`

pub const BUS_RENAME: Doc = Doc {
    use_line: "rename <new-name>",
    short: "Rename this host on the bus, keeping its key",
    long: r#"Rename binds this host's bus identity to a new name. The key stays:
peers pin the certificate's public key, which doesn't name the host, so
they can check the renamed host is the same machine. The certificate is
signed again under the new name with the same key, the old name is kept
in bus/host.previous, and bus/<new>.pub.json replaces bus/<old>.pub.json
(its url is --url, else the old bundle's).

A running bus is stopped, and started again as the new name with the
same settings. Agents spawned before the rename keep AGENT_HOST=<old>,
which now means the new name, and replies to <name>@<old> stay here.

Each peer then re-trusts this host: agent bus trust <new>.pub.json
--renames <old>, which rename prints. Until the hub has, this host can't
link to it: a bus trusts its peers' certificates themselves, and the new
one names the new host."#,
    example: r#"  agent bus rename studio
  agent bus rename hub2 --url tls://hub2.lan:7422   # on the hub"#,
    args: ArgRule::Exact(1),
    ..Doc::DEFAULT
};

/// The flags and arguments of `agent bus rename`.
#[derive(clap::Args, Debug, Clone)]
pub struct BusRenameArgs {
    #[arg(
        long = "url",
        value_name = "string",
        default_value = "",
        help = "Where this host accepts peer links, if it is the hub (default: the old bundle's)"
    )]
    pub url: String,
    /// The positional arguments, checked against BUS_RENAME.args.
    #[arg(hide = true)]
    pub args: Vec<String>,
}

pub fn bus_rename_def() -> Def {
    leaf!(BUS_RENAME, BusRenameArgs, run_bus_rename)
}

// `agent bus reissue`

pub const BUS_REISSUE: Doc = Doc {
    use_line: "reissue",
    short: "Sign this host a new certificate, keeping its name and key",
    long: r#"Reissue signs this host's bus identity a new certificate, made the way
agent bus init makes one now, for the same host name and TLS key. Its
certificate pin stays the same. A running bus is stopped first and started
again after, and the public bundle (<host>.pub.json) is written again, with
the url the old one had unless --url gives another.

Each peer then trusts the new bundle (agent bus trust <host>.pub.json),
which replaces the old one. A bus trusts its peers' certificates
themselves, by name and key: a peer holding a certificate whose subject
name differs from the new one's refuses it until it has."#,
    example: r#"  agent bus reissue
  agent bus reissue --url tls://hub.lan:7422   # on the hub"#,
    args: ArgRule::None,
    ..Doc::DEFAULT
};

/// The flags and arguments of `agent bus reissue`.
#[derive(clap::Args, Debug, Clone)]
pub struct BusReissueArgs {
    #[arg(
        long = "url",
        value_name = "string",
        default_value = "",
        help = "Where this host accepts peer links, if it is the hub (default: the old bundle's)"
    )]
    pub url: String,
    /// The positional arguments, checked against BUS_REISSUE.args.
    #[arg(hide = true)]
    pub args: Vec<String>,
}

pub fn bus_reissue_def() -> Def {
    leaf!(BUS_REISSUE, BusReissueArgs, run_bus_reissue)
}

// `agent bus restart`

pub const BUS_RESTART: Doc = Doc {
    use_line: "restart",
    short: "Restart the background bus with the settings it runs with",
    long: r#"Restart stops the bus in session rmux-bus and starts it
again with the --listen, --remote-ops, --task-store and
--non-agent-namespaces it was running with (peer trust changes reload
live without restarting).

Give any of those flags to change just that setting, e.g. --remote-ops
with `default` (or `all`) to serve every op and automatically inherit new
default ops across future upgrades, an explicit comma list to restrict
peers, --task-store on|off for the fleet task store role (default: on
when --listen is set, off otherwise), or --non-agent-namespaces on|off
for serving non-agent termd namespaces (rs-stage, default, etc.) over
stream (default: on; agents is always served). The settings it restarts
with are saved, as agent bus start saves them, so a later agent bus
start (after a reboot, say) runs the same way. An explicit list saved by
an earlier agent stays as saved until changed; pass `--remote-ops default`
to switch to the rolling default set.

  every op:   --remote-ops default (or all; currently: {all_bus_ops})"#,
    example: r#"  agent bus restart
  agent bus restart --remote-ops default  # rolling default set (tracks new ops on upgrade)
  agent bus restart --task-store on
  agent bus restart --non-agent-namespaces off
  agent bus restart --remote-ops status,capture,send,respond,logs,fleet,manage,roster,state,stream   # narrowed: no keys, spawn, resume or cleanup"#,
    args: ArgRule::None,
    ..Doc::DEFAULT
};

/// The flags and arguments of `agent bus restart`: unset means "as it runs".
#[derive(clap::Args, Debug, Clone)]
pub struct BusRestartArgs {
    #[arg(
        long = "listen",
        value_name = "string",
        default_value = "",
        help = r#"Accept peer links on this address instead ("" stops accepting them)"#
    )]
    pub listen: String,
    #[arg(
        long = "remote-ops",
        value_name = "strings",
        value_delimiter = ',',
        action = ArgAction::Append,
        help = "The ops peers may call on this host instead: default, all, or an explicit list",
    )]
    pub remote_ops: Vec<String>,
    #[arg(
        long = "task-store",
        value_name = "string",
        default_value = "",
        help = "Serve the fleet task store role instead: on or off (default: on when --listen is set, off otherwise)"
    )]
    pub task_store: String,
    #[arg(
        long = "non-agent-namespaces",
        value_name = "string",
        default_value = "",
        help = "Serve non-agent termd namespaces (rs-stage, default, etc.) over stream instead: on or off (default: on)"
    )]
    pub non_agent_namespaces: String,
    #[arg(
        long = "dp-listen",
        value_name = "string",
        default_value = "",
        help = r#"Accept Data Plane QUIC links on this UDP address instead ("" stops listening)"#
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
        default_value = "",
        help = "Data Plane UDP GSO mode instead: auto, on, or off"
    )]
    pub dp_gso: String,
    #[arg(
        long = "dp-disabled",
        help = "Disable the QUIC Data Plane (use Zenoh BusStream only)"
    )]
    pub dp_disabled: bool,
    /// The positional arguments, checked against BUS_RESTART.args.
    #[arg(hide = true)]
    pub args: Vec<String>,
}

impl Default for BusRestartArgs {
    fn default() -> Self {
        Self {
            listen: String::new(),
            remote_ops: Vec::new(),
            task_store: String::new(),
            non_agent_namespaces: String::new(),
            dp_listen: String::new(),
            dp_port: agent_bus::dp::DEFAULT_DP_PORT,
            dp_edge: false,
            dp_gso: String::new(),
            dp_disabled: false,
            args: Vec::new(),
        }
    }
}

pub fn bus_restart_def() -> Def {
    leaf!(BUS_RESTART, BusRestartArgs, run_bus_restart)
}

fn null_as_empty<'de, D: Deserializer<'de>>(d: D) -> Result<Vec<String>, D::Error> {
    Ok(Option::<Vec<String>>::deserialize(d)?.unwrap_or_default())
}

/// Parses a `--task-store` flag value (`"on"` or `"off"`).
pub fn parse_task_store_value(raw: &str) -> anyhow::Result<bool> {
    parse_on_off_flag("--task-store", raw)
}

/// Parses a `--non-agent-namespaces` flag value (`"on"` or `"off"`).
pub fn parse_non_agent_namespaces_value(raw: &str) -> anyhow::Result<bool> {
    parse_on_off_flag("--non-agent-namespaces", raw)
}

/// Parses a `--dp-gso` flag value (`""` / `"auto"`, `"on"`, or `"off"`).
pub fn parse_dp_gso_value(raw: &str) -> anyhow::Result<String> {
    match raw.trim() {
        "" | "auto" => Ok("auto".to_string()),
        "on" => Ok("on".to_string()),
        "off" => Ok("off".to_string()),
        other => anyhow::bail!(
            "invalid --dp-gso {}: use \"auto\", \"on\", or \"off\"",
            quote(other)
        ),
    }
}

/// Validates `--dp-listen` when non-empty (must parse as `ip:port` or `:port`).
pub fn validate_dp_listen(raw: &str) -> anyhow::Result<()> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Ok(());
    }
    if let Some(port_str) = trimmed.strip_prefix(':') {
        port_str
            .parse::<u16>()
            .map_err(|e| anyhow::anyhow!("invalid --dp-listen {}: {e}", quote(raw)))?;
        return Ok(());
    }
    trimmed
        .parse::<std::net::SocketAddr>()
        .map_err(|e| anyhow::anyhow!("invalid --dp-listen {}: {e}", quote(raw)))?;
    Ok(())
}

/// Validates `--dp-port` (must be `1..=65535`).
pub fn validate_dp_port(port: u16) -> anyhow::Result<()> {
    if port == 0 {
        anyhow::bail!("invalid --dp-port 0: port must be between 1 and 65535");
    }
    Ok(())
}

fn parse_on_off_flag(flag: &str, raw: &str) -> anyhow::Result<bool> {
    match raw.trim() {
        "on" => Ok(true),
        "off" => Ok(false),
        _ => anyhow::bail!("invalid {flag} {}: use \"on\" or \"off\"", quote(raw)),
    }
}

/// How a bus runs: what agent bus start was given. agent bus start and
/// restart save them (bus/settings.json), and start reuses them for the flags
/// it isn't given.
#[derive(Serialize, Deserialize, Debug, Clone, Default, PartialEq)]
pub struct BusSettings {
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub listen: String,
    #[serde(default, deserialize_with = "null_as_empty")]
    pub remote_ops: Vec<String>,
    /// Fleet task store role (`--task-store on|off`). `None` defaults to on
    /// when `listen` is set (hub) and off on leaves.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub task_store: Option<bool>,
    /// Serving non-agent termd namespaces (`rs-stage`, `default`, etc.) over
    /// `stream` (`--non-agent-namespaces on|off`). `None` defaults to on.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub non_agent_namespaces: Option<bool>,
    /// Hub Data Plane UDP listen address (`--dp-listen`), e.g. `0.0.0.0:7423`.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub dp_listen: String,
    /// Default Data Plane UDP port (`--dp-port`), `None` = `7423`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dp_port: Option<u16>,
    /// Tight-RAM edge Data Plane profile (`--dp-edge`).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub dp_edge: bool,
    /// Data Plane UDP GSO override (`--dp-gso auto|on|off`).
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub dp_gso: String,
    /// Disable the QUIC Data Plane (`--dp-disabled`).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub dp_disabled: bool,
}

impl BusSettings {
    /// Resolved task store role: explicit `--task-store`, else on iff `--listen` is set.
    pub fn effective_task_store(&self) -> bool {
        self.task_store.unwrap_or(!self.listen.is_empty())
    }

    /// Resolved non-agent namespaces setting: explicit `--non-agent-namespaces`, else on.
    pub fn effective_non_agent_namespaces(&self) -> bool {
        self.non_agent_namespaces.unwrap_or(true)
    }

    /// Effective Data Plane UDP port (defaults to `7423`).
    pub fn effective_dp_port(&self) -> u16 {
        self.dp_port.unwrap_or(agent_bus::dp::DEFAULT_DP_PORT)
    }
}

/// Returns a single-line warning when `s` wants the task store role (either
/// via `--task-store on` or by default via `--listen`) but `remote_ops`
/// excludes `tasks`, naming the `agent bus restart --remote-ops` fix.
pub fn task_store_missing_op_warning(s: &BusSettings) -> Option<String> {
    if !s.effective_task_store() || agent_bus::remote_ops_allows(&s.remote_ops, agent_bus::OP_TASKS)
    {
        return None;
    }
    let next_ops = if s.remote_ops.is_empty() {
        agent_bus::OP_TASKS.to_string()
    } else {
        format!("{},{}", s.remote_ops.join(","), agent_bus::OP_TASKS)
    };
    Some(format!(
        "warning: task store is off (tasks not in --remote-ops); enable it with: agent bus restart --remote-ops {next_ops}"
    ))
}

/// Prints [`task_store_missing_op_warning`] as one stderr line on `ctx`, if needed.
pub fn warn_task_store_missing_op(ctx: &Ctx, s: &BusSettings) {
    if let Some(msg) = task_store_missing_op_warning(s) {
        let _ = writeln!(ctx.err(), "{msg}");
    }
}

/// Returns a single-line warning when this host has a configured local practice
/// store source (`practice/config.json`) but `remote_ops` excludes `practice`,
/// naming the `agent bus restart --remote-ops` fix. Returns `None` when no
/// practice source is configured (preserving the unconfigured no-op).
pub fn practice_store_missing_op_warning(
    data_dir: &std::path::Path,
    s: &BusSettings,
) -> Option<String> {
    let configured = agent_practice::snapshot::load_host_config(data_dir)
        .ok()
        .is_some_and(|c| !c.source.trim().is_empty());
    if !configured || agent_bus::remote_ops_allows(&s.remote_ops, agent_bus::OP_PRACTICE) {
        return None;
    }
    let next_ops = if s.remote_ops.is_empty() {
        agent_bus::OP_PRACTICE.to_string()
    } else {
        format!("{},{}", s.remote_ops.join(","), agent_bus::OP_PRACTICE)
    };
    Some(format!(
        "warning: practice store is not served to peers (practice not in --remote-ops); enable it with: agent bus restart --remote-ops {next_ops}"
    ))
}

/// Prints [`practice_store_missing_op_warning`] as one stderr line on `ctx`, if needed.
pub fn warn_practice_store_missing_op(ctx: &Ctx, s: &BusSettings) {
    let data_dir =
        std::path::PathBuf::from(agent_base::gostd::filepath::dir(&ctx.cfg().database_path));
    if let Some(msg) = practice_store_missing_op_warning(&data_dir, s) {
        let _ = writeln!(ctx.err(), "{msg}");
    }
}

impl fmt::Display for BusSettings {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if !self.listen.is_empty() {
            write!(f, "--listen {} ", self.listen)?;
        }
        if self.remote_ops.is_empty() {
            write!(f, "--remote-ops \"\"")?;
        } else {
            write!(f, "--remote-ops {}", self.remote_ops.join(","))?;
        }
        if let Some(on) = self.task_store {
            write!(f, " --task-store {}", if on { "on" } else { "off" })?;
        }
        if let Some(on) = self.non_agent_namespaces {
            write!(
                f,
                " --non-agent-namespaces {}",
                if on { "on" } else { "off" }
            )?;
        }
        if !self.dp_listen.is_empty() {
            write!(f, " --dp-listen {}", self.dp_listen)?;
        }
        if let Some(port) = self.dp_port
            && port != agent_bus::dp::DEFAULT_DP_PORT
        {
            write!(f, " --dp-port {port}")?;
        }
        if self.dp_edge {
            write!(f, " --dp-edge")?;
        }
        if !self.dp_gso.is_empty() && self.dp_gso != "auto" {
            write!(f, " --dp-gso {}", self.dp_gso)?;
        }
        if self.dp_disabled {
            write!(f, " --dp-disabled")?;
        }
        Ok(())
    }
}

/// Drops empty strings produced when clap parses `--remote-ops ""`
/// (`value_delimiter = ','` keeps `[""]` for an empty value).
pub(crate) fn clean_parsed_remote_ops(ops: &mut Vec<String>) {
    ops.retain(|op| !op.is_empty());
}

fn existing_file_mode(path: &str) -> Option<u32> {
    use std::os::unix::fs::PermissionsExt;
    std::fs::metadata(path)
        .ok()
        .map(|m| m.permissions().mode() & 0o7777)
}

pub fn bus_settings_path(ctx: &Ctx) -> String {
    filepath::join(&[&ctx.cfg().bus_dir(), "settings.json"])
}

/// Reads the saved settings: None if none were saved.
pub fn load_bus_settings(ctx: &Ctx) -> anyhow::Result<Option<BusSettings>> {
    let path = bus_settings_path(ctx);
    let data = match os::read_file(&path) {
        Ok(d) => d,
        Err(e) if e.err.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(e) => {
            return Err(anyhow::Error::new(e).context("reading the bus's saved settings"));
        }
    };
    let s: BusSettings = serde_json::from_slice(&data).map_err(|e| {
        anyhow::anyhow!(
            "reading the bus's saved settings in {path}: {e} (fix or delete it; agent bus start then saves new ones)"
        )
    })?;
    Ok(Some(s))
}

pub fn save_bus_settings(ctx: &Ctx, s: &BusSettings) -> anyhow::Result<()> {
    let path = bus_settings_path(ctx);
    let mode = existing_file_mode(&path).unwrap_or(0o644);
    let data = serde_json::to_string_pretty(s)? + "\n";
    agent_base::util::write_file_atomic(&path, data.as_bytes(), mode)?;
    Ok(())
}

/// Where a `BusSettings.remote_ops` list came from, so validation errors name
/// the actual source and a ready-to-paste fix.
#[derive(Clone, Copy, Debug)]
pub enum BusOpsSource<'a> {
    Flag,
    SavedFile(&'a str),
    RunningBus,
}

/// Refuses settings the bus would fail to start with, naming `source` and
/// printing a cleaned `--remote-ops` list when the invalid ops came from
/// `bus/settings.json` or a running bus.
pub fn check_bus_settings_from(s: &BusSettings, source: BusOpsSource<'_>) -> anyhow::Result<()> {
    validate_dp_listen(&s.dp_listen)?;
    if let Some(port) = s.dp_port {
        validate_dp_port(port)?;
    }
    if !s.dp_gso.is_empty() {
        let _ = parse_dp_gso_value(&s.dp_gso)?;
    }
    let unknown: Vec<String> = match agent_bus::validate_remote_ops_tokens(&s.remote_ops) {
        Ok(()) => return Ok(()),
        Err(agent_bus::RemoteOpsError::MixedSymbolic(sym)) => {
            let where_from = match source {
                BusOpsSource::Flag => "--remote-ops".to_string(),
                BusOpsSource::SavedFile(path) => format!("bus/settings.json ({path})"),
                BusOpsSource::RunningBus => "the running bus".to_string(),
            };
            anyhow::bail!(
                "symbolic {} in {where_from} cannot be combined with explicit op names (use `--remote-ops default`, `--remote-ops all`, or an explicit list)",
                quote(&sym)
            );
        }
        Err(agent_bus::RemoteOpsError::Unknown(bad)) => bad,
    };
    match source {
        BusOpsSource::Flag => anyhow::bail!(
            "unknown op {} in --remote-ops: the ops are {} (or default, all)",
            quote(&unknown[0]),
            agent_bus::ALL_OPS.join(", ")
        ),
        BusOpsSource::SavedFile(path) => {
            let bad = unknown
                .iter()
                .map(|op| quote(op))
                .collect::<Vec<_>>()
                .join(", ");
            match cleaned_remote_ops_csv(&s.remote_ops) {
                Some(cleaned) => anyhow::bail!(
                    "bus/settings.json ({path}) lists unknown op(s) {bad}, which this build doesn't serve: remove them from {path} or run `agent bus start --remote-ops {cleaned}` (or `agent bus restart --remote-ops {cleaned}` if the bus is running)"
                ),
                None => anyhow::bail!(
                    "bus/settings.json ({path}) lists only unknown op(s) {bad}, which this build doesn't serve: remove them from {path} and pass an explicit --remote-ops list to `agent bus start` (see `agent bus restart --help` for the valid ops)"
                ),
            }
        }
        BusOpsSource::RunningBus => {
            let bad = unknown
                .iter()
                .map(|op| quote(op))
                .collect::<Vec<_>>()
                .join(", ");
            match cleaned_remote_ops_csv(&s.remote_ops) {
                Some(cleaned) => anyhow::bail!(
                    "the running bus serves unknown op(s) {bad}, which this build doesn't serve: pass a cleaned list with `agent bus restart --remote-ops {cleaned}`"
                ),
                None => anyhow::bail!(
                    "the running bus serves only unknown op(s) {bad}, which this build doesn't serve: pass an explicit --remote-ops list to `agent bus restart` (see `agent bus restart --help` for the valid ops)"
                ),
            }
        }
    }
}

fn cleaned_remote_ops_csv(ops: &[String]) -> Option<String> {
    let valid: Vec<&str> = ops
        .iter()
        .map(String::as_str)
        .filter(|op| agent_bus::ALL_OPS.contains(op))
        .collect();
    if valid.is_empty() {
        None
    } else {
        Some(valid.join(","))
    }
}

/// Asks this host's bus how it runs: None if no bus is running.
pub fn running_bus_settings(ctx: &Ctx) -> anyhow::Result<Option<BusSettings>> {
    let info = match query_bus(ctx, Duration::from_secs(2)) {
        Err(e) if agent_bus::is_no_bus(&e) => return Ok(None),
        Err(e) => return Err(e),
        Ok(i) => i,
    };
    let remote_ops = if !info.remote_ops_mode.is_empty() {
        vec![info.remote_ops_mode]
    } else {
        info.remote_ops
    };
    Ok(Some(BusSettings {
        listen: info.listen,
        remote_ops,
        task_store: info.task_store_setting,
        non_agent_namespaces: info.non_agent_namespaces_setting,
        dp_listen: info.dp_listen,
        dp_port: info.dp_port_setting,
        dp_edge: info.dp_edge,
        dp_gso: info.dp_gso,
        dp_disabled: info.dp_disabled,
    }))
}

/// Stops the bus in its session and starts it again with s in the same
/// session, which never closes (see pause_bus_session). A bus that runs
/// elsewhere (agent bus run) isn't this command's to stop.
pub fn restart_bus(ctx: &Ctx, s: &BusSettings) -> anyhow::Result<()> {
    let host = ctx.cfg().host.clone();
    // Under its systemd unit (agent bus service), the unit restarts it.
    if let Some(unit) = super::bus_service::running_unit(ctx) {
        bus_run_command(ctx, &host, s)?;
        return super::bus_service::restart(ctx, &unit, &host, s);
    }
    check_bus_in_session(ctx)?;
    // Check it can start before stopping it.
    bus_run_command(ctx, &host, s)?;
    let log = BusLogMark::now(ctx);
    pause_bus_session(ctx)?;
    start_bus_with(ctx, &host, s, &log)
}

/// Starts the bus as host with s in its session, which pause_bus_session
/// left with a fresh shell; or, with no session and the bus service
/// installed, under its unit (which stop_running_bus stopped). A failure
/// shows what bus.log got since log was marked, and removes an empty bus
/// session if the new bus exited without coming up.
fn start_bus_with(ctx: &Ctx, host: &str, s: &BusSettings, log: &BusLogMark) -> anyhow::Result<()> {
    let run = match bus_run_command(ctx, host, s) {
        Ok(run) => run,
        Err(err) => {
            cleanup_empty_bus_session_if_idle(ctx);
            return Err(err);
        }
    };
    if let Some(unit) = super::bus_service::own_unit(ctx)
        && !ctx.termd()?.session_exists(&bus_session()).unwrap_or(false)
    {
        return super::bus_service::start(ctx, &unit, host, s);
    }
    if let Err(err) = run_bus_in(ctx, host, &run, log) {
        cleanup_empty_bus_session_on_exit(ctx, &err);
        return Err(err);
    }
    Ok(())
}

/// Fails unless this data dir's bus runs in its session, where restart can
/// stop and start it.
fn check_bus_in_session(ctx: &Ctx) -> anyhow::Result<()> {
    let session = bus_session();
    if !ctx.termd()?.session_exists(&session)? {
        anyhow::bail!(
            "the bus is running, but not in session {session} (started with agent bus run?): restart it where it runs (Ctrl-C, then the same command)"
        );
    }
    check_own_bus_session(ctx)
}

/// Stops the running bus where it runs, for start_bus_with to start it
/// again (rename): its systemd unit, or its session.
fn stop_running_bus(ctx: &Ctx) -> anyhow::Result<()> {
    if let Some(unit) = super::bus_service::running_unit(ctx) {
        return super::bus_service::stop(&unit);
    }
    check_bus_in_session(ctx)?;
    pause_bus_session(ctx)
}

/// Where the running bus runs, for restart's output.
fn bus_home(ctx: &Ctx) -> String {
    match super::bus_service::running_unit(ctx) {
        Some(unit) => format!("under systemd unit {unit}"),
        None => format!("in session {}", quote(&bus_session())),
    }
}

/// A test's stand-in for restart_bus.
type RestartFn = Box<dyn Fn(&BusSettings) -> anyhow::Result<()>>;

thread_local! {
    static TEST_RESTART_BUS: RefCell<Option<RestartFn>> = const { RefCell::new(None) };
}

/// Makes this test thread's trust changes call f instead of restarting the
/// bus (Go: tests assigning restartBusFn).
#[cfg(test)]
pub fn set_test_restart_bus(f: Option<RestartFn>) {
    TEST_RESTART_BUS.with(|r| *r.borrow_mut() = f);
}

/// Restarts the bus for `agent bus restart` (Go: restartBusFn).
fn restart_bus_fn(ctx: &Ctx, s: &BusSettings) -> anyhow::Result<()> {
    let faked = TEST_RESTART_BUS.with(|r| r.borrow().as_ref().map(|f| f(s)));
    match faked {
        Some(res) => res,
        None => restart_bus(ctx, s),
    }
}

/// Timeout for a local `reload_trust` request to `agent-busd`.
const RELOAD_TRUST_TIMEOUT: Duration = Duration::from_secs(5);

/// A test's stand-in for [`agent_bus::Conn::reload_trust`].
type ReloadTrustFn =
    Box<dyn Fn() -> Result<agent_bus::ReloadTrustResponse, agent_bus::ReloadTrustError>>;

thread_local! {
    static TEST_RELOAD_TRUST: RefCell<Option<ReloadTrustFn>> = const { RefCell::new(None) };
}

/// Makes this test thread's peer trust changes call `f` instead of sending
/// `reload_trust` to `agent-busd`.
#[cfg(test)]
pub fn set_test_reload_trust(f: Option<ReloadTrustFn>) {
    TEST_RELOAD_TRUST.with(|r| *r.borrow_mut() = f);
}

/// Asks the running bus on this host to reload peer trust live. Returns
/// `Ok(None)` when no bus is running (`ErrNoBus`).
fn reload_trust_fn(
    ctx: &Ctx,
) -> Result<Option<agent_bus::ReloadTrustResponse>, agent_bus::ReloadTrustError> {
    let nc = match ctx.bus_connect() {
        Ok(nc) => nc,
        Err(e) if agent_bus::is_no_bus(&e) => return Ok(None),
        Err(e) => return Err(agent_bus::ReloadTrustError::Failed(e)),
    };
    let faked = TEST_RELOAD_TRUST.with(|r| r.borrow().as_ref().map(|f| f()));
    let res = match faked {
        Some(res) => res,
        None => nc.reload_trust(RELOAD_TRUST_TIMEOUT),
    };
    nc.close();
    res.map(Some)
}

fn format_reload_summary(resp: &agent_bus::ReloadTrustResponse) -> String {
    let trusted = if resp.trusted.is_empty() {
        "none".to_string()
    } else {
        resp.trusted.join(", ")
    };
    let closed = match (resp.tls_closed, resp.dp_closed) {
        (0, 0) => "0 links closed".to_string(),
        (tls, 0) => format!("{} closed", plural(tls, "TLS link")),
        (0, dp) => format!("{} closed", plural(dp, "DP link")),
        (tls, dp) => format!(
            "{} and {} closed",
            plural(tls, "TLS link"),
            plural(dp, "DP link")
        ),
    };
    if resp.connect.is_empty() {
        format!("Reloaded bus trust live (trusted: {trusted}; {closed}).\n")
    } else {
        format!(
            "Reloaded bus trust live (trusted: {trusted}; {closed}; connect: {}).\n",
            resp.connect.join(", ")
        )
    }
}

pub fn run_bus_restart(ctx: &Ctx, args: &BusRestartArgs) -> anyhow::Result<()> {
    bus_restart(ctx, args, &|f| ctx.changed(f))
}

/// agent bus restart, with changed saying which flags were given
/// (ctx.changed).
pub fn bus_restart(
    ctx: &Ctx,
    args: &BusRestartArgs,
    changed: &dyn Fn(&str) -> bool,
) -> anyhow::Result<()> {
    let Some(mut s) = running_bus_settings(ctx)? else {
        anyhow::bail!(
            "no bus is running on host {}, so there is nothing to restart: agent bus start (with the saved settings, if any; add --listen 0.0.0.0:7422 on the hub)",
            ctx.cfg().host
        );
    };
    if changed("listen") {
        s.listen = args.listen.clone();
    }
    if changed("remote-ops") {
        s.remote_ops = args.remote_ops.clone();
        clean_parsed_remote_ops(&mut s.remote_ops);
    }
    if changed("task-store") {
        s.task_store = Some(parse_task_store_value(&args.task_store)?);
    }
    if changed("non-agent-namespaces") {
        s.non_agent_namespaces = Some(parse_non_agent_namespaces_value(
            &args.non_agent_namespaces,
        )?);
    }
    if changed("dp-listen") {
        validate_dp_listen(&args.dp_listen)?;
        s.dp_listen = args.dp_listen.clone();
    }
    if changed("dp-port") {
        validate_dp_port(args.dp_port)?;
        s.dp_port = Some(args.dp_port);
    }
    if changed("dp-edge") {
        s.dp_edge = args.dp_edge;
    }
    if changed("dp-gso") {
        s.dp_gso = parse_dp_gso_value(&args.dp_gso)?;
    }
    if changed("dp-disabled") {
        s.dp_disabled = args.dp_disabled;
    }
    let ops_source = if changed("remote-ops") {
        BusOpsSource::Flag
    } else {
        BusOpsSource::RunningBus
    };
    check_bus_settings_from(&s, ops_source)?;
    restart_bus_fn(ctx, &s)?;
    if let Some((pid, exe)) =
        super::bus::stale_busd_binary(std::path::Path::new(&ctx.cfg().bus_dir()))
    {
        anyhow::bail!(
            "bus restarted, but agent-busd (pid {pid}) is still running a deleted binary ({exe})"
        );
    }
    if let Err(e) = save_bus_settings(ctx, &s) {
        return Err(e.context(format!(
            "the bus restarted ({s}), but saving its settings failed"
        )));
    }
    ctx.write_out(&format!(
        "Bus restarted {} ({s}); settings saved for agent bus start\n",
        bus_home(ctx)
    ))?;
    warn_task_store_missing_op(ctx, &s);
    warn_practice_store_missing_op(ctx, &s);
    bus_status(ctx, false)
}

/// Reloads peer trust on a running bus live, unless `--no-reload`, and says
/// what happened. Never silently falls back to restarting the bus.
fn apply_trust_change(ctx: &Ctx, no_reload: bool) -> anyhow::Result<()> {
    reload_after_change(ctx, no_reload).map(|_| ())
}

/// [`apply_trust_change`], returning what the running bus applied: `None` when it runs none
/// or wasn't asked.
fn reload_after_change(
    ctx: &Ctx,
    no_reload: bool,
) -> anyhow::Result<Option<agent_bus::ReloadTrustResponse>> {
    if no_reload {
        match ctx.bus_connect() {
            Err(e) if agent_bus::is_no_bus(&e) => {
                ctx.write_out("The bus isn't running; agent bus start applies the change.\n")
            }
            Err(e) => ctx.write_out(&format!(
                "The change is saved, but checking the bus failed ({e:#}): agent bus restart applies the change.\n"
            )),
            Ok(nc) => {
                nc.close();
                ctx.write_out(
                    "Skipped reload (--no-reload); agent bus restart applies the change.\n",
                )
            }
        }?;
        return Ok(None);
    }
    match reload_trust_fn(ctx) {
        Ok(None) => {
            ctx.write_out("The bus isn't running; agent bus start applies the change.\n")?;
            Ok(None)
        }
        Ok(Some(resp)) => {
            ctx.write_out(&format_reload_summary(&resp))?;
            Ok(Some(resp))
        }
        Err(e) => {
            use agent_bus::ReloadTrustError as R;
            // Only an older agent-busd, which can't reload live, is fixed by a
            // restart; a refused reload would be refused again at start, and a
            // timed-out one may have been applied.
            let what = match &e {
                R::Unanswered => {
                    "the change is saved, but the running bus can't reload it live (agent bus restart applies the change)"
                }
                R::Timeout => "the change is saved",
                R::Refused(_) => "the change is saved, but the running bus refused to reload it",
                R::Failed(_) => "the change is saved, but reloading the running bus failed",
            };
            Err(anyhow::Error::new(e).context(what))
        }
    }
}

pub fn run_bus_trust(ctx: &Ctx, args: &BusTrustArgs) -> anyhow::Result<()> {
    let file = &args.args[0];
    let data = if file == "-" {
        let mut buf = Vec::new();
        std::io::stdin()
            .read_to_end(&mut buf)
            .map_err(|e| anyhow::anyhow!("read /dev/stdin: {e}"))?;
        buf
    } else {
        os::read_file(file)?
    };
    let mut b: PeerBundle =
        serde_json::from_slice(&data).map_err(|e| anyhow::anyhow!("reading bundle: {e}"))?;
    let cfg = ctx.cfg();
    if b.host.to_lowercase() == cfg.host.to_lowercase() {
        anyhow::bail!("bundle is for this host ({}), not a peer", quote(&b.host));
    }
    b.aka = Vec::new(); // only --renames gives a peer another name
    b.one_way = args.one_way; // this host's to say, never the bundle's
    if b.one_way {
        require_hub(ctx, &b.host)?;
    }
    if !args.renames.is_empty() {
        return trust_renamed(ctx, &args.renames, args.no_reload, b);
    }

    if let Err(e) = agent_bus::trust_peer(cfg.bus_dir(), b.clone()) {
        if let Some(same) = e.downcast_ref::<SameKeysError>() {
            anyhow::bail!("{e:#}: agent bus trust {file} --renames {}", same.peer);
        }
        return Err(e);
    }
    let mut out = format!(
        "Trusted {}: certificate pin {}\n",
        quote(&b.host),
        b.cert_sha
    );
    if !b.url.is_empty() {
        out += &format!(
            "This host will link to it at {} (unless it is the hub).\n",
            b.url
        );
    }
    ctx.write_out(&out)?;
    apply_peer_change(ctx, args.no_reload, &b.host)
}

/// Refuses on a host that isn't the hub: only the router every peer links to can hold `host`
/// to one way.
fn require_hub(ctx: &Ctx, host: &str) -> anyhow::Result<()> {
    let settings = match running_bus_settings(ctx)? {
        Some(s) => Some(s),
        None => load_bus_settings(ctx)?,
    };
    if settings.is_none_or(|s| s.listen.is_empty()) {
        anyhow::bail!(
            "{} isn't the hub (its bus doesn't run with --listen), and only the hub can hold {host} to one way: run this there",
            ctx.cfg().host
        );
    }
    Ok(())
}

/// [`apply_trust_change`] after a change to `host`'s record. If the record is one-way, says
/// so, and fails when the running bus didn't take it: the host would have full access while
/// its owner believes otherwise.
fn apply_peer_change(ctx: &Ctx, no_reload: bool, host: &str) -> anyhow::Result<()> {
    let one_way = agent_bus::load_peers(ctx.cfg().bus_dir())?
        .iter()
        .any(|p| p.host == host && p.one_way);
    let applied = reload_after_change(ctx, no_reload)?;
    if !one_way {
        return Ok(());
    }
    match applied {
        Some(r) if r.one_way.iter().any(|h| h == host) => ctx.write_out(&format!(
            "{host} is one-way: the other hosts reach it, and it can't call, watch or stand in for any of them.\n"
        )),
        Some(_) => anyhow::bail!(
            "the running agent-busd is older than one-way links, so {host} still has full access: install a current agent-busd, then agent bus restart"
        ),
        None => ctx.write_out(&format!(
            "{host} is set one-way, from when a bus next starts here with it. A bus running now still gives it full access.\n"
        )),
    }
}

pub fn run_bus_one_way(ctx: &Ctx, args: &BusOneWayArgs) -> anyhow::Result<()> {
    let on = parse_on_off_flag("one-way", &args.args[1])?;
    agent_bus::validate_host(&args.args[0])?;
    let cfg = ctx.cfg();
    let host = canonical_host(ctx, &args.args[0]);
    if host == cfg.host {
        anyhow::bail!("{host} is this host, not a peer");
    }
    if on {
        require_hub(ctx, &host)?;
    }
    let b = agent_bus::set_one_way(cfg.bus_dir(), &host, on)?;
    if !on {
        ctx.write_out(&format!(
            "{} is an ordinary peer again: it may call what this host serves, and the other hosts through it.\n",
            b.host
        ))?;
    }
    apply_peer_change(ctx, args.no_reload, &b.host)
}

/// trust --renames: b is a trusted peer's bundle under the name it was
/// renamed to.
fn trust_renamed(ctx: &Ctx, renames: &str, no_reload: bool, b: PeerBundle) -> anyhow::Result<()> {
    agent_bus::validate_host(renames)?;
    let (installed, replaced) = agent_bus::rename_peer(ctx.cfg().bus_dir(), renames, b.clone())?;
    let old = replaced.host;
    let mut out = format!(
        "Trusted {} as {old} renamed: same certificate pin {}\n",
        quote(&b.host),
        b.cert_sha
    );
    if !b.url.is_empty() {
        out += &format!(
            "This host will link to it at {} (unless it is the hub).\n",
            b.url
        );
    }
    ctx.write_out(&out)?;

    let n = ctx.store()?.rename_host(&old, &b.host).map_err(|e| {
        e.context(format!(
            "the new bundle is trusted, but updating references to {old} failed"
        ))
    })?;
    let moved = move_ssh_dest(ctx, &old, &b.host).map_err(|e| {
        e.context(format!(
            "the new bundle is trusted, but moving {old}'s ssh destination failed"
        ))
    })?;
    let mut updated = Vec::new();
    if n.agents > 0 {
        ctx.publish_changed(agent_bus::CHANGED_STATE, "");
        updated.push(format!(
            "the spawned_by of {}",
            plural(n.agents as usize, "agent")
        ));
    }
    if !moved.is_empty() {
        updated.push(format!("its ssh destination ({moved})"));
    }
    let mut out = String::new();
    if !updated.is_empty() {
        out += &format!(
            "Now naming {} instead of {old}: {}\n",
            b.host,
            updated.join(", ")
        );
    }
    if !installed.aka.is_empty() {
        out += &format!(
            "{} still reaches it (an alias).\n",
            installed.aka.join(", ")
        );
    }
    ctx.write_out(&out)?;
    apply_peer_change(ctx, no_reload, &installed.host)
}

/// Moves old's ssh destination to new, unless new has its own, returning the
/// destination moved ("" if none).
fn move_ssh_dest(ctx: &Ctx, old: &str, new: &str) -> anyhow::Result<String> {
    let mut dests = load_ssh_dests(ctx)?;
    let olds: Vec<String> = dests
        .keys()
        .filter(|h| h.eq_ignore_ascii_case(old))
        .cloned()
        .collect();
    let mut dest = String::new();
    for h in olds {
        if let Some(d) = dests.remove(&h) {
            dest = d;
        }
    }
    if dest.is_empty() {
        return Ok(String::new());
    }
    if !dests.contains_key(new) {
        dests.insert(new.to_string(), dest.clone());
    }
    save_ssh_dests(ctx, &dests)?;
    Ok(dest)
}

pub fn run_bus_untrust(ctx: &Ctx, args: &BusUntrustArgs) -> anyhow::Result<()> {
    let host = &args.args[0];
    agent_bus::validate_host(host)?;
    let cfg = ctx.cfg();
    if canonical_host(ctx, host) == cfg.host {
        anyhow::bail!("{host} is this host, not a peer");
    }
    let b = agent_bus::untrust_peer(cfg.bus_dir(), host)?;
    ctx.write_out(&format!(
        "Untrusted {} (certificate pin {})\n",
        quote(&b.host),
        b.cert_sha
    ))?;
    if b.one_way {
        ctx.write_out(
            "It was one-way. Trusting it again gives it full access, unless you add --one-way.\n",
        )?;
    }

    let mut dests = load_ssh_dests(ctx)?;
    let named: Vec<(String, String)> = dests
        .iter()
        .filter(|(h, _)| b.names(h))
        .map(|(h, d)| (h.clone(), d.clone()))
        .collect();
    for (h, d) in named {
        dests.remove(&h);
        save_ssh_dests(ctx, &dests)?;
        ctx.write_out(&format!("Removed its ssh destination ({d}).\n"))?;
    }

    if !b.url.is_empty() {
        let info = query_bus(ctx, Duration::from_secs(2)).ok();
        if info.is_none_or(|i| i.listen.is_empty()) {
            ctx.write_out(&format!(
                "{} was the hub this host links to ({}): this host now reaches no other host. To link again: agent bus trust <hub>.pub.json\n",
                b.host, b.url
            ))?;
        }
    }
    apply_trust_change(ctx, args.no_reload)?;
    ctx.write_out(&format!(
        "{} still trusts this host until it untrusts it too: on {}, agent bus untrust {}\n",
        b.host, b.host, cfg.host
    ))
}

pub fn run_bus_rename(ctx: &Ctx, args: &BusRenameArgs) -> anyhow::Result<()> {
    let cfg = ctx.cfg();
    let dir = cfg.bus_dir();
    let (old, new_name) = (cfg.host.clone(), args.args[0].clone());
    if !bus_set_up(ctx) {
        anyhow::bail!("this host ({old}) has no bus identity to rename: agent bus init --help");
    }
    agent_bus::check_rename(&dir, &old, &new_name)?;
    let mut peer_url = args.url.clone();
    let old_bundle = filepath::join(&[&dir, &format!("{old}.pub.json")]);
    if peer_url.is_empty()
        && let Ok(data) = os::read_file(&old_bundle)
        && let Ok(b) = serde_json::from_slice::<PeerBundle>(&data)
    {
        peer_url = b.url;
    }

    let running = running_bus_settings(ctx)?;
    if let Some(s) = &running {
        check_bus_settings_from(s, BusOpsSource::RunningBus)?;
    }
    let log = BusLogMark::now(ctx);
    if running.is_some() {
        stop_running_bus(ctx).map_err(|e| e.context("rename stops and starts the bus"))?;
    }

    let id = match agent_bus::rename_identity(&dir, &old, &new_name) {
        Ok(id) => id,
        Err(e) => {
            if let Some(s) = &running
                && let Err(rerr) = start_bus_with(ctx, &old, s, &log)
            {
                anyhow::bail!("{e:#} (and starting the bus again as {old} failed: {rerr:#})");
            }
            return Err(e);
        }
    };
    let path = match write_bundle(ctx, &id, &peer_url) {
        Ok(p) => p,
        Err(e) => {
            if running.is_some() {
                cleanup_empty_bus_session_if_idle(ctx);
            }
            return Err(e);
        }
    };
    if old_bundle != path {
        let _ = std::fs::remove_file(&old_bundle);
    }
    let mut out = format!(
        "Renamed this host's bus identity from {} to {} in {dir}\n",
        quote(&old),
        quote(&id.host)
    );
    out += &format!("  same certificate pin {}\n", id.cert_sha);
    out += &format!("Public bundle: {path}\n");
    if let Err(e) = ctx.write_out(&out) {
        if running.is_some() {
            cleanup_empty_bus_session_if_idle(ctx);
        }
        return Err(e);
    }
    if let Some(s) = &running {
        if let Err(e) = start_bus_with(ctx, &id.host, s, &log) {
            return Err(e.context(format!(
                "renamed, but starting the bus as {} failed",
                id.host
            )));
        }
        ctx.write_out(&format!("Restarted the bus as {} ({s}).\n", id.host))?;
    }
    ctx.write_out(&format!(
        "Agents spawned before the rename keep AGENT_HOST={old}, which now means {}.\n",
        id.host
    ))?;

    let mut peers = agent_bus::load_peers(&dir).unwrap_or_default();
    if peers.is_empty() {
        return ctx.write_out("No trusted peers to tell.\n");
    }
    let mut out = format!(
        "Each peer re-trusts this host under its new name (until the hub has, requests to <name>@{} don't reach it). Copy {path} to it, then run there:\n",
        id.host
    );
    peers.sort_by(|a, b| a.host.cmp(&b.host));
    for p in &peers {
        out += &format!(
            "  on {}: agent bus trust {}.pub.json --renames {old}\n",
            p.host, id.host
        );
    }
    ctx.write_out(&out)
}

pub fn run_bus_reissue(ctx: &Ctx, args: &BusReissueArgs) -> anyhow::Result<()> {
    let cfg = ctx.cfg();
    let dir = cfg.bus_dir();
    let host = cfg.host.clone();
    if !bus_set_up(ctx) {
        anyhow::bail!("this host ({host}) has no bus identity to reissue: agent bus init --help");
    }
    let mut peer_url = args.url.clone();
    let bundle = filepath::join(&[&dir, &format!("{host}.pub.json")]);
    if peer_url.is_empty()
        && let Ok(data) = os::read_file(&bundle)
        && let Ok(b) = serde_json::from_slice::<PeerBundle>(&data)
    {
        peer_url = b.url;
    }

    let running = running_bus_settings(ctx)?;
    if let Some(s) = &running {
        check_bus_settings_from(s, BusOpsSource::RunningBus)?;
    }
    let log = BusLogMark::now(ctx);
    if running.is_some() {
        stop_running_bus(ctx).map_err(|e| e.context("reissue stops and starts the bus"))?;
    }
    let id = match agent_bus::reissue_identity(&dir, &host) {
        Ok(id) => id,
        Err(e) => {
            if let Some(s) = &running
                && let Err(rerr) = start_bus_with(ctx, &host, s, &log)
            {
                anyhow::bail!("{e:#} (and starting the bus again failed: {rerr:#})");
            }
            return Err(e);
        }
    };
    let path = match write_bundle(ctx, &id, &peer_url) {
        Ok(p) => p,
        Err(e) => {
            if running.is_some() {
                cleanup_empty_bus_session_if_idle(ctx);
            }
            return Err(e);
        }
    };
    let mut out = format!(
        "Signed {} a new bus certificate in {dir}\n",
        quote(&id.host)
    );
    out += &format!("  same certificate pin {}\n", id.cert_sha);
    out += &format!("Public bundle: {path}\n");
    if let Err(e) = ctx.write_out(&out) {
        if running.is_some() {
            cleanup_empty_bus_session_if_idle(ctx);
        }
        return Err(e);
    }
    if let Some(s) = &running {
        start_bus_with(ctx, &id.host, s, &log)
            .map_err(|e| e.context("reissued, but starting the bus again failed"))?;
        ctx.write_out(&format!("Restarted the bus ({s}).\n"))?;
    }

    let mut peers = agent_bus::load_peers(&dir).unwrap_or_default();
    if peers.is_empty() {
        return ctx.write_out("No trusted peers to tell.\n");
    }
    let mut out = format!(
        "Each peer trusts the new certificate before it links with this host again. Copy {path} to it, then run there:\n"
    );
    peers.sort_by(|a, b| a.host.cmp(&b.host));
    for p in &peers {
        out += &format!("  on {}: agent bus trust {}.pub.json\n", p.host, id.host);
    }
    ctx.write_out(&out)
}

#[cfg(test)]
#[path = "bus_identity_test.rs"]
mod bus_identity_test;
