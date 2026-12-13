//! `agent bus untrust`, `agent bus rename`, `agent bus restart`, and `agent bus
//! trust`'s run (Go: internal/cli/bus_identity.go).
//!
//! Changing trust, and renaming this host. agent-busd builds its router's
//! TLS trust, the hub it dials and its access control from the trusted peers
//! when it starts, so a trust change applies when the bus restarts: untrust
//! and trust --renames restart it themselves.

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
destination (agent bus ssh), then restarts the bus so the peer is dropped
at once (--no-restart leaves that to agent bus restart). Friction links
and agents' spawned_by that name it stay, as history.

Untrusting on one side is enough to cut the link: the hub refuses a peer
it doesn't pin, and a leaf no longer dials a hub it doesn't trust. The
other side keeps listing this host until it untrusts it too."#,
    example: r#"  agent bus untrust old-laptop
  agent bus untrust hub --no-restart"#,
    args: ArgRule::Exact(1),
    ..Doc::DEFAULT
};

/// The flags and arguments of `agent bus untrust`.
#[derive(clap::Args, Debug, Clone)]
pub struct BusUntrustArgs {
    #[arg(
        long = "no-restart",
        help = "Don't restart the bus; agent bus restart applies the change"
    )]
    pub no_restart: bool,
    /// The positional arguments, checked against BUS_UNTRUST.args.
    #[arg(hide = true)]
    pub args: Vec<String>,
}

pub fn bus_untrust_def() -> Def {
    leaf!(BUS_UNTRUST, BusUntrustArgs, run_bus_untrust)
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
--non-agent-namespaces it was running with: what agent bus trust needs
to apply.

Give any of those flags to change just that setting, e.g. --remote-ops
with the whole list peers may call, --task-store on|off for the fleet
task store role (default: on when --listen is set, off otherwise), or
--non-agent-namespaces on|off for serving non-agent termd namespaces
(rs-wall, default, etc.) over stream (default: on; agents is
always served). The settings it restarts with are saved, as agent bus
start saves them, so a later agent bus start (after a reboot, say) runs
the same way. A list saved by an earlier agent stays as saved: give the
whole list to serve what the default now serves (every op).

  every op:   --remote-ops list,status,capture,send,respond,keys,spawn,friction,logs,resume,fleet,template,manage,roster,stage,state,index,tasks,practice,cleanup,revive,restart,stream,transcript"#,
    example: r#"  agent bus restart
  agent bus restart --task-store on
  agent bus restart --non-agent-namespaces off
  agent bus restart --remote-ops list,status,capture,send,respond,friction,logs,fleet,template,manage,roster,state,stream   # narrowed: no keys, spawn, resume or cleanup"#,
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
        help = "The ops peers may call on this host instead: the whole list",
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
        help = "Serve non-agent termd namespaces (rs-wall, default, etc.) over stream instead: on or off (default: on)"
    )]
    pub non_agent_namespaces: String,
    /// The positional arguments, checked against BUS_RESTART.args.
    #[arg(hide = true)]
    pub args: Vec<String>,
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
    /// Serving non-agent termd namespaces (`rs-wall`, `default`, etc.) over
    /// `stream` (`--non-agent-namespaces on|off`). `None` defaults to on.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub non_agent_namespaces: Option<bool>,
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
}

/// Returns a single-line warning when `s` wants the task store role (either
/// via `--task-store on` or by default via `--listen`) but `remote_ops`
/// excludes `tasks`, naming the `agent bus restart --remote-ops` fix.
pub fn task_store_missing_op_warning(s: &BusSettings) -> Option<String> {
    if !s.effective_task_store() || s.remote_ops.iter().any(|o| o == agent_bus::OP_TASKS) {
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
    if !configured || s.remote_ops.iter().any(|o| o == agent_bus::OP_PRACTICE) {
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
        Ok(())
    }
}

/// Drops empty strings produced when clap parses `--remote-ops ""`
/// (`value_delimiter = ','` keeps `[""]` for an empty value).
pub(crate) fn clean_parsed_remote_ops(ops: &mut Vec<String>) {
    ops.retain(|op| !op.is_empty());
}

/// Removes any ops in [`agent_bus::RETIRED_OPS`] from `s.remote_ops`, returning
/// the deduplicated retired op names removed (in first-seen order).
fn strip_retired_ops(s: &mut BusSettings) -> Vec<String> {
    let mut removed = Vec::new();
    s.remote_ops.retain(|op| {
        if agent_bus::is_retired_op(op) {
            if !removed.iter().any(|r| r == op) {
                removed.push(op.clone());
            }
            false
        } else {
            true
        }
    });
    removed
}

fn existing_file_mode(path: &str) -> Option<u32> {
    use std::os::unix::fs::PermissionsExt;
    std::fs::metadata(path)
        .ok()
        .map(|m| m.permissions().mode() & 0o7777)
}

/// Replaces only the `"remote_ops"` field inside the parsed JSON object from
/// `raw`, preserving unknown/extra fields during retired-op migration.
fn rewrite_migrated_settings_json(raw: &[u8], cleaned_ops: &[String]) -> anyhow::Result<String> {
    let mut value: serde_json::Value = serde_json::from_slice(raw)?;
    if let Some(obj) = value.as_object_mut() {
        obj.insert("remote_ops".to_string(), serde_json::to_value(cleaned_ops)?);
    }
    Ok(serde_json::to_string_pretty(&value)? + "\n")
}

pub fn bus_settings_path(ctx: &Ctx) -> String {
    filepath::join(&[&ctx.cfg().bus_dir(), "settings.json"])
}

fn load_bus_settings_inner(ctx: &Ctx, persist: bool) -> anyhow::Result<Option<BusSettings>> {
    let path = bus_settings_path(ctx);
    let data = match os::read_file(&path) {
        Ok(d) => d,
        Err(e) if e.err.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(e) => {
            return Err(anyhow::Error::new(e).context("reading the bus's saved settings"));
        }
    };
    let mut s: BusSettings = serde_json::from_slice(&data).map_err(|e| {
        anyhow::anyhow!(
            "reading the bus's saved settings in {path}: {e} (fix or delete it; agent bus start then saves new ones)"
        )
    })?;
    let removed = strip_retired_ops(&mut s);
    if persist && !removed.is_empty() {
        let noun = if removed.len() == 1 { "op" } else { "ops" };
        let existing_mode = existing_file_mode(&path);
        if existing_mode.is_some_and(|m| (m & 0o200) == 0) {
            let _ = writeln!(
                ctx.err(),
                "note: ignoring retired remote {noun} {} in read-only bus/settings.json (terminal views now use stream)",
                removed.join(", ")
            );
        } else {
            let mode = existing_mode.unwrap_or(0o644);
            let res = rewrite_migrated_settings_json(&data, &s.remote_ops).and_then(|rewritten| {
                agent_base::util::write_file_atomic(&path, rewritten.as_bytes(), mode)
            });
            match res {
                Ok(()) => {
                    let _ = writeln!(
                        ctx.err(),
                        "note: removed retired remote {noun} {} from bus/settings.json (terminal views now use stream)",
                        removed.join(", ")
                    );
                }
                Err(e) => {
                    let _ = writeln!(
                        ctx.err(),
                        "note: ignoring retired remote {noun} {} from bus/settings.json (terminal views now use stream; could not rewrite {path}: {e:#})",
                        removed.join(", ")
                    );
                }
            }
        }
    }
    Ok(Some(s))
}

/// Reads the saved settings: None if none were saved. Any retired ops
/// (`screen`, `input`) are stripped on read, the cleaned file is rewritten
/// once (preserving its file mode and any unknown JSON fields, or left
/// untouched when read-only), and one notice naming them is printed to stderr.
pub fn load_bus_settings(ctx: &Ctx) -> anyhow::Result<Option<BusSettings>> {
    load_bus_settings_inner(ctx, true)
}

/// Like [`load_bus_settings`], but strips retired ops in memory without
/// rewriting `bus/settings.json` or emitting migration notices (for read-only
/// queries and `--dry-run`).
pub fn load_bus_settings_readonly(ctx: &Ctx) -> anyhow::Result<Option<BusSettings>> {
    load_bus_settings_inner(ctx, false)
}

const RETIRED_MUX_LOCK_FILE: &str = "mux.lock";
const RETIRED_MUX_SOCKET_FILE: &str = "mux.sock";

fn open_existing_no_follow(path: &std::path::Path) -> std::io::Result<std::fs::File> {
    use std::os::unix::fs::OpenOptionsExt;

    let mut rw = std::fs::OpenOptions::new();
    rw.read(true).write(true).custom_flags(libc::O_NOFOLLOW);
    match rw.open(path) {
        Ok(f) => Ok(f),
        Err(e) if e.kind() == std::io::ErrorKind::PermissionDenied => std::fs::OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_NOFOLLOW)
            .open(path),
        Err(e) => Err(e),
    }
}

enum SockCleanup {
    Absent,
    Removed,
    LeftAlone,
}

fn remove_stale_retired_mux_sock(ctx: &Ctx, sock_path: &std::path::Path) -> SockCleanup {
    use std::os::unix::fs::FileTypeExt;
    use std::os::unix::net::UnixStream;

    match std::fs::symlink_metadata(sock_path) {
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => SockCleanup::Absent,
        Err(e) => {
            let _ = writeln!(
                ctx.err(),
                "note: leaving retired bus/mux.sock in place (stat failed: {e})"
            );
            SockCleanup::LeftAlone
        }
        Ok(m) if !m.file_type().is_socket() => {
            let _ = writeln!(
                ctx.err(),
                "note: leaving retired bus/mux.sock in place (not a Unix socket)"
            );
            SockCleanup::LeftAlone
        }
        Ok(_) => match UnixStream::connect(sock_path) {
            Ok(_) => {
                let _ = writeln!(
                    ctx.err(),
                    "note: leaving retired bus/mux.sock in place (another process is listening on it)"
                );
                SockCleanup::LeftAlone
            }
            Err(e) if e.kind() == std::io::ErrorKind::ConnectionRefused => {
                match std::fs::remove_file(sock_path) {
                    Ok(()) => SockCleanup::Removed,
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound => SockCleanup::Absent,
                    Err(e) => {
                        let _ = writeln!(
                            ctx.err(),
                            "note: leaving retired bus/mux.sock in place (remove failed: {e})"
                        );
                        SockCleanup::LeftAlone
                    }
                }
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => SockCleanup::Absent,
            Err(e) => {
                let _ = writeln!(
                    ctx.err(),
                    "note: leaving retired bus/mux.sock in place (probing socket failed: {e})"
                );
                SockCleanup::LeftAlone
            }
        },
    }
}

/// Removes leftover retired `bus/mux.lock` (and stale `bus/mux.sock` if
/// present) once on `bus start` or `bus run`, only if no process holds a flock
/// on `mux.lock` (checked via non-blocking `flock`; if held, both files are
/// left alone and a stderr notice explains why).
pub(crate) fn cleanup_retired_mux_files(ctx: &Ctx) {
    use std::os::unix::fs::MetadataExt;

    use super::bus_sock::{LockAttempt, try_flock_nonblocking};

    let bus_dir = std::path::PathBuf::from(ctx.cfg().bus_dir());
    let lock_path = bus_dir.join(RETIRED_MUX_LOCK_FILE);
    let sock_path = bus_dir.join(RETIRED_MUX_SOCKET_FILE);

    match std::fs::symlink_metadata(&lock_path) {
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            if matches!(
                remove_stale_retired_mux_sock(ctx, &sock_path),
                SockCleanup::Removed
            ) {
                let _ = writeln!(
                    ctx.err(),
                    "note: removed retired bus/mux.sock (terminal views now use stream.sock)"
                );
            }
            return;
        }
        Err(e) => {
            let _ = writeln!(
                ctx.err(),
                "note: leaving retired bus/mux.lock in place (stat failed: {e})"
            );
            return;
        }
        Ok(m) if !m.file_type().is_file() => {
            let _ = writeln!(
                ctx.err(),
                "note: leaving retired bus/mux.lock in place (not a regular file)"
            );
            return;
        }
        Ok(_) => {}
    }

    let file = match open_existing_no_follow(&lock_path) {
        Ok(f) => f,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return,
        Err(e) => {
            let _ = writeln!(
                ctx.err(),
                "note: leaving retired bus/mux.lock in place (open failed: {e})"
            );
            return;
        }
    };
    let fd_meta = match file.metadata() {
        Ok(m) if m.file_type().is_file() => m,
        Ok(_) => {
            let _ = writeln!(
                ctx.err(),
                "note: leaving retired bus/mux.lock in place (not a regular file)"
            );
            return;
        }
        Err(e) => {
            let _ = writeln!(
                ctx.err(),
                "note: leaving retired bus/mux.lock in place (fstat failed: {e})"
            );
            return;
        }
    };

    let locked_file = match try_flock_nonblocking(file) {
        Ok(LockAttempt::Acquired(f)) => f,
        Ok(LockAttempt::Contended(_)) => {
            let _ = writeln!(
                ctx.err(),
                "note: leaving retired bus/mux.lock in place (lock is held by another process)"
            );
            return;
        }
        Err(e) => {
            let _ = writeln!(
                ctx.err(),
                "note: leaving retired bus/mux.lock in place ({e:#})"
            );
            return;
        }
    };

    match std::fs::symlink_metadata(&lock_path) {
        Ok(cur) if cur.dev() == fd_meta.dev() && cur.ino() == fd_meta.ino() => {}
        Ok(_) => {
            let _ = writeln!(
                ctx.err(),
                "note: leaving retired bus/mux.lock in place (file was replaced while checking lock)"
            );
            return;
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return,
        Err(e) => {
            let _ = writeln!(
                ctx.err(),
                "note: leaving retired bus/mux.lock in place (stat failed: {e})"
            );
            return;
        }
    }

    let sock_state = remove_stale_retired_mux_sock(ctx, &sock_path);
    let lock_removed = match std::fs::remove_file(&lock_path) {
        Ok(()) => true,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => false,
        Err(e) => {
            let _ = writeln!(
                ctx.err(),
                "note: leaving retired bus/mux.lock in place (remove failed: {e})"
            );
            false
        }
    };
    drop(locked_file);

    match (lock_removed, sock_state) {
        (true, SockCleanup::Removed) => {
            let _ = writeln!(
                ctx.err(),
                "note: removed retired bus/mux.lock and bus/mux.sock (terminal views now use stream.sock)"
            );
        }
        (true, _) => {
            let _ = writeln!(
                ctx.err(),
                "note: removed retired bus/mux.lock (terminal views now use stream.sock)"
            );
        }
        (false, SockCleanup::Removed) => {
            let _ = writeln!(
                ctx.err(),
                "note: removed retired bus/mux.sock (terminal views now use stream.sock)"
            );
        }
        (false, _) => {}
    }
}

pub fn save_bus_settings(ctx: &Ctx, s: &BusSettings) -> anyhow::Result<()> {
    let path = bus_settings_path(ctx);
    let mode = existing_file_mode(&path).unwrap_or(0o644);
    let data = serde_json::to_string_pretty(s)? + "\n";
    agent_base::util::write_file_atomic(&path, data.as_bytes(), mode)?;
    Ok(())
}

/// Refuses settings the bus would fail to start with, before a restart stops
/// the running one.
pub fn check_bus_settings(s: &BusSettings) -> anyhow::Result<()> {
    for op in &s.remote_ops {
        if !agent_bus::ALL_OPS.contains(&op.as_str()) {
            if let Some(retired) = agent_bus::RETIRED_OPS.iter().find(|r| r.name == op) {
                if !retired.replaced_by.is_empty() {
                    anyhow::bail!(
                        "retired op {} in --remote-ops: replaced by {} (remove {} from --remote-ops)",
                        quote(op),
                        quote(retired.replaced_by),
                        quote(op)
                    );
                }
                anyhow::bail!(
                    "retired op {} in --remote-ops (remove {} from --remote-ops)",
                    quote(op),
                    quote(op)
                );
            }
            anyhow::bail!(
                "unknown op {} in --remote-ops: the ops are {}",
                quote(op),
                agent_bus::ALL_OPS.join(", ")
            );
        }
    }
    Ok(())
}

fn running_bus_settings_inner(ctx: &Ctx, notify: bool) -> anyhow::Result<Option<BusSettings>> {
    let info = match query_bus(ctx, Duration::from_secs(2)) {
        Err(e) if agent_bus::is_no_bus(&e) => return Ok(None),
        Err(e) => return Err(e),
        Ok(i) => i,
    };
    let mut s = BusSettings {
        listen: info.listen,
        remote_ops: info.remote_ops,
        task_store: info.task_store_setting,
        non_agent_namespaces: info.non_agent_namespaces_setting,
    };
    let removed = strip_retired_ops(&mut s);
    if notify && !removed.is_empty() {
        let noun = if removed.len() == 1 { "op" } else { "ops" };
        let _ = writeln!(
            ctx.err(),
            "note: removed retired remote {noun} {} from running bus settings (terminal views now use stream)",
            removed.join(", ")
        );
    }
    Ok(Some(s))
}

/// Asks this host's bus how it runs: None if no bus is running. Any retired
/// ops (`screen`, `input`) reported by an older running bus are stripped with
/// one stderr notice naming them.
pub fn running_bus_settings(ctx: &Ctx) -> anyhow::Result<Option<BusSettings>> {
    running_bus_settings_inner(ctx, true)
}

/// Like [`running_bus_settings`], but strips retired ops quietly (for
/// `--dry-run` previews).
pub fn running_bus_settings_readonly(ctx: &Ctx) -> anyhow::Result<Option<BusSettings>> {
    running_bus_settings_inner(ctx, false)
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

/// Restarts the bus for a trust change (Go: restartBusFn).
fn restart_bus_fn(ctx: &Ctx, s: &BusSettings) -> anyhow::Result<()> {
    let faked = TEST_RESTART_BUS.with(|r| r.borrow().as_ref().map(|f| f(s)));
    match faked {
        Some(res) => res,
        None => restart_bus(ctx, s),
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
    check_bus_settings(&s)?;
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

/// Restarts a running bus so a trust change takes effect, unless --no-restart,
/// and says what happened.
fn apply_trust_change(ctx: &Ctx, no_restart: bool) -> anyhow::Result<()> {
    if no_restart {
        return match query_bus(ctx, Duration::from_secs(2)) {
            Err(e) if agent_bus::is_no_bus(&e) => {
                ctx.write_out("The bus isn't running; agent bus start applies the change.\n")
            }
            Err(e) => ctx.write_out(&format!(
                "Couldn't ask the bus how it runs ({e:#}): agent bus restart applies the change.\n"
            )),
            Ok(_) => ctx.write_out("Restart the bus to apply: agent bus restart\n"),
        };
    }
    match running_bus_settings(ctx) {
        Err(e) => ctx.write_out(&format!(
            "Couldn't ask the bus how it runs ({e:#}): agent bus restart applies the change.\n"
        )),
        Ok(None) => ctx.write_out("The bus isn't running; agent bus start applies the change.\n"),
        Ok(Some(s)) => {
            if let Err(e) = restart_bus_fn(ctx, &s) {
                return Err(e.context("the change is saved, but restarting the bus failed"));
            }
            ctx.write_out(&format!(
                "Restarted the bus ({s}), so the change applies now.\n"
            ))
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
    if !args.renames.is_empty() {
        return trust_renamed(ctx, &args.renames, args.no_restart, b);
    }
    if args.no_restart {
        anyhow::bail!(
            "--no-restart goes with --renames: a plain trust doesn't restart the bus (agent bus restart does)"
        );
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
    out += "Restart the bus to apply: agent bus restart\n";
    ctx.write_out(&out)
}

/// trust --renames: b is a trusted peer's bundle under the name it was
/// renamed to.
fn trust_renamed(ctx: &Ctx, renames: &str, no_restart: bool, b: PeerBundle) -> anyhow::Result<()> {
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
    apply_trust_change(ctx, no_restart)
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
    apply_trust_change(ctx, args.no_restart)?;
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
