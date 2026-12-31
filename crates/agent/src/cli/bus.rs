//! `agent bus`, `agent bus init`, `agent bus export`, `agent bus trust`, `agent bus run`, `agent bus start`, `agent bus stop`, `agent bus status` (Go: internal/cli/bus.go).
//!
//! `bus run` doesn't hold the bus's router itself: it runs `agent-busd` (the
//! Zenoh router, crates/agent-busd) as a child (agent_bus::start_daemon),
//! connects to it as a local client on its unix socket, and serves the RPC
//! ops and the local status key over that session.

mod connect;
mod proc;
mod serve;
mod serve_subsystems;
mod setup;
mod signals;
mod start;
mod status;
mod stop;
mod waiter;

#[path = "bus_macos.rs"]
mod bus_macos;

use std::cell::RefCell;

use super::command::{ArgRule, Def, Doc};

pub use connect::query_bus;
pub use proc::{bus_runs_in, is_bus_run_args};
pub use serve::{
    BUS_RUN, BusRunArgs, bus_run_def, run_bus_run, run_settings, serve_bus, serve_bus_with_log,
};
pub use setup::{
    BUS_EXPORT, BUS_INIT, BUS_OPS, BUS_TRUST, BusExportArgs, BusInitArgs, BusOpsArgs, BusTrustArgs,
    bus_export_def, bus_init_def, bus_ops_def, bus_set_up, bus_trust_def, run_bus_export,
    run_bus_init, run_bus_ops, write_bundle,
};
pub use signals::BusStop;
pub use start::{
    BUS_START, BusLogMark, BusStartArgs, bus_run_command, bus_start, bus_start_def,
    check_own_bus_session, run_bus_in, run_bus_in_with, run_bus_start, start_settings,
};
pub use status::{
    BUS_STATUS, BusDataPlaneStatus, BusInfo, BusStatusArgs, bus_status, bus_status_def,
    run_bus_status,
};
pub use stop::{BUS_STOP, BusStopArgs, bus_stop_def, pause_bus_session, run_bus_stop};
pub use waiter::{
    BUS_EXITED_ECHO, BUS_EXITED_MARKER, BUS_START_TIMEOUT, BusProc, BusWait, BusWaitTiming,
    bus_exited_markers, look_for_bus, wait_for_bus,
};

// Crate-internal test-only re-exports used by sibling test modules.
#[cfg(test)]
pub(crate) use start::{bus_session_env, bus_shell_argv};
#[cfg(test)]
pub(crate) use status::{
    control_status_label, format_data_plane_status, left_out_ops, remote_ops_serves_stream,
};

// Sibling-module re-exports within `crate::cli`.
pub(super) use connect::bus_answers;
pub(super) use proc::stale_busd_binary;
pub(super) use signals::{restore_errno, save_errno};
pub(super) use start::{cleanup_empty_bus_session_if_idle, cleanup_empty_bus_session_on_exit};

// Test-only imports and re-exports for `bus_test.rs` (`use super::*;`).
#[cfg(test)]
use std::collections::{BTreeMap, HashMap};
#[cfg(test)]
use std::path::{Path, PathBuf};
#[cfg(test)]
use std::sync::Mutex;
#[cfg(test)]
use std::sync::atomic::{AtomicBool, Ordering};
#[cfg(test)]
use std::time::{Duration, Instant};

#[cfg(test)]
use agent_base::util::{ExitWatch, shell_quote};

#[cfg(test)]
use super::bus_identity::{BusSettings, save_bus_settings};
#[cfg(test)]
use super::root::Ctx;
#[cfg(test)]
use connect::connect_own_bus_with;
#[cfg(test)]
use proc::{
    TEST_STALE_BUSD, bus_processes_in, bus_runs_in_tree, exe_is_deleted, is_busd_command,
    is_our_busd_pid, watch_bus_processes_in,
};
#[cfg(test)]
use signals::{make_nonblocking_pipe, write_stop_signal_byte};
#[cfg(test)]
use start::{bus_shell_argv_for, start_bus_session};
#[cfg(test)]
use stop::{
    BusStopTiming, respawn_bus_session, stop_bus_session_with, stop_bus_session_with_signaler,
};
#[cfg(test)]
use waiter::{BusStartWaiter, SockId, wait_for_bus_with_clock};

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

  agent bus untrust <peer>       # drop a peer; reloads the running bus live
  agent bus rename <new-name>    # rename this host, keeping its key,
                                 # and print what each peer runs:
  agent bus trust <new>.pub.json --renames <old>
  agent bus restart              # restart the bus with the same settings

Coming back after a reboot (Linux):

  agent bus service install      # a systemd user unit runs the bus from boot

Peer trust changes (`trust`, `untrust`, `trust --renames`) reload a running
bus live without restarting it.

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
            super::bus_identity::bus_one_way_def(),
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

#[cfg(test)]
#[path = "bus_test.rs"]
pub(crate) mod bus_test;
