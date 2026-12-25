//! Local `<bus_dir>/control.sock` server hosted inside `agent bus run`.
//!
//! Serves multiplexed NDJSON control operations over a mode-0600, UID-checked
//! Unix socket (zero Zenoh dependency for local UI/CLI clients):
//! - `hello`: returns local host identity, `(bus_instance, host_ver)`,
//!   `stream_socket`, and server capabilities.
//! - `rpc`: dispatches bus RPC ops locally in-process (`RpcServer::dispatch_local`
//!   as `Caller::verified(own_host)`, zero `bus.sock` reconnects), remotely over
//!   `serve_bus`'s live `nc` (`RpcClient::call_raw` with `clean_json`), to the
//!   discovered task store (`target: "tasks"`), or across all hosts in parallel
//!   (`target: "all"`). Rejects `OP_STREAM` (which uses `stream.sock`).
//! - `events_subscribe`: streams own-host events exclusively from
//!   `HostVersionFunnel::fanout()` strictly after `host_ver` bumps (M3), and
//!   remote-host + liveliness events from one shared subscription on `nc` that
//!   excludes own-host `Put` keys.
//! - `focus_set` / `focus_clear`: writes `host_state["focus/<client>"]`,
//!   publishes `rmux/<host>/focus/<client>`, and auto-clears any client still
//!   owned by a connection immediately on EOF/disconnect without clobbering a
//!   newer connection that reclaimed the same client name.
//!
//! Every connection enforces a bounded outbound queue; a slow subscriber (or
//! one that stops reading) is immediately unsubscribed, keeps only the
//! unwritten tail of any partially-written frame plus a terminal
//! `{"ev":"closing","reason":"slow_subscriber",...}` frame, and flushes it on
//! `POLLOUT` (bounded memory, zero timers, immediately wakeable on server
//! shutdown) so a client that resumes reading sees whole NDJSON lines followed
//! by the closing event. Active connections are capped at [`MAX_CONTROL_CONNS`]
//! (`64`).

mod conn;
mod dispatch;
mod events;
mod focus;
mod framing;
mod local_ops;
mod peer_caller;
mod rpc;
mod server;
mod spawn;
#[cfg(test)]
mod tests;

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::AtomicU64;
use std::time::Duration;

use agent_bus::{
    Conn, Context, HostVersionState, OP_CAPTURE, OP_FLEET, OP_INDEX, OP_LOGS, OP_MANAGE, OP_ROSTER,
    OP_STATE, OP_STATUS, RpcServer,
};
use agent_wire::{
    CAP_READ_FILE, CAP_ROSTER, OP_MANAGE_BACKUP, OP_MANAGE_PRUNE, OP_MANAGE_TRACK,
    OP_MANAGE_UNTRACK, OP_OUTBOX_APPENDED, OP_VIEW,
};

use super::bus_sock::bus_dir_file_path;
use super::root::CtxShare;

use events::{LocalEventsHub, RemoteEventsHub};
use focus::FocusRegistry;
use spawn::SpawnTracker;

#[cfg(test)]
pub(crate) use peer_caller::PeerCaller;
#[cfg(test)]
pub(crate) use server::ControlStatusHandle;
pub(crate) use server::{ControlServer, ControlServerConfig, OutboxKickFn};
#[cfg(test)]
pub(crate) use spawn::ControlSpawnHook;

/// Socket filename inside `<data dir>/bus/` served by `agent bus run`.
pub(crate) const BUS_CONTROL_SOCKET_FILE: &str = "control.sock";

/// Advisory flock guarding `control.sock` across overlapping `agent bus run`
/// restarts so a successor waits on a kernel lock event for the predecessor to
/// unlink `control.sock` before binding.
pub(crate) const BUS_CONTROL_LOCK_FILE: &str = "control.lock";

/// Maximum length of a single incoming NDJSON request line on `control.sock`.
pub(crate) const MAX_CONTROL_REQ_LINE: usize = 64 * 1024;

/// Maximum incoming bytes processed per outer `recv` iteration on a single
/// connection so a flood (e.g. bare newlines) cannot starve shutdown checks or
/// outbound flushing.
const MAX_CONTROL_RECV_BYTES_PER_ITER: usize = 64 * 1024;

/// Maximum length of a single outgoing NDJSON response line on `control.sock`.
pub(crate) const MAX_CONTROL_RESP_LINE: usize = 16 * 1024 * 1024;

/// Default maximum buffered outbound event bytes per `control.sock` subscriber
/// before transitioning it to slow-subscriber close.
///
/// Also acts as the implicit per-event frame ceiling: a single encoded event
/// line larger than `max_event_out_bytes` cannot fit inside the subscriber's
/// outbound event queue and triggers the same `slow_subscriber` closing notice.
/// Normal bus events carry compact metadata (status, lifecycle, focus, message
/// preview, session, changed), well under a few KiB.
pub(crate) const DEFAULT_MAX_CONTROL_EVENT_OUT_BYTES: usize = 256 * 1024;

/// Hard ceiling on total queued outbound bytes (RPC replies + events) per
/// connection so a client that never reads cannot exhaust memory (gives
/// headroom for concurrent `OP_READ_FILE` replies up to 11.2 MiB each).
const MAX_CONTROL_TOTAL_OUT_BYTES: usize = 128 * 1024 * 1024;

/// Maximum concurrent client connections accepted on `control.sock`.
/// Connections beyond this cap receive a `ControlClosingEvent` with
/// `reason: "too_many_connections"` and are closed immediately.
pub(crate) const MAX_CONTROL_CONNS: usize = 64;

/// Bounds concurrent in-flight RPC workers spawned for a single `control.sock`
/// connection.
const MAX_CONTROL_RPC_IN_FLIGHT_PER_CONN: usize = 16;

/// Bounds remote peer fan-out worker threads per `target: "all"` RPC request.
const MAX_ALL_FANOUT_PARALLELISM: usize = 8;

/// Read-only bus RPC ops allowed with `target: "all"` fan-out.
pub(crate) const CONTROL_ALL_TARGET_OPS: &[&str] = &[
    OP_MANAGE, OP_FLEET, OP_STATUS, OP_ROSTER, OP_STATE, OP_LOGS, OP_CAPTURE, OP_INDEX,
];

/// Local-only `control.sock` RPC ops that execute strictly in-process on this
/// host and are NEVER registered in `agent_bus::ALL_OPS`, `RpcServer`
/// queryables, or Zenoh peer ACLs.
pub(crate) const LOCAL_ONLY_OPS: &[&str] = &[
    OP_VIEW,
    OP_MANAGE_BACKUP,
    OP_MANAGE_PRUNE,
    OP_MANAGE_TRACK,
    OP_MANAGE_UNTRACK,
    OP_OUTBOX_APPENDED,
];

/// Bounds initial remote-event subscription flush.
const SUBSCRIBE_FLUSH_TIMEOUT: Duration = Duration::from_secs(2);

/// Bounds focus publish flushes on `nc`.
const FOCUS_FLUSH_TIMEOUT: Duration = Duration::from_secs(1);

/// Capabilities advertised in `Hello` replies.
const CONTROL_CAPABILITIES: &[&str] = &[
    "rpc",
    "events",
    "focus",
    "transcript",
    "view",
    "manage_ops",
    "events_unsubscribe",
    "transcript_tail",
    "transcript_session",
    CAP_ROSTER,
    CAP_READ_FILE,
];

/// Terminal frame written via the `/dev/null` reserve FD under `EMFILE`.
const CONTROL_EMFILE_REPLY: &[u8] =
    br#"{"ev":"closing","reason":"too_many_open_files","message":"too many open files on bus control server"}"#;

/// Optional test-only hooks for [`ControlServer::start_with_test_hooks`].
#[cfg(test)]
#[derive(Default)]
pub(crate) struct ControlTestHooks {
    pub peer_caller: Option<PeerCaller>,
    pub spawn_hook: Option<ControlSpawnHook>,
}

/// Test-only runtime hooks and instrumentation attached to [`ControlShared`].
#[cfg(test)]
struct ControlTestRuntime {
    status: ControlStatusHandle,
    sock_sndbuf: Option<libc::c_int>,
    max_recv_bytes_per_iter: usize,
    peer_caller_override: Option<PeerCaller>,
    spawn_hook: Option<ControlSpawnHook>,
}

/// Returns the absolute path `<bus_dir>/control.sock`.
pub(crate) fn control_socket_path(bus_dir: &Path) -> PathBuf {
    bus_dir_file_path(bus_dir, BUS_CONTROL_SOCKET_FILE)
}

/// Returns the absolute path `<bus_dir>/control.lock`.
pub(crate) fn control_lock_path(bus_dir: &Path) -> PathBuf {
    bus_dir_file_path(bus_dir, BUS_CONTROL_LOCK_FILE)
}

/// Shared state owned by a running [`ControlServer`] and referenced by every
/// active client connection and background RPC/spawn worker.
struct ControlShared {
    own_host: String,
    bus_dir: PathBuf,
    stream_socket: String,
    data_socket: Option<PathBuf>,
    nc: Conn,
    rpc: Arc<RpcServer>,
    host_ver: Arc<HostVersionState>,
    local_hub: LocalEventsHub,
    remote_hub: Arc<RemoteEventsHub>,
    focus: FocusRegistry,
    ctx_share: Option<CtxShare>,
    serves_tasks: bool,
    max_event_out_bytes: usize,
    next_conn_id: AtomicU64,
    spawn_tracker: Arc<SpawnTracker>,
    outbox_kick: Arc<std::sync::OnceLock<OutboxKickFn>>,
    stop_ctx: Context,
    #[cfg(test)]
    test_runtime: ControlTestRuntime,
}

impl ControlShared {
    fn recv_bytes_per_iter(&self) -> usize {
        #[cfg(test)]
        {
            self.test_runtime.max_recv_bytes_per_iter
        }
        #[cfg(not(test))]
        {
            MAX_CONTROL_RECV_BYTES_PER_ITER
        }
    }

    /// Resolves `host` against `own_host`, static `peers/*.json`, and live
    /// Zenoh `rmux/*/alive` hosts so mixed-case transitive spokes resolve
    /// cleanly even without a local peer file.
    pub(super) fn resolve_host(&self, host: &str) -> String {
        let alive = self.remote_hub.alive_hosts_snapshot();
        agent_bus::canonical_host_with_extra(
            &self.bus_dir,
            &self.own_host,
            host,
            alive.iter().map(String::as_str),
        )
    }
}
