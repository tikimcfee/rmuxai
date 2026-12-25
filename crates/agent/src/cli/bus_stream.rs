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

mod conn;
mod dp;
mod resolver;
mod server;
mod splice;

#[cfg(test)]
mod test_support;
#[cfg(test)]
mod tests_dp;
#[cfg(test)]
mod tests_dp_caps;
#[cfg(test)]
mod tests_server;
#[cfg(test)]
mod tests_termd;

use std::path::{Path, PathBuf};
use std::time::Duration;

use agent_bus::{DEFAULT_RPC_TIMEOUT, StreamCounts};

use super::bus_sock::bus_dir_file_path;

pub(crate) use dp::{StreamDpConfig, handle_dp_nudge, new_channel_audit_handler};
pub(crate) use resolver::BusServiceResolver;
#[cfg(test)]
pub(crate) use server::LocalStreamTestHooks;
pub(crate) use server::{StreamServer, StreamServerConfig};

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

/// Default `StreamServerConfig::open_timeout`.
pub(crate) const DEFAULT_STREAM_OPEN_TIMEOUT: Duration = DEFAULT_RPC_TIMEOUT;

/// Returns the absolute path `<bus_dir>/stream.sock`.
pub(crate) fn stream_socket_path(bus_dir: &Path) -> PathBuf {
    bus_dir_file_path(bus_dir, BUS_STREAM_SOCKET_FILE)
}

/// Returns the absolute path `<bus_dir>/stream.lock`.
pub(crate) fn stream_lock_path(bus_dir: &Path) -> PathBuf {
    bus_dir_file_path(bus_dir, BUS_STREAM_LOCK_FILE)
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
