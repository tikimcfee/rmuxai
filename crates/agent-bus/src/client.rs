//! The local bus client (`ConnectLocal` in `daemon.go`) and the cross-host RPC
//! client (`internal/natsbus/rpc_client.go`).
//!
//! A [`Conn`] is a Zenoh client session of this host's router (`agent-busd`),
//! over the unix socket in the bus dir ([`crate::zconfig::client_config`]).
//! Outside it is plain blocking functions and types (rule 4): Zenoh's sync API
//! where a call returns at once, this crate's runtime where a wait must also
//! watch a [`crate::runtime::Context`]. Callbacks run on threads of our own,
//! never on Zenoh's, which can stall the session if blocked.

mod conn;
mod rpc;
mod sanitize;
mod sanitize_wire;
mod subscription;

#[cfg(test)]
mod tests_client;
#[cfg(test)]
mod tests_fixtures;
#[cfg(test)]
mod tests_sanitize;

use std::time::Duration;

use agent_base::gostd::strconv::quote;
use agent_base::gostd::time::format_duration;

use crate::contract::RestartRequest;

pub use conn::{Conn, ReloadTrustError, TrustedPeersError, connect_local, connect_local_timeout};
pub use rpc::{RPCClient, RpcClient};
pub(crate) use sanitize::clean_json;
pub use sanitize::clean_transcript_stream_frame;
pub(crate) use sanitize_wire::clean_practice_apply_response;
#[cfg(feature = "test-seams")]
#[doc(hidden)]
pub use subscription::DroppedSignal;
pub use subscription::{
    AliveToken, AliveWatch, CallbackSubscription, Msg, QueryableMatchWatch, SubscribeKey,
    Subscription,
};

/// Bounds each RPC request unless overridden.
pub const DEFAULT_RPC_TIMEOUT: Duration = Duration::from_secs(10);

/// Bounds a `fleet` request across linked hosts (`docs/FLEET.md`).
pub const FLEET_TIMEOUT: Duration = Duration::from_secs(3);

/// Bounds a `deliver` request: typing held messages into Claude waits for each
/// message to be taken in.
pub const DELIVER_TIMEOUT: Duration = Duration::from_secs(30);

/// Bounds `spawn` and `resume` requests: the far side waits out CLI startup.
pub const SPAWN_TIMEOUT: Duration = Duration::from_secs(120);

/// Default failure-bound timeout waiting for a synchronous turn-boundary
/// restart (10 minutes). Detached restarts with `timeout_ms == 0` wait
/// unbounded on bus events instead.
pub const DEFAULT_RESTART_TIMEOUT: Duration = Duration::from_secs(600);

/// Failure-bound timeout waiting for `/exit` to produce `ended` during a
/// turn-boundary restart.
pub const RESTART_EXIT_WAIT_TIMEOUT: Duration = Duration::from_secs(60);

/// Failure-bound timeout waiting for exiting CLI processes to reap via OS
/// `pidfd_open` / `kqueue` events during a turn-boundary restart.
pub const RESTART_PID_REAP_TIMEOUT: Duration = Duration::from_secs(5);

/// Computes the minimum RPC client timeout covering every server-side phase a
/// [`RestartRequest`] can execute synchronously before replying.
pub fn restart_rpc_timeout(req: &RestartRequest) -> Duration {
    if req.cancel || req.detach {
        return DEFAULT_RPC_TIMEOUT;
    }
    let explicit = (req.timeout_ms > 0).then(|| Duration::from_millis(req.timeout_ms));
    let wait_bound = explicit.unwrap_or(DEFAULT_RESTART_TIMEOUT);
    // Turn/job wait can run synchronously whenever `!req.now`, including under
    // `detach_if_busy` if a new turn or job begins right after the controller's
    // initial busy check (so the client never aborts early at ~200s while the
    // server's wait is still bounded by `wait_bound`).
    let turn_wait = if req.now { Duration::ZERO } else { wait_bound };
    let handoff_wait = if req.with_handoff {
        wait_bound
    } else {
        Duration::ZERO
    };
    let exit_wait = explicit.map_or(RESTART_EXIT_WAIT_TIMEOUT, |t| {
        RESTART_EXIT_WAIT_TIMEOUT.min(t.max(Duration::from_secs(1)))
    });
    turn_wait
        .saturating_add(handoff_wait)
        .saturating_add(exit_wait)
        .saturating_add(RESTART_PID_REAP_TIMEOUT)
        .saturating_add(SPAWN_TIMEOUT)
        .saturating_add(Duration::from_secs(15))
}

/// Bounds `stage` requests: covers daemon startup, login-shell prompt settle
/// (up to 3s), and screen capture.
pub const STAGE_TIMEOUT: Duration = Duration::from_secs(15);

/// Local connect timeout: hooks call `connect_local` on every agent event.
pub const LOCAL_CONNECT_TIMEOUT: Duration = Duration::from_millis(500);

/// Messages a subscription (or a served key) holds for its reader; more are
/// dropped, so a slow reader can't make the bus buffer without bound.
pub(crate) const QUEUE_CAPACITY: usize = 65536;

/// Opens a client connection to this host's bus.
pub type LocalConnector = Box<dyn Fn() -> anyhow::Result<Conn> + Send + Sync>;

/// An error returned by the remote host's RPC handler. Its display text is the
/// remote message unchanged (sanitized for terminal safety).
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{msg}")]
pub struct RemoteError {
    pub host: String,
    pub op: String,
    pub msg: String,
    /// The op refused the request itself ([`crate::TaskRefused`] on the
    /// serving side), so a retry cannot succeed.
    pub refused: bool,
}

/// Returned when no bus answered a request for `host` and `op`: nothing serves
/// it, or a link's access-control list refused it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NoRespondersError {
    pub host: String,
    pub op: String,
    pub hint: Option<String>,
}

impl std::fmt::Display for NoRespondersError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "no bus answering for host {} (is its bus running and linked, and does it allow {}?)",
            quote(&self.host),
            quote(&self.op),
        )?;
        if let Some(hint) = &self.hint {
            write!(f, "; {hint}")?;
        }
        Ok(())
    }
}

impl std::error::Error for NoRespondersError {}

/// Returned when `host` did not reply to `op` before `timeout` elapsed.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error(
    "host {} did not answer {} within {}",
    quote(.host),
    .op,
    format_duration(*.timeout)
)]
pub struct TimeoutError {
    pub host: String,
    pub op: String,
    pub timeout: Duration,
}

/// Returned by [`Conn::alive_now`] / [`Conn::alive_now_ctx`] when Zenoh's
/// liveliness query timed out before every route finalized. Carries the
/// `partial_keys` already collected before the timeout so best-effort callers
/// do not lose them.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("asking for liveliness on {key}: {detail}")]
pub struct AliveTimeoutError {
    pub key: String,
    pub detail: String,
    pub partial_keys: Vec<String>,
}

/// Reports whether `err` is [`NoRespondersError`] (nothing serves the host's op).
pub fn is_no_responders(err: &anyhow::Error) -> bool {
    err.chain()
        .any(|e| e.downcast_ref::<NoRespondersError>().is_some())
}

/// Reports whether `err` is [`TimeoutError`] (the request timed out waiting for a reply).
pub fn is_timeout(err: &anyhow::Error) -> bool {
    err.chain()
        .any(|e| e.downcast_ref::<TimeoutError>().is_some())
}

/// Reports whether `err` means `host` did not answer the op at all
/// ([`NoRespondersError`] or [`TimeoutError`]), as opposed to a [`RemoteError`]
/// returned by the handler or a local bus failure: the host is down, not linked,
/// or its bus doesn't serve the op.
pub fn is_unanswered(err: &anyhow::Error) -> bool {
    is_no_responders(err) || is_timeout(err)
}

/// Whether `err` is a task store's typed refusal: [`crate::TaskRefused`] in
/// this process, or a remote reply marked `refused`.
pub fn is_refused(err: &anyhow::Error) -> bool {
    err.chain().any(|e| {
        e.downcast_ref::<crate::TaskRefused>().is_some()
            || e.downcast_ref::<RemoteError>().is_some_and(|r| r.refused)
    })
}
