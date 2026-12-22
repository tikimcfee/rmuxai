//! Fleet Data Plane core (`rmux-dp/1` over `quinn 0.11` + pinned fleet mTLS).
//!
//! Runs inside `agent-busd` (keeping `crates/agent` 100% Tokio-free) and
//! bridges to `agent bus run` via `<bus_dir>/dp.sock` (`SCM_RIGHTS` FD passing).
//!
//! Modules:
//! - [`tls`]: Per-host SPKI SHA-256 pinning (`PinnedServerVerifier`,
//!   `PinnedClientVerifier`, `PeerTrustTable`, explicit `ring` provider).
//! - [`config`]: Single `quinn` transport/endpoint/priority config builder.
//! - [`preamble`]: 1-line JSON bi-stream open request & `StreamOpenReply`.
//! - [`close`]: Full 6-row close-semantics bridge (`UnixStream` <-> QUIC stream)
//!   with zero reliance on `quinn::SendStream::drop`.
//! - [`endpoint`]: `DpEndpoint`, symmetric bidirectional streams, event-driven
//!   hub->leaf nudge waiters, event-driven idle close, single `ConnectionLost`
//!   retry, and event-cleared UDP failure cache.
//! - [`ipc`]: Cross-platform `SCM_RIGHTS` `<bus_dir>/dp.sock` server & blocking
//!   client bridging `agent bus run` <-> `agent-busd`.

pub mod close;
pub mod config;
pub mod endpoint;
pub mod ipc;
pub mod preamble;
pub mod tls;

#[cfg(test)]
mod tests;

pub use close::{
    BridgeExitReason, BridgeOutcome, BridgeRole, ERR_BRIDGE_ERROR, ERR_CLIENT_CLOSED,
    ERR_CONN_IDLE, ERR_PREAMBLE_REJECTED, ERR_SHUTDOWN, ERR_TARGET_CLOSED, ExplicitSendStream,
    bridge_stream,
};
pub use config::{
    DEFAULT_CONNECT_TIMEOUT, DEFAULT_DATAGRAM_SEND_BUFFER, DEFAULT_DP_PORT, DEFAULT_INITIAL_MTU,
    DEFAULT_KEEP_ALIVE_INTERVAL, DEFAULT_MAX_ACK_DELAY, DEFAULT_MAX_IDLE_TIMEOUT, DEFAULT_MIN_MTU,
    DEFAULT_MTU_MINIMUM_CHANGE, DEFAULT_MTU_UPPER_BOUND, DEFAULT_PACKET_THRESHOLD,
    DEFAULT_REORDERING_THRESHOLD, DESKTOP_DATAGRAM_RECEIVE_BUFFER, DESKTOP_RECEIVE_WINDOW,
    DESKTOP_STREAM_RECEIVE_WINDOW, DpConfig, EDGE_DATAGRAM_RECEIVE_BUFFER, EDGE_RECEIVE_WINDOW,
    EDGE_STREAM_RECEIVE_WINDOW, PRIO_BACKGROUND, PRIO_INTERACTIVE, PRIO_TRANSCRIPT, peer_dp_addr,
    priority_for_service,
};
pub use endpoint::{
    ActiveStreamGuard, DpDialOutcome, DpDialParams, DpEndpoint, DpOpenError, DpStats, NudgeSender,
    OpenedDpBiStream, ResolvedTarget, TargetCloseHook, TargetResolver, nudge_sender_fn,
    target_resolver_fn,
};
pub use ipc::{
    DP_SOCKET_FILE, DpIpcClient, DpIpcNudgeReq, DpIpcNudgeResp, DpIpcReq, DpIpcResp, DpIpcServer,
    DpIpcTargetReq, DpIpcTargetResp, DpNudgeHandlerFn, MAX_IPC_FRAME_BYTES, dp_socket_path,
    recv_fd_frame_async, recv_fd_frame_blocking, send_fd_frame_async, send_fd_frame_blocking,
    verify_peer_uid,
};
pub use preamble::{
    DP_ERROR_CODES, DpStreamOpenReq, MAX_PREAMBLE_LINE, PreambleError, is_valid_dp_error_code,
    normalize_dp_error_code, read_open_reply, read_open_req, write_open_reply, write_open_req,
};
pub use tls::{
    DP_ALPN, PeerTrustTable, PinnedClientVerifier, PinnedServerVerifier, build_client_tls_config,
    build_server_tls_config, parse_identity_key_der, sni_for_host, verified_peer_host,
};
