//! Fleet Data Plane core (`rmux-dp/1` over `quinn 0.11` + pinned fleet mTLS).
//!
//! Runs inside `agent-busd` (keeping `crates/agent` 100% Tokio-free) and
//! exposes:
//! - `<bus_dir>/dp.sock` (`SCM_RIGHTS` FD-passing IPC to `agent bus run`)
//! - `<bus_dir>/data.sock` (Phase 2a `reliable_stream` + fleet-trusted `adhoc/*`
//!   + Phase 3a/3b split `(ctrl_fd, data_fd)` `latest_wins` & RFC 9221 datagrams)
//!
//! Modules:
//! - [`tls`]: Per-host SPKI SHA-256 pinning (`PinnedServerVerifier`,
//!   `PinnedClientVerifier`, `PeerTrustTable`, explicit `ring` provider).
//! - [`config`]: Single `quinn` transport/endpoint/priority/cap config builder.
//! - [`preamble`]: Backward-compatible 1-line JSON bi-stream open request & reply
//!   (Phase 1 `{"service":...}` + Phase 2/3 `{"capability":...}`).
//! - [`close`]: Full 6-row close-semantics bridge (`UnixStream` <-> QUIC stream)
//!   with zero reliance on `quinn::SendStream::drop`.
//! - [`data_frame`]: Exact `0x01..=0x05` `data_fd` binary framing, 24-byte
//!   `PathTelemetry`, and `I10` `1+1` partial-write outbox.
//! - [`channel`]: Per-connection `ChannelMux`, `latest_wins` uni-streams,
//!   `I8`/`I9`-paced RFC 9221 datagrams, `M5` piggybacked `PATH_TELEMETRY`, and
//!   ephemeral FD-bound `ListenerRegistry`.
//! - [`data_sock`]: Local `<bus_dir>/data.sock` server (`0600`, UID-checked).
//! - [`endpoint`]: `DpEndpoint`, symmetric bidirectional streams & data channels,
//!   event-driven hub->leaf nudge waiters, event-driven idle close, single
//!   `ConnectionLost` retry, and event-cleared UDP failure cache.
//! - [`ipc`]: Cross-platform `SCM_RIGHTS` `<bus_dir>/dp.sock` server & blocking
//!   client bridging `agent bus run` <-> `agent-busd`.

pub mod channel;
pub mod close;
pub mod config;
pub mod data_frame;
pub mod data_sock;
pub mod endpoint;
pub mod ipc;
pub mod preamble;
pub mod tls;

#[cfg(test)]
mod tests;

pub use channel::{
    ChannelAuditSink, ChannelInboundEvent, ChannelMux, ERR_SUPERSEDED, ERR_UNKNOWN_CHANNEL,
    ListenerAcceptNotice, ListenerRegistry, ListenerSlotGuard, ListenerSpec, MAX_PENDING_DATAGRAMS,
    OutboundDatagramQueue, RegisteredListener, SplitChannelPumpParams, TelemetryTracker,
    TokenBucket, datagram_policy_for_capability, effective_datagram_max_bps,
    is_sequential_rt_capability, run_split_channel_data_fd_pump, telemetry_enabled_for_policy,
    usable_datagram_payload,
};
pub use close::{
    BridgeExitReason, BridgeOutcome, BridgeRole, ERR_BRIDGE_ERROR, ERR_CLIENT_CLOSED,
    ERR_CONN_IDLE, ERR_PREAMBLE_REJECTED, ERR_SHUTDOWN, ERR_TARGET_CLOSED, ExplicitSendStream,
    bridge_stream,
};
pub use config::{
    DEFAULT_ADHOC_DATAGRAM_MAX_BPS, DEFAULT_CONNECT_TIMEOUT, DEFAULT_DATAGRAM_MAX_BPS,
    DEFAULT_DATAGRAM_SEND_BUFFER, DEFAULT_DP_PORT, DEFAULT_INITIAL_MTU,
    DEFAULT_KEEP_ALIVE_INTERVAL, DEFAULT_MAX_ACK_DELAY, DEFAULT_MAX_IDLE_TIMEOUT, DEFAULT_MIN_MTU,
    DEFAULT_MTU_MINIMUM_CHANGE, DEFAULT_MTU_UPPER_BOUND, DEFAULT_PACKET_THRESHOLD,
    DEFAULT_REORDERING_THRESHOLD, DEFAULT_RESOLVE_TIMEOUT, DESKTOP_DATAGRAM_RECEIVE_BUFFER,
    DESKTOP_RECEIVE_WINDOW, DESKTOP_SEND_WINDOW, DESKTOP_STREAM_RECEIVE_WINDOW,
    DESKTOP_UDP_SOCKET_BUFFER, DpConfig, EDGE_DATAGRAM_RECEIVE_BUFFER, EDGE_RECEIVE_WINDOW,
    EDGE_SEND_WINDOW, EDGE_STREAM_RECEIVE_WINDOW, EDGE_UDP_SOCKET_BUFFER, HARD_MAX_DATAGRAM_BPS,
    MAX_ADHOC_PER_CALLER, MAX_CHANNELS_PER_CALLER, MAX_CHANNELS_PER_HOST, PRIO_BACKGROUND,
    PRIO_CONTROL, PRIO_INTERACTIVE, PRIO_MEDIA_STATE, PRIO_TRANSCRIPT, peer_dp_addr,
    priority_for_capability, priority_for_service, priority_for_uni_stream,
};
pub use data_frame::{
    DATA_FRAME_HEADER_LEN, DEFAULT_RT_DATAGRAM_FIFO_CAP, DEFAULT_RT_DATAGRAM_MAX_AGE, DataFrame,
    DataFrameError, DataFrameOp, DataFrameOutbox, DataFrameOutboxTokioExt, DataFrameReadStep,
    DataFrameReader, DataFrameReaderState, DatagramQueuePolicy, FactoredPathMetrics,
    MAX_DATA_FRAME_PAYLOAD, OP_DATAGRAM, OP_PATH_TELEMETRY, OP_STREAM_APPEND, OP_STREAM_NEW,
    OP_STREAM_RESET, PATH_TELEMETRY_WIRE_LEN, PathTelemetry, RESET_BOTH, RESET_INBOUND,
    RESET_OUTBOUND, ResetDirection, STREAM_RESET_WIRE_LEN, TELEMETRY_CC_EVENTS_MASK,
    TELEMETRY_CC_EVENTS_MAX, TELEMETRY_CC_EVENTS_SHIFT, TELEMETRY_FLAG_CONGESTED,
    TELEMETRY_FLAG_HAS_FACTORED, TELEMETRY_FLAG_MTU_CHANGED, TELEMETRY_FLAG_STALLED_50MS,
    TELEMETRY_LEGACY_FLAGS_MASK, TELEMETRY_LOSS_PERMILLE_MASK, TELEMETRY_LOSS_PERMILLE_MAX,
    TELEMETRY_LOSS_PERMILLE_SHIFT, TELEMETRY_QUEUE_DELAY_MASK, TELEMETRY_QUEUE_DELAY_MAX,
    TELEMETRY_QUEUE_DELAY_SHIFT, read_data_frame, write_data_frame,
};
pub use data_sock::{DATA_SOCKET_FILE, DataSockServer, data_socket_path};
pub use endpoint::{
    ActiveStreamGuard, DpDialOutcome, DpDialParams, DpEndpoint, DpOpenError, DpReload, DpStats,
    NudgeSender, OpenedDpBiStream, ResolvedTarget, TargetCloseHook, TargetResolver,
    nudge_sender_fn, target_resolver_fn,
};
pub use ipc::{
    DP_SOCKET_FILE, DpAuditHandlerFn, DpIpcAuditEvent, DpIpcClient, DpIpcNudgeReq, DpIpcNudgeResp,
    DpIpcReq, DpIpcResp, DpIpcServer, DpIpcTargetReq, DpIpcTargetResp, DpNudgeHandlerFn,
    MAX_IPC_FRAME_BYTES, MAX_PASS_FDS, dp_socket_path, recv_fd_frame_async, recv_fd_frame_blocking,
    recv_one_fd_blocking, recv_split_pair_blocking, recv_with_fds_blocking, send_fd_frame_async,
    send_fd_frame_blocking, send_split_pair_async, send_with_fds_async, verify_peer_uid,
};
pub use preamble::{
    DP_ERROR_CODES, DataChannelFraming, DataChannelMode, DpChannelOpenReply, DpChannelOpenReq,
    DpInboundOpenReq, DpStreamOpenReq, MAX_PREAMBLE_LINE, PreambleError, is_adhoc_capability,
    is_valid_dp_error_code, normalize_dp_error_code, read_channel_open_reply,
    read_inbound_open_req, read_open_reply, read_open_req, validate_capability,
    write_channel_open_reply, write_channel_open_req, write_open_reply, write_open_req,
};
pub use tls::{
    DP_ALPN, PeerTrustTable, PinnedClientVerifier, PinnedServerVerifier, build_client_tls_config,
    build_server_tls_config, parse_identity_key_der, sni_for_host, verified_peer_host,
};
