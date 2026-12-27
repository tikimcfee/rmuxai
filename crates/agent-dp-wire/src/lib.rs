//! Wire contract and Tokio-free blocking clients for the Fleet Data Plane
//! (`data.sock`, `stream.sock`, and split `data_fd` binary framing).
//!
//! - Default (no features): pure `std` [`data_frame`] codec + `I10` `1+1`
//!   [`DataFrameOutbox`] + [`DataFrameReader`] with zero external dependencies.
//! - Feature `serde`: typed JSON envelopes in [`envelope`] for `data.sock`,
//!   `stream.sock`, and `rmux-dp/1` bi-stream preambles.
//! - Feature `client`: hardened Tokio-free blocking clients in [`client`]
//!   (`DataSockClient`, `DataSockListener`, `StreamSockClient`, `resolve_bus_dir`)
//!   enforcing `O_NOFOLLOW` `0700` parent checks, kernel peer-UID checks, single
//!   wall-clock deadlines, and chunk-safe `SCM_RIGHTS` line reassembly.

pub mod data_frame;

#[cfg(feature = "serde")]
pub mod envelope;

#[cfg(all(feature = "client", unix))]
pub mod client;

pub use data_frame::{
    DATA_FRAME_HEADER_LEN, DEFAULT_RT_DATAGRAM_FIFO_CAP, DEFAULT_RT_DATAGRAM_MAX_AGE, DataFrame,
    DataFrameError, DataFrameOp, DataFrameOutbox, DataFrameReadStep, DataFrameReader,
    DatagramQueuePolicy, FactoredPathMetrics, MAX_DATA_FRAME_PAYLOAD, OP_DATAGRAM,
    OP_PATH_TELEMETRY, OP_STREAM_APPEND, OP_STREAM_NEW, OP_STREAM_RESET, PATH_TELEMETRY_WIRE_LEN,
    PathTelemetry, RESET_BOTH, RESET_INBOUND, RESET_OUTBOUND, ResetDirection,
    STREAM_RESET_WIRE_LEN, TELEMETRY_CC_EVENTS_MASK, TELEMETRY_CC_EVENTS_MAX,
    TELEMETRY_CC_EVENTS_SHIFT, TELEMETRY_FLAG_CONGESTED, TELEMETRY_FLAG_HAS_FACTORED,
    TELEMETRY_FLAG_MTU_CHANGED, TELEMETRY_FLAG_STALLED_50MS, TELEMETRY_LEGACY_FLAGS_MASK,
    TELEMETRY_LOSS_PERMILLE_MASK, TELEMETRY_LOSS_PERMILLE_MAX, TELEMETRY_LOSS_PERMILLE_SHIFT,
    TELEMETRY_QUEUE_DELAY_MASK, TELEMETRY_QUEUE_DELAY_MAX, TELEMETRY_QUEUE_DELAY_SHIFT,
    read_data_frame, write_data_frame,
};

#[cfg(feature = "serde")]
pub use envelope::{
    DATA_SOCKET_FILE, DP_ERROR_CODES, DataChannelFraming, DataChannelMode, DataSockReq,
    DpChannelOpenReply, DpChannelOpenReq, DpStreamOpenReq, LinkFeedEvent, ListenerAcceptNotice,
    MAX_PREAMBLE_LINE, STREAM_ERR_BAD_REQUEST, STREAM_ERR_BUS_DOWN, STREAM_ERR_HOST_OFFLINE,
    STREAM_ERR_LOCAL, STREAM_ERR_NO_HOST, STREAM_ERR_NOT_FOUND, STREAM_ERR_NOT_READY,
    STREAM_ERR_REFUSED, STREAM_ERR_TIMEOUT, STREAM_ERR_TOO_MANY, STREAM_SOCKET_FILE,
    StreamDialError, StreamErrorCode, StreamOpenReply, StreamSockReq, data_socket_path,
    is_adhoc_capability, is_valid_dp_error_code, normalize_dp_error_code, stream_socket_path,
    validate_capability, validate_stream_service,
};

#[cfg(all(feature = "client", unix))]
pub use client::{
    AcceptError, DEFAULT_HANDSHAKE_TIMEOUT, DataListenParams, DataOpenParams, DataSockClient,
    DataSockError, DataSockListener, StreamSockClient, StreamSockError, resolve_bus_dir,
    resolve_data_socket, resolve_stream_socket,
};
