//! One-line JSON bi-stream preamble for `rmux-dp/1` (`J1`, Checklist #4).
//!
//! Because every QUIC connection is mutually authenticated to a verified fleet
//! host, each bidirectional stream carries a single newline-terminated JSON
//! request (`{"service":"..."}\n`, `<= 4096 B`) followed by a single
//! newline-terminated [`StreamOpenReply`] (`<= 4096 B`), after which raw
//! stream bytes flow immediately in both directions.

use serde::{Deserialize, Serialize};

use crate::contract::{
    STREAM_ERR_BAD_REQUEST, STREAM_ERR_BUS_DOWN, STREAM_ERR_HOST_OFFLINE, STREAM_ERR_NO_HOST,
    STREAM_ERR_NOT_FOUND, STREAM_ERR_NOT_READY, STREAM_ERR_REFUSED, STREAM_ERR_TIMEOUT,
    STREAM_ERR_TOO_MANY, StreamOpenReply, validate_stream_service,
};
use crate::stream::StreamErrorCode;

/// Maximum byte length (including trailing `\n`) of a preamble request or reply line.
pub const MAX_PREAMBLE_LINE: usize = 4096;

/// The exact 9 `stream.sock` remote error codes permitted on `rmux-dp/1` replies.
pub const DP_ERROR_CODES: [&str; 9] = [
    STREAM_ERR_NO_HOST,
    STREAM_ERR_HOST_OFFLINE,
    STREAM_ERR_NOT_READY,
    STREAM_ERR_BUS_DOWN,
    STREAM_ERR_TIMEOUT,
    STREAM_ERR_REFUSED,
    STREAM_ERR_NOT_FOUND,
    STREAM_ERR_TOO_MANY,
    STREAM_ERR_BAD_REQUEST,
];

/// Returns `true` iff `code` is one of the 9 exact remote `stream.sock` error codes.
pub fn is_valid_dp_error_code(code: &str) -> bool {
    DP_ERROR_CODES.contains(&code)
}

/// Parses a remote error code from a `StreamOpenReply`, mapping any unknown or
/// local-only code safely to [`StreamErrorCode::Refused`].
pub fn normalize_dp_error_code(code: &str) -> StreamErrorCode {
    if is_valid_dp_error_code(code) {
        StreamErrorCode::parse(code)
    } else {
        StreamErrorCode::Refused
    }
}

/// First JSON line written by the bi-stream initiator on `rmux-dp/1` for
/// Phase 1 `stream.sock` services (`{"service":"..."}\n`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DpStreamOpenReq {
    pub service: String,
}

/// Transport mode of a `data.sock` channel (`PLAN.md §4.1`, Phase 2a/3a/3b).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DataChannelMode {
    #[default]
    ReliableStream,
    Datagram,
    LatestWins,
}

impl DataChannelMode {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::ReliableStream => "reliable_stream",
            Self::Datagram => "datagram",
            Self::LatestWins => "latest_wins",
        }
    }
}

/// Wire framing hint for `reliable_stream` data channels.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DataChannelFraming {
    #[default]
    Raw,
    LenU32,
}

impl DataChannelFraming {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Raw => "raw",
            Self::LenU32 => "len_u32",
        }
    }
}

/// Validates a `data.sock` capability string (e.g., `adhoc/<agent>/<proto>/v<n>`,
/// `index.sync/v1`, `stage.tiles/v1`, `stage.video/v1`, `stage.state/v1`).
pub fn validate_capability(capability: &str) -> Result<(), String> {
    if capability.is_empty() || capability.len() > 128 {
        return Err("capability must be 1 to 128 bytes".to_string());
    }
    if capability.starts_with('/') || capability.ends_with('/') {
        return Err(format!(
            "invalid capability {capability:?}: must not start or end with '/'"
        ));
    }
    let mut seg_count = 0usize;
    for seg in capability.split('/') {
        seg_count += 1;
        if seg.is_empty() || seg == "." || seg == ".." {
            return Err(format!(
                "invalid capability {capability:?}: empty or dot path segment"
            ));
        }
        if !seg
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
        {
            return Err(format!(
                "invalid capability {capability:?}: segments may only contain [A-Za-z0-9._-]"
            ));
        }
    }
    if capability.starts_with("adhoc/") && seg_count < 3 {
        return Err(format!(
            "invalid adhoc capability {capability:?}: expected adhoc/<agent>/<proto>[/v<n>]"
        ));
    }
    Ok(())
}

/// Returns `true` when `capability` belongs to the ephemeral `adhoc/*` namespace.
#[must_use]
pub fn is_adhoc_capability(capability: &str) -> bool {
    capability.starts_with("adhoc/")
}

fn is_zero_u16(v: &u16) -> bool {
    *v == 0
}

/// First JSON line written by the bi-stream initiator on `rmux-dp/1` for
/// Phase 2a/3a/3b `data.sock` channels (`<= 4096 B`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct DpChannelOpenReq {
    pub capability: String,
    #[serde(default)]
    pub mode: DataChannelMode,
    #[serde(default)]
    pub paired_control: bool,
    #[serde(default)]
    pub framing: DataChannelFraming,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_bandwidth_bps: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_msg_bytes: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub meta: Option<serde_json::Value>,
}

impl DpChannelOpenReq {
    /// Whether this channel delivers split `(ctrl_fd, data_fd)` FDs with binary
    /// `0x01..=0x05` framing on `data_fd` (`paired_control == true`, `datagram`,
    /// or `latest_wins`), vs an in-place/single-FD `reliable_stream`.
    #[must_use]
    pub const fn uses_split_fds(&self) -> bool {
        self.paired_control
            || matches!(
                self.mode,
                DataChannelMode::Datagram | DataChannelMode::LatestWins
            )
    }
}

/// Target reply on the same QUIC bi-stream for [`DpChannelOpenReq`] (`<= 4096 B`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct DpChannelOpenReply {
    pub ok: bool,
    #[serde(default, skip_serializing_if = "is_zero_u16")]
    pub channel_id: u16,
    #[serde(default, skip_serializing_if = "is_zero_u16")]
    pub max_datagram_payload: u16,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mode: Option<DataChannelMode>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub paired_control: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub meta: Option<serde_json::Value>,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub code: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub message: String,
}

impl DpChannelOpenReply {
    pub fn ok(
        channel_id: u16,
        max_datagram_payload: u16,
        mode: DataChannelMode,
        paired_control: bool,
        meta: Option<serde_json::Value>,
    ) -> Self {
        Self {
            ok: true,
            channel_id,
            max_datagram_payload,
            mode: Some(mode),
            paired_control,
            meta,
            code: String::new(),
            message: String::new(),
        }
    }

    pub fn err(code: impl Into<String>, message: impl Into<String>) -> Self {
        let code_str = code.into();
        let normalized = if is_valid_dp_error_code(&code_str) {
            code_str
        } else {
            STREAM_ERR_REFUSED.to_string()
        };
        Self {
            ok: false,
            channel_id: 0,
            max_datagram_payload: 0,
            mode: None,
            paired_control: false,
            meta: None,
            code: normalized,
            message: message.into(),
        }
    }
}

/// Dispatched inbound bi-stream preamble (backward-compatible across Phase 1
/// `{"service":...}` and Phase 2/3 `{"capability":...}`).
#[derive(Debug, Clone, PartialEq)]
pub enum DpInboundOpenReq {
    Service(DpStreamOpenReq),
    Channel(DpChannelOpenReq),
}

/// Errors reading or writing the `rmux-dp/1` stream open preamble.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum PreambleError {
    #[error("preamble line exceeds {MAX_PREAMBLE_LINE} bytes")]
    TooLong,
    #[error("peer closed stream before completing preamble")]
    Closed,
    #[error("preamble is not valid UTF-8")]
    InvalidUtf8,
    #[error("invalid preamble JSON: {0}")]
    InvalidJson(String),
    #[error("invalid service name: {0}")]
    InvalidService(String),
    #[error("QUIC connection lost during preamble: {0}")]
    ConnectionLost(String),
    #[error("peer reset stream during preamble (code {0})")]
    Reset(u64),
    #[error("peer stopped stream during preamble (code {0})")]
    Stopped(u64),
    #[error("preamble I/O error: {0}")]
    Io(String),
}

impl PreambleError {
    /// Reports whether this error indicates the underlying QUIC connection died
    /// (eligible for the `I6` single-retry path).
    pub fn is_connection_lost(&self) -> bool {
        matches!(self, Self::ConnectionLost(_))
    }
}

/// Writes the 1-line JSON open request `{"service":"..."}\n` to `send`.
pub async fn write_open_req(
    send: &mut quinn::SendStream,
    service: &str,
) -> Result<(), PreambleError> {
    validate_stream_service(service).map_err(|e| PreambleError::InvalidService(e.to_string()))?;
    let req = DpStreamOpenReq {
        service: service.to_string(),
    };
    write_json_line(send, &req).await
}

/// Reads and validates the 1-line JSON open request from `recv`, returning the
/// parsed request alongside any pipelined application bytes that arrived after
/// the terminating `\n`.
pub async fn read_open_req(
    recv: &mut quinn::RecvStream,
) -> Result<(DpStreamOpenReq, Vec<u8>), PreambleError> {
    let (line, leftover) = read_json_line(recv, MAX_PREAMBLE_LINE).await?;
    let text = std::str::from_utf8(&line).map_err(|_| PreambleError::InvalidUtf8)?;
    let req: DpStreamOpenReq =
        serde_json::from_str(text).map_err(|e| PreambleError::InvalidJson(e.to_string()))?;
    validate_stream_service(&req.service)
        .map_err(|e| PreambleError::InvalidService(e.to_string()))?;
    Ok((req, leftover))
}

/// Reads and dispatches either a Phase 1 `{"service":"..."}` request or a
/// Phase 2/3 `{"capability":"...",...}` data-channel open request on the same
/// QUIC bi-stream (100% backward-compatible with Phase 1!).
pub async fn read_inbound_open_req(
    recv: &mut quinn::RecvStream,
) -> Result<(DpInboundOpenReq, Vec<u8>), PreambleError> {
    let (line, leftover) = read_json_line(recv, MAX_PREAMBLE_LINE).await?;
    let text = std::str::from_utf8(&line).map_err(|_| PreambleError::InvalidUtf8)?;
    let val: serde_json::Value =
        serde_json::from_str(text).map_err(|e| PreambleError::InvalidJson(e.to_string()))?;
    let Some(obj) = val.as_object() else {
        return Err(PreambleError::InvalidJson(
            "open preamble must be a JSON object".to_string(),
        ));
    };
    let has_service = obj.contains_key("service");
    let has_capability = obj.contains_key("capability");
    match (has_service, has_capability) {
        (true, false) => {
            let req: DpStreamOpenReq = serde_json::from_value(val)
                .map_err(|e| PreambleError::InvalidJson(e.to_string()))?;
            validate_stream_service(&req.service)
                .map_err(|e| PreambleError::InvalidService(e.to_string()))?;
            Ok((DpInboundOpenReq::Service(req), leftover))
        }
        (false, true) => {
            let req: DpChannelOpenReq = serde_json::from_value(val)
                .map_err(|e| PreambleError::InvalidJson(e.to_string()))?;
            validate_capability(&req.capability).map_err(PreambleError::InvalidService)?;
            if req.max_msg_bytes == Some(0) {
                return Err(PreambleError::InvalidJson(
                    "max_msg_bytes must be > 0".to_string(),
                ));
            }
            Ok((DpInboundOpenReq::Channel(req), leftover))
        }
        (true, true) => Err(PreambleError::InvalidJson(
            "preamble must specify either 'service' or 'capability', not both".to_string(),
        )),
        (false, false) => Err(PreambleError::InvalidJson(
            "preamble missing required 'service' or 'capability' field".to_string(),
        )),
    }
}

/// Writes the 1-line JSON data-channel open request (`<= 4096 B`) to `send`.
pub async fn write_channel_open_req(
    send: &mut quinn::SendStream,
    req: &DpChannelOpenReq,
) -> Result<(), PreambleError> {
    validate_capability(&req.capability).map_err(PreambleError::InvalidService)?;
    if req.max_msg_bytes == Some(0) {
        return Err(PreambleError::InvalidJson(
            "max_msg_bytes must be > 0".to_string(),
        ));
    }
    write_json_line(send, req).await
}

/// Writes the 1-line JSON [`DpChannelOpenReply`] (`<= 4096 B`) to `send`.
pub async fn write_channel_open_reply(
    send: &mut quinn::SendStream,
    reply: &DpChannelOpenReply,
) -> Result<(), PreambleError> {
    let mut normalized = reply.clone();
    if !normalized.ok && !is_valid_dp_error_code(&normalized.code) {
        normalized.code = STREAM_ERR_REFUSED.to_string();
    }
    write_json_line(send, &normalized).await
}

/// Reads a 1-line JSON [`DpChannelOpenReply`] (`<= 4096 B`) from `recv`, returning
/// the reply alongside any pipelined application bytes arriving after `\n`.
pub async fn read_channel_open_reply(
    recv: &mut quinn::RecvStream,
) -> Result<(DpChannelOpenReply, Vec<u8>), PreambleError> {
    let (line, leftover) = read_json_line(recv, MAX_PREAMBLE_LINE).await?;
    let text = std::str::from_utf8(&line).map_err(|_| PreambleError::InvalidUtf8)?;
    let mut reply: DpChannelOpenReply =
        serde_json::from_str(text).map_err(|e| PreambleError::InvalidJson(e.to_string()))?;
    if !reply.ok {
        reply.code = normalize_dp_error_code(&reply.code).as_str().to_string();
    }
    Ok((reply, leftover))
}

/// Writes the 1-line JSON [`StreamOpenReply`] (`<= 4096 B`) to `send`.
///
/// Clears `init_window` (not used on QUIC) and ensures error replies carry one
/// of the 9 exact remote error codes.
pub async fn write_open_reply(
    send: &mut quinn::SendStream,
    reply: &StreamOpenReply,
) -> Result<(), PreambleError> {
    let mut normalized = reply.clone();
    normalized.init_window = 0;
    if !normalized.ok && !is_valid_dp_error_code(&normalized.code) {
        normalized.code = STREAM_ERR_REFUSED.to_string();
    }
    write_json_line(send, &normalized).await
}

/// Reads a 1-line JSON [`StreamOpenReply`] (`<= 4096 B`) from `recv`, returning
/// the reply alongside any pipelined application bytes that arrived after `\n`.
pub async fn read_open_reply(
    recv: &mut quinn::RecvStream,
) -> Result<(StreamOpenReply, Vec<u8>), PreambleError> {
    let (line, leftover) = read_json_line(recv, MAX_PREAMBLE_LINE).await?;
    let text = std::str::from_utf8(&line).map_err(|_| PreambleError::InvalidUtf8)?;
    let mut reply: StreamOpenReply =
        serde_json::from_str(text).map_err(|e| PreambleError::InvalidJson(e.to_string()))?;
    if !reply.ok {
        reply.code = normalize_dp_error_code(&reply.code).as_str().to_string();
    }
    Ok((reply, leftover))
}

async fn write_json_line<T: Serialize>(
    send: &mut quinn::SendStream,
    value: &T,
) -> Result<(), PreambleError> {
    let mut buf =
        serde_json::to_vec(value).map_err(|e| PreambleError::InvalidJson(e.to_string()))?;
    if buf.len() + 1 > MAX_PREAMBLE_LINE {
        return Err(PreambleError::TooLong);
    }
    buf.push(b'\n');
    send.write_all(&buf).await.map_err(map_write_err)
}

async fn read_json_line(
    recv: &mut quinn::RecvStream,
    max_len: usize,
) -> Result<(Vec<u8>, Vec<u8>), PreambleError> {
    let mut acc = Vec::with_capacity(128);
    let mut tmp = [0u8; 512];
    loop {
        let n = match recv.read(&mut tmp).await {
            Ok(Some(n)) => n,
            Ok(None) => return Err(PreambleError::Closed),
            Err(quinn::ReadError::ConnectionLost(e)) => {
                return Err(PreambleError::ConnectionLost(e.to_string()));
            }
            Err(quinn::ReadError::Reset(code)) => {
                return Err(PreambleError::Reset(code.into_inner()));
            }
            Err(e) => return Err(PreambleError::Io(e.to_string())),
        };
        let chunk = &tmp[..n];
        if let Some(pos) = chunk.iter().position(|&b| b == b'\n') {
            if acc.len() + pos + 1 > max_len {
                return Err(PreambleError::TooLong);
            }
            acc.extend_from_slice(&chunk[..pos]);
            if acc.last() == Some(&b'\r') {
                acc.pop();
            }
            let leftover = chunk[pos + 1..].to_vec();
            return Ok((acc, leftover));
        }
        if acc.len() + chunk.len() >= max_len {
            return Err(PreambleError::TooLong);
        }
        acc.extend_from_slice(chunk);
    }
}

fn map_write_err(err: quinn::WriteError) -> PreambleError {
    match err {
        quinn::WriteError::ConnectionLost(e) => PreambleError::ConnectionLost(e.to_string()),
        quinn::WriteError::Stopped(code) => PreambleError::Stopped(code.into_inner()),
        other => PreambleError::Io(other.to_string()),
    }
}
