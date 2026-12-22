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

/// First JSON line written by the bi-stream initiator on `rmux-dp/1`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DpStreamOpenReq {
    pub service: String,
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
