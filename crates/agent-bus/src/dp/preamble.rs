//! One-line JSON bi-stream preamble I/O for `rmux-dp/1` (`J1`, Checklist #4).
//!
//! All wire structs, enums, error-code sets, and validators live canonically in
//! [`agent_dp_wire::envelope`] and are re-exported here; this module provides
//! only the async `quinn` stream readers/writers.

use serde::Serialize;

pub use agent_dp_wire::{
    DP_ERROR_CODES, DataChannelFraming, DataChannelMode, DpChannelOpenReply, DpChannelOpenReq,
    DpStreamOpenReq, MAX_PREAMBLE_LINE, is_adhoc_capability, is_valid_dp_error_code,
    normalize_dp_error_code, validate_capability,
};

use crate::contract::{STREAM_ERR_REFUSED, StreamOpenReply, validate_stream_service};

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
/// parsed request alongside any pipelined application bytes after `\n`.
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
/// QUIC bi-stream (100% backward-compatible with Phase 1).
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
