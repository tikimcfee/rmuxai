//! Typed JSON control envelopes and error codes for `<bus_dir>/data.sock`,
//! `<bus_dir>/stream.sock`, and `rmux-dp/1` QUIC bi-stream preambles.

use std::fmt;
use std::path::{Path, PathBuf};

use serde::{Deserialize, Deserializer, Serialize};

/// Socket filename inside `<bus_dir>/` for Fleet Data Plane channels.
pub const DATA_SOCKET_FILE: &str = "data.sock";

/// Socket filename inside `<bus_dir>/` for generic byte streams (`termd/*`, `transcript/*`).
pub const STREAM_SOCKET_FILE: &str = "stream.sock";

/// Maximum byte length (including trailing `\n`) of a preamble/handshake JSON line.
pub const MAX_PREAMBLE_LINE: usize = 4096;

/// Returns `<bus_dir>/data.sock`.
#[must_use]
pub fn data_socket_path(bus_dir: &Path) -> PathBuf {
    bus_dir.join(DATA_SOCKET_FILE)
}

/// Returns `<bus_dir>/stream.sock`.
#[must_use]
pub fn stream_socket_path(bus_dir: &Path) -> PathBuf {
    bus_dir.join(STREAM_SOCKET_FILE)
}

fn null_default<'de, D, T>(d: D) -> Result<T, D::Error>
where
    D: Deserializer<'de>,
    T: Default + Deserialize<'de>,
{
    Ok(Option::<T>::deserialize(d)?.unwrap_or_default())
}

fn is_zero_u16(v: &u16) -> bool {
    *v == 0
}

fn is_zero_u32(v: &u32) -> bool {
    *v == 0
}

// ---------------------------------------------------------------------------
// Stream error codes (`stream.sock` + `data.sock` + `rmux-dp/1`)
// ---------------------------------------------------------------------------

pub const STREAM_ERR_NO_HOST: &str = "no_host";
pub const STREAM_ERR_HOST_OFFLINE: &str = "host_offline";
pub const STREAM_ERR_NOT_READY: &str = "not_ready";
pub const STREAM_ERR_LOCAL: &str = "local";
pub const STREAM_ERR_REFUSED: &str = "refused";
pub const STREAM_ERR_NOT_FOUND: &str = "not_found";
pub const STREAM_ERR_TOO_MANY: &str = "too_many";
pub const STREAM_ERR_BUS_DOWN: &str = "bus_down";
pub const STREAM_ERR_TIMEOUT: &str = "timeout";
pub const STREAM_ERR_BAD_REQUEST: &str = "bad_request";

/// The exact 9 remote error codes permitted on `rmux-dp/1` and `data.sock` replies.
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

/// Returns `true` iff `code` is one of the 9 exact remote error codes.
#[must_use]
pub fn is_valid_dp_error_code(code: &str) -> bool {
    DP_ERROR_CODES.contains(&code)
}

/// Parses a remote error code, mapping any unknown or local-only code safely to
/// [`StreamErrorCode::Refused`].
#[must_use]
pub fn normalize_dp_error_code(code: &str) -> StreamErrorCode {
    if is_valid_dp_error_code(code) {
        StreamErrorCode::parse(code)
    } else {
        StreamErrorCode::Refused
    }
}

/// Machine-readable error code for `stream.sock` / `data.sock` dial replies.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum StreamErrorCode {
    NoHost,
    HostOffline,
    NotReady,
    Local,
    Refused,
    NotFound,
    TooMany,
    BusDown,
    Timeout,
    BadRequest,
}

impl StreamErrorCode {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::NoHost => STREAM_ERR_NO_HOST,
            Self::HostOffline => STREAM_ERR_HOST_OFFLINE,
            Self::NotReady => STREAM_ERR_NOT_READY,
            Self::Local => STREAM_ERR_LOCAL,
            Self::Refused => STREAM_ERR_REFUSED,
            Self::NotFound => STREAM_ERR_NOT_FOUND,
            Self::TooMany => STREAM_ERR_TOO_MANY,
            Self::BusDown => STREAM_ERR_BUS_DOWN,
            Self::Timeout => STREAM_ERR_TIMEOUT,
            Self::BadRequest => STREAM_ERR_BAD_REQUEST,
        }
    }

    #[must_use]
    pub fn parse(s: &str) -> Self {
        match s {
            STREAM_ERR_NO_HOST => Self::NoHost,
            STREAM_ERR_HOST_OFFLINE => Self::HostOffline,
            STREAM_ERR_NOT_READY => Self::NotReady,
            STREAM_ERR_LOCAL => Self::Local,
            STREAM_ERR_REFUSED => Self::Refused,
            STREAM_ERR_NOT_FOUND => Self::NotFound,
            STREAM_ERR_TOO_MANY => Self::TooMany,
            STREAM_ERR_BUS_DOWN => Self::BusDown,
            STREAM_ERR_TIMEOUT => Self::Timeout,
            STREAM_ERR_BAD_REQUEST => Self::BadRequest,
            _ => Self::Refused,
        }
    }
}

impl fmt::Display for StreamErrorCode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Structured failure returned when dialing or opening a bus byte stream.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{code}: {message}")]
pub struct StreamDialError {
    pub code: StreamErrorCode,
    pub message: String,
}

impl StreamDialError {
    pub fn new(code: StreamErrorCode, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
        }
    }

    #[must_use]
    pub fn to_open_reply(&self) -> StreamOpenReply {
        StreamOpenReply::err(self.code.as_str(), self.message.clone())
    }
}

// ---------------------------------------------------------------------------
// `stream.sock` envelopes (`dial`, `watch_links`, `probe`)
// ---------------------------------------------------------------------------

/// Validates a generic stream service name (`1..=128` printable non-whitespace ASCII bytes).
pub fn validate_stream_service(service: &str) -> Result<(), String> {
    let ok = !service.is_empty()
        && service.len() <= 128
        && service.bytes().all(|b| b.is_ascii_graphic());
    if !ok {
        return Err(format!(
            "invalid stream service {service:?}: must be 1 to 128 printable non-whitespace ASCII bytes"
        ));
    }
    Ok(())
}

/// First JSON line written by the bi-stream initiator on `rmux-dp/1` for
/// Phase 1 `stream.sock` services (`{"service":"..."}\n`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DpStreamOpenReq {
    pub service: String,
}

/// The one-line JSON request a local client writes to `<bus_dir>/stream.sock`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum StreamSockReq {
    Dial {
        host: String,
        service: String,
    },
    WatchLinks,
    Probe {
        #[serde(default)]
        reason: String,
    },
}

/// Reply payload for `rmux/<target>/stream/open/<caller>` and `<bus_dir>/stream.sock`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct StreamOpenReply {
    #[serde(default)]
    pub ok: bool,
    #[serde(default, skip_serializing_if = "is_zero_u32")]
    pub init_window: u32,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub code: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub message: String,
}

impl StreamOpenReply {
    #[must_use]
    pub fn ok(init_window: u32) -> Self {
        Self {
            ok: true,
            init_window,
            code: String::new(),
            message: String::new(),
        }
    }

    #[must_use]
    pub fn err(code: impl Into<String>, message: impl Into<String>) -> Self {
        Self {
            ok: false,
            init_window: 0,
            code: code.into(),
            message: message.into(),
        }
    }
}

/// One event emitted on the `stream.sock` `watch_links` NDJSON stream.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "ev", rename_all = "snake_case")]
pub enum LinkFeedEvent {
    Bus {
        up: bool,
    },
    Link {
        host: String,
        up: bool,
        #[serde(skip_serializing_if = "Option::is_none")]
        reason: Option<String>,
        ver: u64,
    },
}

// ---------------------------------------------------------------------------
// `data.sock` envelopes (`listen`, `open`, `DpChannelOpen*`, `ListenerAcceptNotice`)
// ---------------------------------------------------------------------------

/// Transport mode of a `data.sock` channel (`PLAN.md §4.1`).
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

    #[must_use]
    pub fn parse(s: &str) -> Option<Self> {
        match s {
            "reliable_stream" => Some(Self::ReliableStream),
            "datagram" => Some(Self::Datagram),
            "latest_wins" => Some(Self::LatestWins),
            _ => None,
        }
    }
}

impl fmt::Display for DataChannelMode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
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
/// `index.sync/v1`, `stage.tiles/v1`, `stage.video/v1`, `stage.desk/v1`).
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

/// Typed JSON request line written by local clients to `<bus_dir>/data.sock`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum DataSockReq {
    Listen {
        capability: String,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        modes: Vec<DataChannelMode>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        paired_control: Option<bool>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        max_channels: Option<usize>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        allow_hosts: Option<Vec<String>>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        meta: Option<serde_json::Value>,
        /// The listener writes one `\n` back for each delivery line it has read, and busd
        /// keeps its copies of that delivery's sockets open until then. macOS can kill a
        /// socket whose sender closes its copy in transit, so a listener there needs this.
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        ack_fds: bool,
    },
    Open {
        host: String,
        capability: String,
        #[serde(default)]
        mode: DataChannelMode,
        #[serde(default)]
        paired_control: bool,
        #[serde(default)]
        framing: DataChannelFraming,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        max_bandwidth_bps: Option<u64>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        max_msg_bytes: Option<u32>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        meta: Option<serde_json::Value>,
    },
}

/// First JSON line written by the bi-stream initiator on `rmux-dp/1` for
/// `data.sock` channels (`<= 4096 B`).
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
    /// `0x01..=0x05` framing on `data_fd`.
    #[must_use]
    pub const fn uses_split_fds(&self) -> bool {
        self.paired_control
            || matches!(
                self.mode,
                DataChannelMode::Datagram | DataChannelMode::LatestWins
            )
    }
}

/// Target reply on the same QUIC bi-stream (and on `data.sock`) for [`DpChannelOpenReq`].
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
    #[must_use]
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

    #[must_use]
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

/// 1-line JSON notification sent over a listener's `data.sock` FD alongside 1 or 2
/// `SCM_RIGHTS` FDs whenever a channel is accepted.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ListenerAcceptNotice {
    pub caller: String,
    pub capability: String,
    pub channel_id: u16,
    pub mode: DataChannelMode,
    pub paired_control: bool,
    pub framing: DataChannelFraming,
    pub max_datagram_payload: u16,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub meta: Option<serde_json::Value>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn data_sock_req_and_reply_roundtrip() {
        let req = DataSockReq::Open {
            host: "workstation".into(),
            capability: "stage.desk/v1".into(),
            mode: DataChannelMode::LatestWins,
            paired_control: true,
            framing: DataChannelFraming::Raw,
            max_bandwidth_bps: Some(25_000_000),
            max_msg_bytes: None,
            meta: None,
        };
        let raw = serde_json::to_string(&req).unwrap();
        assert!(raw.contains(r#""op":"open""#), "{raw}");
        let back: DataSockReq = serde_json::from_str(&raw).unwrap();
        assert_eq!(back, req);

        let reply = DpChannelOpenReply::ok(4, 1200, DataChannelMode::LatestWins, true, None);
        let rraw = serde_json::to_string(&reply).unwrap();
        let rback: DpChannelOpenReply = serde_json::from_str(&rraw).unwrap();
        assert_eq!(rback, reply);

        let err = DpChannelOpenReply::err("bogus_code", "nope");
        assert_eq!(err.code, STREAM_ERR_REFUSED);
    }

    #[test]
    fn capability_validation_rules() {
        assert!(validate_capability("index.sync/v1").is_ok());
        assert!(validate_capability("adhoc/lead/probe/v1").is_ok());
        assert!(is_adhoc_capability("adhoc/lead/probe/v1"));
        assert!(validate_capability("adhoc/onlytwo").is_err());
        assert!(validate_capability("/leading").is_err());
        assert!(validate_capability("a/../b").is_err());
    }
}
