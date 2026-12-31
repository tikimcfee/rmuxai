//! Wire envelopes for `<bus_dir>/control.sock`.

use std::path::PathBuf;

use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;

use crate::events::KindedEvent;
use crate::serde_helpers::{is_zero_u64, null_default, raw_value_present};

/// One NDJSON request line sent from a local client to `control.sock`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ControlRequest {
    pub id: u64,
    #[serde(flatten)]
    pub op: ControlOp,
}

/// Operation payload inside [`ControlRequest`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum ControlOp {
    Hello {
        #[serde(
            default,
            deserialize_with = "null_default",
            skip_serializing_if = "String::is_empty"
        )]
        client: String,
    },
    Rpc {
        /// Target host name, `"all"`, or `"tasks"`.
        #[serde(default, deserialize_with = "null_default")]
        target: String,
        /// Bus RPC operation name (`manage`, `fleet`, `tasks`, `stage`, ...).
        #[serde(default, deserialize_with = "null_default")]
        rpc: String,
        /// Existing bus RPC request payload (optional / omitted for empty requests).
        #[serde(default, skip_serializing_if = "Option::is_none")]
        payload: Option<serde_json::Value>,
    },
    EventsSubscribe {
        /// Host names to subscribe to; empty means every host (`"*"`).
        #[serde(
            default,
            deserialize_with = "null_default",
            skip_serializing_if = "Vec::is_empty"
        )]
        hosts: Vec<String>,
    },
    /// Stop streaming bus events on this connection without closing the socket
    /// or clearing owned focus records.
    EventsUnsubscribe,
    FocusSet {
        #[serde(default, deserialize_with = "null_default")]
        client: String,
        #[serde(
            default,
            deserialize_with = "null_default",
            skip_serializing_if = "String::is_empty"
        )]
        target_host: String,
        #[serde(
            default,
            deserialize_with = "null_default",
            skip_serializing_if = "String::is_empty"
        )]
        ns: String,
        #[serde(
            default,
            deserialize_with = "null_default",
            skip_serializing_if = "String::is_empty"
        )]
        terminal: String,
        #[serde(
            default,
            deserialize_with = "null_default",
            skip_serializing_if = "String::is_empty"
        )]
        session: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        agent: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        for_bot: Option<String>,
    },
    FocusClear {
        #[serde(default, deserialize_with = "null_default")]
        client: String,
    },
}

/// One NDJSON reply line sent from `control.sock` to the client in response to
/// a [`ControlRequest`].
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ControlResponse {
    pub id: u64,
    pub ok: bool,
    /// Serving host's `bus_instance` UUID when [`Self::host_ver`] applies to
    /// the local host (for example `hello`, `events_subscribe`,
    /// `events_unsubscribe`, `focus_set`, `focus_clear`, a local `rpc`, or
    /// `target: "tasks"` resolved to the local host); empty when omitted or
    /// when an `rpc` targeted a remote host or `target: "all"` (where each
    /// host's inner reply body carries its own `(bus_instance, host_ver)` stamp
    /// where the op has one, so local and remote versions are never conflated).
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub bus_instance: String,
    /// Serving host's current `host_ver` when applicable; `0` when omitted or
    /// when an `rpc` targeted a remote host or `target: "all"` (read each
    /// host's own `(bus_instance, host_ver)` from its inner reply body instead).
    #[serde(default, skip_serializing_if = "is_zero_u64")]
    pub host_ver: u64,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub error: String,
    #[serde(
        default,
        deserialize_with = "raw_value_present",
        skip_serializing_if = "Option::is_none"
    )]
    pub data: Option<Box<RawValue>>,
}

/// Payload of a `hello` [`ControlResponse::data`].
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ControlHelloData {
    #[serde(default, deserialize_with = "null_default")]
    pub local_host: String,
    #[serde(default, deserialize_with = "null_default")]
    pub bus_instance: String,
    #[serde(default)]
    pub host_ver: u64,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub stream_socket: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub data_socket: Option<PathBuf>,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "Vec::is_empty"
    )]
    pub capabilities: Vec<String>,
}

/// One host's entry inside a `target: "all"` [`ControlResponse::data`] map
/// (`BTreeMap<String, ControlHostResult>`).
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ControlHostResult {
    pub ok: bool,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub error: String,
    #[serde(
        default,
        deserialize_with = "raw_value_present",
        skip_serializing_if = "Option::is_none"
    )]
    pub data: Option<Box<RawValue>>,
}

/// Event marker for pushed [`ControlEvent`] frames on `control.sock`.
pub const CONTROL_EV_BUS: &str = "bus";

/// Capability advertised in [`ControlHelloData::capabilities`] when this host
/// supports opt-in `Slice::Roster` reads and the person-only `OP_SPAWN` op.
pub const CAP_ROSTER: &str = "roster";

/// Capability advertised in [`ControlHelloData::capabilities`] when this host
/// supports bounded regular-file reads via `OP_READ_FILE`.
pub const CAP_READ_FILE: &str = "read_file";

/// Event marker for a terminal [`ControlClosingEvent`] frame pushed right
/// before `control.sock` closes a connection.
pub const CONTROL_EV_CLOSING: &str = "closing";

/// [`ControlClosingEvent::reason`] when a subscriber's outbound event queue
/// exceeded its byte limit.
pub const CONTROL_CLOSE_SLOW_SUBSCRIBER: &str = "slow_subscriber";

/// [`ControlClosingEvent::reason`] when `control.sock` has reached its active
/// connection limit (`64`).
pub const CONTROL_CLOSE_TOO_MANY_CONNECTIONS: &str = "too_many_connections";

/// One unsolicited event frame pushed over `control.sock` after
/// `events_subscribe`, stamped with `(bus_instance, host_ver)`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ControlEvent {
    #[serde(default, deserialize_with = "null_default")]
    pub ev: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub bus_instance: String,
    #[serde(default, skip_serializing_if = "is_zero_u64")]
    pub host_ver: u64,
    #[serde(flatten)]
    pub event: KindedEvent,
}

crate::serde_helpers::impl_json_codec!(
    ControlEvent => [to_json_vec];
);

/// Terminal event frame pushed over `control.sock` immediately before the
/// server closes a connection (for example when a slow subscriber overflows
/// its bounded outbound queue). Distinct from `{"id": ...}` [`ControlResponse`]
/// RPC errors and `{"ev": "bus", ...}` [`ControlEvent`] bus events.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ControlClosingEvent {
    #[serde(default, deserialize_with = "null_default")]
    pub ev: String,
    #[serde(default, deserialize_with = "null_default")]
    pub reason: String,
    #[serde(default, skip_serializing_if = "is_zero_u64")]
    pub limit_bytes: u64,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub message: String,
}

/// Which server-to-client NDJSON line shape a `control.sock` line carries,
/// determined from its envelope fields (`ev` / `id`) before full decode.
///
/// `ev` is checked first and `id` is checked for presence only (never typed as
/// `u64`): an event's flattened body can carry its own `id` with any JSON type
/// — for example [`ChangedEvent::id`](crate::ChangedEvent::id) is a `String`
/// (`"h1-t213"`) and [`MessageLine::id`](crate::MessageLine::id) is an `i64` —
/// whereas a [`ControlResponse`] reply never carries `ev`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LineKind {
    /// `{"id": ..., ...}` with no `ev` — a [`ControlResponse`] reply.
    Reply,
    /// `{"ev": "bus", ...}` — a pushed [`ControlEvent`].
    Event,
    /// `{"ev": "closing", ...}` — a terminal [`ControlClosingEvent`].
    Closing,
    /// `{"ev": "<other>", ...}` — an unrecognized event marker (forward compat).
    UnknownEvent(String),
    /// Malformed JSON, non-object JSON, non-string `ev`, or neither `ev` nor `id`.
    Other(String),
}

/// One classified and decoded server-to-client NDJSON line from `control.sock`.
#[derive(Debug, Clone)]
pub enum ControlLine {
    Reply(ControlResponse),
    Event(Box<ControlEvent>),
    Closing(ControlClosingEvent),
    /// An unrecognized `ev` marker (for forward compatibility with newer buses).
    UnknownEvent(String),
    /// Malformed JSON, missing `id`/`ev`, or a body that failed to decode for
    /// its classified shape.
    Other(String),
}

#[derive(Deserialize)]
struct LineProbe {
    #[serde(default)]
    id: Option<serde::de::IgnoredAny>,
    #[serde(default)]
    ev: Option<String>,
}

fn probe_to_kind(probe: Result<LineProbe, serde_json::Error>) -> LineKind {
    let probe = match probe {
        Ok(p) => p,
        Err(e) => return LineKind::Other(e.to_string()),
    };
    // Check `ev` first: an event's flattened body may carry its own `id`
    // (e.g. `ChangedEvent.id: String` or `MessageLine.id: i64`), while a
    // reply never carries `ev`.
    match probe.ev {
        Some(ev) if ev == CONTROL_EV_BUS => LineKind::Event,
        Some(ev) if ev == CONTROL_EV_CLOSING => LineKind::Closing,
        Some(other) => LineKind::UnknownEvent(other),
        None if probe.id.is_some() => LineKind::Reply,
        None => LineKind::Other("a line with neither `id` nor `ev`".to_string()),
    }
}

/// Classifies one server-to-client NDJSON line from `control.sock` before full
/// decode.
pub fn classify_line(line: &str) -> LineKind {
    probe_to_kind(serde_json::from_str::<LineProbe>(line))
}

/// Byte-slice variant of [`classify_line`] for readers holding raw NDJSON line
/// bytes.
pub fn classify_line_bytes(line: &[u8]) -> LineKind {
    match std::str::from_utf8(line) {
        Ok(s) => classify_line(s),
        Err(e) => LineKind::Other(e.to_string()),
    }
}

/// Classifies and decodes one server-to-client NDJSON line from `control.sock`.
pub fn parse_control_line(line: &str) -> ControlLine {
    match classify_line(line) {
        LineKind::Event => match serde_json::from_str::<ControlEvent>(line) {
            Ok(e) => ControlLine::Event(Box::new(e)),
            Err(e) => ControlLine::Other(format!("event: {e}")),
        },
        LineKind::Closing => match serde_json::from_str::<ControlClosingEvent>(line) {
            Ok(c) => ControlLine::Closing(c),
            Err(e) => ControlLine::Other(format!("closing: {e}")),
        },
        LineKind::Reply => match serde_json::from_str::<ControlResponse>(line) {
            Ok(r) => ControlLine::Reply(r),
            Err(e) => ControlLine::Other(format!("reply: {e}")),
        },
        LineKind::UnknownEvent(ev) => ControlLine::UnknownEvent(ev),
        LineKind::Other(why) => ControlLine::Other(why),
    }
}

/// Byte-slice variant of [`parse_control_line`] for readers holding raw NDJSON
/// line bytes.
pub fn parse_control_line_bytes(line: &[u8]) -> ControlLine {
    match std::str::from_utf8(line) {
        Ok(s) => parse_control_line(s),
        Err(e) => ControlLine::Other(e.to_string()),
    }
}
