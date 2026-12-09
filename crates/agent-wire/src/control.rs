//! Wire envelopes for `<bus_dir>/control.sock`.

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
/// supports `Slice::Practice` reads and the local practice write ops.
pub const CAP_PRACTICE: &str = "practice";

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
