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
    /// the local host (for example `hello`, `focus_set`, `focus_clear`, or a
    /// local `rpc`); empty when omitted or when an `rpc` targeted a remote
    /// host (read `(bus_instance, host_ver)` from the inner reply payload
    /// instead so local and remote versions are never conflated).
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub bus_instance: String,
    /// Serving host's current `host_ver` when applicable; `0` when omitted or
    /// when an `rpc` targeted a remote host (use the inner payload's
    /// `(bus_instance, host_ver)` instead).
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

/// Event marker for pushed [`ControlEvent`] frames on `control.sock`.
pub const CONTROL_EV_BUS: &str = "bus";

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
