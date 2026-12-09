//! Generic RPC reply envelope shared across bus and `control.sock`.

use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;

use crate::serde_helpers::{null_default, raw_value_present};

/// Wraps every RPC reply. `error` is set when the op failed; `data` holds the
/// op's response type otherwise (absent for ops with no data).
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct RPCResponse {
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
