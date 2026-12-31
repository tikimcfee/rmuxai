//! Serde default and `skip_serializing_if` helpers shared across wire types.

use serde::{Deserialize, Deserializer};

use crate::time::Time;

pub(crate) fn default_true() -> bool {
    true
}

pub(crate) fn is_false(b: &bool) -> bool {
    !*b
}

pub(crate) fn is_true(b: &bool) -> bool {
    *b
}

pub(crate) fn is_zero_i64(n: &i64) -> bool {
    *n == 0
}

pub(crate) fn is_zero_u64(n: &u64) -> bool {
    *n == 0
}

pub(crate) fn is_zero_usize(n: &usize) -> bool {
    *n == 0
}

pub(crate) fn default_neg_one() -> i64 {
    -1
}

pub(crate) fn is_neg_one(n: &i64) -> bool {
    *n == -1
}

pub(crate) fn null_neg_one<'de, D>(d: D) -> Result<i64, D::Error>
where
    D: Deserializer<'de>,
{
    Ok(Option::<i64>::deserialize(d)?.unwrap_or(-1))
}

pub(crate) fn default_task_priority() -> i32 {
    2
}

pub(crate) fn default_task_version() -> i64 {
    1
}

pub(crate) fn default_task_kind() -> String {
    "task".to_string()
}

pub(crate) fn null_task_kind<'de, D>(d: D) -> Result<String, D::Error>
where
    D: Deserializer<'de>,
{
    Ok(Option::<String>::deserialize(d)?
        .filter(|s| !s.is_empty())
        .unwrap_or_else(default_task_kind))
}

pub(crate) fn is_default_task_kind(s: &str) -> bool {
    s.is_empty() || s == "task"
}

pub(crate) fn null_default<'de, D, T>(d: D) -> Result<T, D::Error>
where
    D: Deserializer<'de>,
    T: Default + Deserialize<'de>,
{
    Ok(Option::<T>::deserialize(d)?.unwrap_or_default())
}

pub(crate) fn raw_value_present<'de, D>(
    d: D,
) -> Result<Option<Box<serde_json::value::RawValue>>, D::Error>
where
    D: Deserializer<'de>,
{
    let raw = Box::<serde_json::value::RawValue>::deserialize(d)?;
    Ok(Some(raw))
}

/// Defines concrete (non-generic) JSON encode/decode methods compiled once inside
/// `agent-wire` so downstream crates (`agent-bus`, `agent`) do not re-monomorphize
/// large Serde state machines (`TaskReply`, `TaskDetail`, `TaskAction`, `TaskItem`,
/// `KindedEvent`, `HostView`, etc.) across crate boundaries.
macro_rules! impl_json_codec {
    ($($ty:ty),+ $(,)?) => {
        $(
            impl $ty {
                /// Deserializes from a UTF-8 JSON byte slice without cross-crate Serde monomorphization.
                pub fn from_json_slice(data: &[u8]) -> serde_json::Result<Self> {
                    serde_json::from_slice(data)
                }

                /// Deserializes from a JSON string without cross-crate Serde monomorphization.
                pub fn from_json_str(s: &str) -> serde_json::Result<Self> {
                    serde_json::from_str(s)
                }

                /// Deserializes from a [`serde_json::Value`] without cross-crate Serde monomorphization.
                pub fn from_json_value(v: serde_json::Value) -> serde_json::Result<Self> {
                    serde_json::from_value(v)
                }

                /// Serializes to compact JSON bytes without cross-crate Serde monomorphization.
                pub fn to_json_vec(&self) -> serde_json::Result<Vec<u8>> {
                    serde_json::to_vec(self)
                }

                /// Serializes to a compact JSON string without cross-crate Serde monomorphization.
                pub fn to_json_string(&self) -> serde_json::Result<String> {
                    serde_json::to_string(self)
                }

                /// Serializes to a [`serde_json::Value`] without cross-crate Serde monomorphization.
                pub fn to_json_value(&self) -> serde_json::Result<serde_json::Value> {
                    serde_json::to_value(self)
                }

                /// Serializes to a boxed [`serde_json::value::RawValue`] without cross-crate Serde monomorphization.
                pub fn to_raw_json_value(&self) -> serde_json::Result<Box<serde_json::value::RawValue>> {
                    serde_json::value::to_raw_value(self)
                }
            }
        )+
    };
}
pub(crate) use impl_json_codec;

/// Deserializes a [`Time`] from an RFC 3339 string, decoding `null`, `""`, or
/// any malformed string leniently to [`Time::zero()`] so a bad timestamp from
/// a peer never fails decoding an entire snapshot.
pub(crate) fn lenient_time<'de, D>(d: D) -> Result<Time, D::Error>
where
    D: Deserializer<'de>,
{
    let s: Option<String> = Option::deserialize(d)?;
    Ok(match s.as_deref() {
        None | Some("") => Time::zero(),
        Some(s) => Time::parse_rfc3339(s).unwrap_or_else(|_| Time::zero()),
    })
}
