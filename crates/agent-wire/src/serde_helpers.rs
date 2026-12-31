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

/// Emits one concrete (non-generic) JSON codec helper method inside `impl $ty`.
macro_rules! impl_json_codec_method {
    (from_json_slice) => {
        /// Deserializes from a UTF-8 JSON byte slice without cross-crate Serde monomorphization.
        pub fn from_json_slice(data: &[u8]) -> serde_json::Result<Self> {
            serde_json::from_slice(data)
        }
    };
    (from_json_str) => {
        /// Deserializes from a JSON string without cross-crate Serde monomorphization.
        pub fn from_json_str(s: &str) -> serde_json::Result<Self> {
            serde_json::from_str(s)
        }
    };
    (from_json_value) => {
        /// Deserializes from a [`serde_json::Value`] without cross-crate Serde monomorphization.
        pub fn from_json_value(v: serde_json::Value) -> serde_json::Result<Self> {
            serde_json::from_value(v)
        }
    };
    (to_json_vec) => {
        /// Serializes to compact JSON bytes without cross-crate Serde monomorphization.
        pub fn to_json_vec(&self) -> serde_json::Result<Vec<u8>> {
            serde_json::to_vec(self)
        }
    };
    (to_json_string) => {
        /// Serializes to a compact JSON string without cross-crate Serde monomorphization.
        pub fn to_json_string(&self) -> serde_json::Result<String> {
            serde_json::to_string(self)
        }
    };
    (to_json_value) => {
        /// Serializes to a [`serde_json::Value`] without cross-crate Serde monomorphization.
        pub fn to_json_value(&self) -> serde_json::Result<serde_json::Value> {
            serde_json::to_value(self)
        }
    };
    (to_raw_json_value) => {
        /// Serializes to a boxed [`serde_json::value::RawValue`] without cross-crate Serde monomorphization.
        pub fn to_raw_json_value(&self) -> serde_json::Result<Box<serde_json::value::RawValue>> {
            serde_json::value::to_raw_value(self)
        }
    };
}

/// Defines concrete (non-generic) JSON encode/decode methods compiled once inside
/// `agent-wire` so downstream crates (`agent-bus`, `agent`) do not re-monomorphize
/// large Serde state machines (`TaskReply`, `TaskDetail`, `TaskRequest`, `TaskItem`,
/// `ControlEvent`, `HostView`) across crate boundaries.
///
/// Only the explicitly requested methods are emitted per type so unused public
/// functions do not add dead IR to `agent-wire`.
macro_rules! impl_json_codec {
    ($($ty:ty => [$($method:ident),+ $(,)?]);+ $(;)?) => {
        $(
            impl $ty {
                $(crate::serde_helpers::impl_json_codec_method!($method);)+
            }
        )+
    };
}
pub(crate) use impl_json_codec;
pub(crate) use impl_json_codec_method;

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

#[cfg(test)]
mod tests {
    use crate::tasks::TaskDetail;
    use crate::{
        ControlEvent, HostView, KindedEvent, TaskAction, TaskItem, TaskReply, TaskRequest, Time,
    };

    #[test]
    fn emitted_json_codecs_match_serde_json() {
        // ControlEvent: to_json_vec
        let ev = ControlEvent {
            ev: "bus".to_string(),
            bus_instance: "inst-1".to_string(),
            host_ver: 7,
            event: KindedEvent::Connected {
                reason: "start".to_string(),
                at: Time::zero(),
            },
        };
        assert_eq!(ev.to_json_vec().unwrap(), serde_json::to_vec(&ev).unwrap());

        // HostView: from_json_str, to_raw_json_value
        let hv = HostView {
            host: "hub".to_string(),
            reachable: true,
            ..HostView::default()
        };
        let hv_raw = hv.to_raw_json_value().unwrap();
        assert_eq!(
            hv_raw.get(),
            serde_json::value::to_raw_value(&hv).unwrap().get()
        );
        assert_eq!(HostView::from_json_str(hv_raw.get()).unwrap(), hv);

        // TaskItem: to_json_string
        let item = TaskItem {
            id: "hub-t1".to_string(),
            title: "check".to_string(),
            ..TaskItem::default()
        };
        assert_eq!(
            item.to_json_string().unwrap(),
            serde_json::to_string(&item).unwrap()
        );

        // TaskDetail: to_json_string
        let detail = TaskDetail {
            item,
            ..TaskDetail::default()
        };
        assert_eq!(
            detail.to_json_string().unwrap(),
            serde_json::to_string(&detail).unwrap()
        );

        // TaskRequest: from_json_slice, to_json_vec, to_json_value
        let req = TaskRequest::new(TaskAction::Show {
            id: "hub-t1".to_string(),
        })
        .with_from("lead@hub");
        let req_bytes = req.to_json_vec().unwrap();
        assert_eq!(req_bytes, serde_json::to_vec(&req).unwrap());
        assert_eq!(TaskRequest::from_json_slice(&req_bytes).unwrap(), req);
        assert_eq!(
            req.to_json_value().unwrap(),
            serde_json::to_value(&req).unwrap()
        );

        // TaskReply: from_json_str, from_json_value, to_raw_json_value
        let reply = TaskReply::Detail(detail);
        let reply_raw = reply.to_raw_json_value().unwrap();
        assert_eq!(
            reply_raw.get(),
            serde_json::value::to_raw_value(&reply).unwrap().get()
        );
        assert_eq!(TaskReply::from_json_str(reply_raw.get()).unwrap(), reply);
        let reply_val: serde_json::Value = serde_json::from_str(reply_raw.get()).unwrap();
        assert_eq!(TaskReply::from_json_value(reply_val).unwrap(), reply);
    }
}
