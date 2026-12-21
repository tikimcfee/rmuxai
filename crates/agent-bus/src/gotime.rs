//! Go's `time.Time` on the bus wire: RFC 3339 with nanoseconds, zero value
//! `0001-01-01T00:00:00Z`. Defined in [`agent_wire::time`] and re-exported here;
//! clock access (`now()`) lives here so `agent-wire` stays strictly zero-I/O.

pub use agent_wire::time::Time;

/// Current local wall-clock instant as a wire [`Time`] (`time.Now()`).
pub fn now() -> Time {
    let z = jiff::ZonedDateTime::now();
    Time::from_timestamp_offset(z.timestamp(), z.offset())
}
