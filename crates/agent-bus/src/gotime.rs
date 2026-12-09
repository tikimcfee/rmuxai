//! Go's `time.Time` on the bus wire: RFC 3339 with nanoseconds, zero value
//! `0001-01-01T00:00:00Z`. Defined in [`agent_wire::time`] and re-exported here.

pub use agent_wire::time::Time;
