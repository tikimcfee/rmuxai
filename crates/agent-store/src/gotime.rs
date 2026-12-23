//! Go's `time.Time` as the store reads and writes it.
//!
//! Defined canonically in [`agent_wire::time`] (with the `clock` feature
//! enabled by `agent-store` for [`Time::now`], [`Time::now_utc`], and
//! [`Time::local`]) and re-exported here so `agent_store::Time`,
//! `agent_wire::Time`, and `agent_bus::Time` are the exact same type.

pub use agent_wire::time::{ParseError, Time, is_zero};
