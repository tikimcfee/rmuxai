//! The fleet features the Rust `agent` adds to the Go tool (docs/FLEET.md).

#![recursion_limit = "256"]

pub mod client_focus;
pub mod fleet;
pub mod focus;
pub mod ground;
pub mod handoff;
pub mod reconcile;
pub mod run;
pub mod skill;
pub mod snapshot;
