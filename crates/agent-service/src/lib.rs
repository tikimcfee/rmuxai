//! Go `internal/service`: the business logic of agent operations (spawn,
//! send, status, held messages, permission prompts, resume, the bus's RPC
//! ops), as module [`service`], re-exported at the crate root.

#![recursion_limit = "256"]

pub mod service;

pub use service::*;
