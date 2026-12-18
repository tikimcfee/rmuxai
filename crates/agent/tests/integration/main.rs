//! The crate's integration tests, in one binary. `help_fixtures` is its own
//! (`cargo test -p agent --test help_fixtures`).

#[macro_use]
#[path = "../e2e/harness.rs"]
mod harness;

mod attach_cli;
mod attach_stream_cli;
mod binary;
mod e2e_bus;
mod e2e_claude;
mod e2e_core;
mod stdio;
mod termd_ns_cli;
