//! The `agent` command line (Go: internal/cli). The binary in main.rs only runs
//! [`cli::execute`] and exits with its code.

#![recursion_limit = "256"]

pub mod cli;
