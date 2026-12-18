//! Config-driven multi-host build, preflight, and binary deployment tool.
//!
//! Reads an explicit TOML endpoint inventory (default
//! `~/.config/fleet-deploy/endpoints.toml`), resolves SSH destinations with
//! fallback to `rmuxai`'s `bus/ssh.json`, deduplicates local builds per
//! `(package, target)`, enforces endpoint preflights, and pushes binaries
//! atomically with SHA-256 verification and `.prev` backups.

pub mod config;
pub mod engine;
pub mod format;
pub mod runner;
pub mod transport;

/// Exit code when no hard error occurred, but one or more selected endpoints
/// were unreachable (matches BSD `EX_TEMPFAIL`).
pub const EXIT_PARTIAL_UNREACHABLE: u8 = 75;
