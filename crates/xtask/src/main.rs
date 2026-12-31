//! `xtask`: what this repository's `make` targets run.
//!
//! `make` names the targets and their variables; everything past calling cargo is here, typed and
//! tested: portable release builds that name no machine path and enforce `<= x86-64-v2` via
//! `ld.lld` ([`release`]), the install ([`install`]), macOS signing ([`signing`]), seeded
//! worktrees ([`wt`]), full workspace checks ([`check`]), and isolated rebuild cache-contract
//! benchmarks ([`bench_rebuild`]).

mod bench_rebuild;
mod check;
mod install;
mod release;
mod run;
mod signing;
mod sweep_schemas;
mod wt;

use clap::{Parser, Subcommand};
use std::path::PathBuf;
use std::process::ExitCode;

#[derive(Parser)]
#[command(name = "xtask", about, max_term_width = 100)]
struct Cli {
    #[command(subcommand)]
    cmd: Cmd,
}

#[derive(Subcommand)]
enum Cmd {
    /// Build release binaries that name no path into this machine, and copy them to `--out`.
    Build(release::BuildArgs),
    /// Check that files name no source path on this machine; exit 1 when one does.
    ReadBack {
        /// The files to check.
        #[arg(required = true)]
        files: Vec<PathBuf>,
    },
    /// Copy built binaries over the installed ones, each by a rename.
    Install(install::InstallArgs),
    /// macOS: whether this shell can sign with the login keychain (signs a scratch file only).
    SigningSession {
        /// Codesign identity (default: the keychain's first valid one).
        #[arg(long, value_name = "IDENTITY")]
        identity: Option<String>,
    },
    /// Create or remove a worktree with its own seeded cargo target directory.
    #[command(subcommand)]
    Wt(wt::WtCmd),
    /// Sweep orphaned Postgres `idx_test_*` test schemas whose owner PID has exited.
    SweepTestSchemas(sweep_schemas::SweepSchemasArgs),
    /// Run the full repo check suite (fmt, clippy, build agent-busd, nextest + doctests, vendor tests).
    Check(check::CheckArgs),
    /// Run isolated rebuild cache-contract and regression benchmarks (`cold`, `noop`, `wt_cow`, edits/reverts).
    BenchRebuild(bench_rebuild::BenchRebuildArgs),
}

fn main() -> ExitCode {
    let done = match Cli::parse().cmd {
        Cmd::Build(args) => release::build(&args),
        Cmd::ReadBack { files } => {
            release::Machine::discover().and_then(|machine| machine.read_back(&files))
        }
        Cmd::Install(args) => install::install(&args),
        Cmd::SigningSession { identity } => signing::probe_session(identity.as_deref()),
        Cmd::Wt(cmd) => wt::run(cmd),
        Cmd::SweepTestSchemas(args) => sweep_schemas::run(&args),
        Cmd::Check(args) => check::run(&args),
        Cmd::BenchRebuild(args) => bench_rebuild::run(&args),
    };
    match done {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("xtask: {e}");
            ExitCode::FAILURE
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use clap::CommandFactory as _;

    #[test]
    fn the_command_line_is_well_formed() {
        Cli::command().debug_assert();
    }
}
