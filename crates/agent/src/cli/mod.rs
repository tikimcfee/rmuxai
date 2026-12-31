//! The command-line interface for the agent tool (Go: internal/cli).
//!
//! How the frame is put together, for whoever fills in a command:
//!
//! - Each command is a [`command::Def`]: its help text and positional-argument rule
//!   (a [`command::Doc`] const, what cobra.Command held), its flags (a `clap::Args`
//!   struct), and its run fn. A command in a file of its own (send.rs) names these
//!   `DOC`, `Args`, `run` and `def`; additional commands in a shared file use
//!   descriptive prefixes (`respond_def`, etc.).
//! - A run fn is `fn(&Ctx, &Args) -> anyhow::Result<()>`. Positional arguments are in
//!   `args.args`, already checked against the Doc's rule (Go: `args []string`).
//!   [`root::Ctx`] has the global flags, `changed()` (Go: `cmd.Flags().Changed`),
//!   stdout/stderr, `hint` and `notice`, the config setup builds (`cfg()`), and
//!   the store and termd client, opened the first time a command asks (`store()`,
//!   `termd()`), the backends (`backends()`), the agent service (`service()`,
//!   lazy too), the bus (`bus_connect()`, `bus_publisher()`; remote.rs has
//!   `parse_target` and `call_remote` for name@host), and the caller
//!   (`caller_agent()`). Tests give a Ctx their own config, store, termd and
//!   bus (testenv.rs), as Go's tests set its package variables.
//! - Parsing follows cobra: [`root::find`] walks the words to the command, then that
//!   command's clap parser reads its flags and the global ones, anywhere on the line,
//!   with pflag's syntax ([`flags`]). Errors keep cobra's and pflag's words.
//! - Help is rendered in cobra's layout from the Defs and the clap flags ([`help`]).
//!
//! Adding a command: write its file (copy a leaf such as fleet.rs: a `DOC`, an `Args`
//! struct, `def()` and `run`), then add its module name to its group in the
//! [`commands!`] list below. That one word declares the module and puts the command
//! in `agent help`. A subcommand instead goes in its group's `def()`.

#[macro_use]
pub mod command;
pub mod exec;
pub mod exit;
pub mod flags;
pub mod help;
pub mod output;
pub mod remote;
pub mod remote_ops;
pub mod root;

pub mod approve;
// Remote `agent attach name@host` / `resume --attach` over bus `stream.sock` + `g3d --fd`.
mod attach_stream;
// bus run's watch on the agents namespace: an agent's terminal closing records it gone.
pub mod bus_gone;
// bus run's event-driven install watcher (runs only while serving tasks).
pub mod bus_control;
mod bus_dir_watch;
mod bus_identity;
// bus run's watch on the termd socket dir: a namespace starting or stopping publishes changed{agents}.
pub mod bus_installs;
// bus run's model-free task & fleet reconciler (runs only while serving tasks).
pub mod bus_reconcile;
mod bus_termd_ns;
// bus run's event-driven practice store sync watcher (runs on leaf hosts).
pub mod bus_practice;
// bus run's event-driven local task outbox delivery watcher (runs on every host).
pub mod bus_outbox;
// bus run's event-driven turn-boundary restart controller (`OP_RESTART`).
pub mod bus_restart;
mod bus_sock;
pub mod bus_stream;
pub(crate) mod transcript_stream;
// `agent bus announce`, wired under `agent bus` by its group's def().
mod bus_announce;
// `agent bus probe`, wired under `agent bus` by its group's def().
mod bus_probe;
mod bus_service;
// `agent dream claims`, wired under `agent dream` by its group's def().
mod dream_claims;
// The evidence in a dream's digest: the host's side of agent_dream::evidence.
mod dream_evidence;
// `agent dream memory`, wired under `agent dream` by its group's def().
mod dream_act;
mod dream_memory;
mod dream_proposals;
// `agent dream config`, wired under `agent dream` by its group's def().
mod dream_config;
// `agent dream read`, wired under `agent dream` by its group's def().
mod dream_read;
// The digest's wander section: random and stale picks across everything.
mod dream_wander;
// `agent dream schedule`, wired under `agent dream` by its group's def().
mod dream_schedule;
// `agent dream state`, wired under `agent dream` by its group's def().
mod dream_state;
// The global dream's steps and the idea, ideas, judge and done verbs, wired
// under `agent dream` by its group's def().
mod dream_steps;
mod focus_client;
mod handoff;
pub mod history;
// `agent index brief` — deterministic Context Compiler bridging index + code.
mod index_brief;
// `agent index search` across hosts, and the bus's `index` op.
mod index_remote;
// The hook's probe of an agent's own text search (agent_index::probe).
mod index_probe;
pub mod manage;
mod orient;
mod resume_all;
mod resume_ready;
pub mod revive;
mod signals;
mod spawn_pick;
mod ssh;
mod store_watch;
mod task_brief;
mod task_outbox;
mod task_route;
mod task_source;
mod task_watch;

#[cfg(test)]
mod bus_events_test;
#[cfg(test)]
mod bus_outbox_test;
#[cfg(test)]
mod bus_practice_test;
#[cfg(test)]
mod bus_restart_test;
#[cfg(test)]
mod cleanup_test;
#[cfg(test)]
mod commands_test;
#[cfg(test)]
mod config_test;
#[cfg(test)]
mod dream_claims_test;
#[cfg(test)]
mod dream_state_test;
#[cfg(test)]
mod history_test;
#[cfg(test)]
mod orient_test;
#[cfg(test)]
mod practice_test;
#[cfg(test)]
mod remote_ops_test;
#[cfg(test)]
mod remote_test;
#[cfg(test)]
mod resume_all_test;
#[cfg(test)]
mod revive_test;
#[cfg(test)]
mod spawn_continue_test;
#[cfg(test)]
mod spawn_pick_test;
#[cfg(test)]
mod spawn_test;
#[cfg(test)]
mod ssh_test;
#[cfg(test)]
mod task_brief_test;
#[cfg(test)]
mod task_cli_test;
#[cfg(test)]
mod termd_dir_test;
#[cfg(test)]
mod testenv;
#[cfg(test)]
mod version_funnel_test;

pub use root::{execute, execute_with};

/// The error of a command whose body isn't ported yet: "agent send: not ported
/// to Rust yet". `path` is the command below `agent` ("state set"), or "" for
/// `agent` itself.
pub fn not_ported(path: &str) -> anyhow::Result<()> {
    if path.is_empty() {
        anyhow::bail!("agent: not ported to Rust yet")
    }
    anyhow::bail!("agent {path}: not ported to Rust yet")
}

/// Declares the command modules and lists them by group, in the order `agent help`
/// shows them (Go: root.go's commandGroups). A bare name is a module whose `def()`
/// is the command; a `[path]` is the def fn of a command that shares another
/// command's file (its module is declared by that command's name).
macro_rules! commands {
    ($( $id:ident $title:literal { $($entry:tt)* } )*) => {
        commands!(@mods $($($entry)*)*);

        /// The command groups of `agent help`, with their commands.
        pub(crate) fn command_groups() -> Vec<command::Group> {
            vec![$(
                command::Group {
                    id: stringify!($id),
                    title: $title,
                    defs: commands!(@defs [] $($entry)*),
                }
            ),*]
        }
    };
    (@mods) => {};
    (@mods $m:ident $($rest:tt)*) => { pub mod $m; commands!(@mods $($rest)*); };
    (@mods [$($p:tt)*] $($rest:tt)*) => { commands!(@mods $($rest)*); };
    (@defs [$($out:expr),*]) => { vec![$($out),*] };
    (@defs [$($out:expr),*] $m:ident $($rest:tt)*) => {
        commands!(@defs [$($out,)* $m::def()] $($rest)*)
    };
    (@defs [$($out:expr),*] [$p:path] $($rest:tt)*) => {
        commands!(@defs [$($out,)* $p()] $($rest)*)
    };
}

commands! {
    // Visible front door: agent-facing verbs grouped cleanly into 4 sections.
    // Essential app/hook/bus plumbing commands remain registered with `hidden: true`.
    agents "Agents:" {
        spawn resume restart compact attach cleanup
        sessions
    }
    observe "Talk and observe:" {
        fleet ground status send wait [approve::respond_def] logs
        deliver events transcript report
    }
    tools "Tools and state:" {
        state stage index code friction task dream run
        focus roster
    }
    host "Host and setup:" {
        practice bus config doctor version
        hooks [hooks::hook_def] keys
    }
}

// cobra's own hidden `completion` command (no Go file).
pub mod completion;
