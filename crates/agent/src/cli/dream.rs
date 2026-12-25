//! `agent dream`: a scheduled pass over finished work that consolidates what
//! was learned and curates the friction box (docs/DREAMING.md). gather and
//! run, list and show are for people (and a timer); note, commit, abandon,
//! friction, limitation and memory are the dream agent's verbs, and act only
//! on the caller's own open dream.

mod digest;
mod gather;
mod inspect;
mod run;
mod scope;
mod sources;
mod triage;
mod verbs;

use super::command::{ArgRule, Def, Doc};

pub use digest::{format_digest, format_machine, format_memory_checks, format_scope};
pub use gather::{GATHER, GatherArgs, gather_def, run_gather};
pub use inspect::{LIST, ListArgs, SHOW, ShowArgs, list_def, run_list, run_show, show_def};
pub use run::{RUN, RunArgs, run_def, run_run};
pub use scope::{
    HOST_KEY_ADDED, HOST_KEY_EXCLUDED, HOST_KEY_FLOOR, HOST_KEY_ROOTS, HOST_KEY_SCOPE,
    HOST_KEY_WORKTREES, SCOPE, SCOPE_ADD, SCOPE_LIST, SCOPE_REMOVE, ScopeAddArgs, ScopeDirArgs,
    ScopeListArgs, run_scope_add, run_scope_list, run_scope_remove, scope_add_def, scope_def,
    scope_list_def, scope_remove_def,
};
pub use triage::{
    DREAM_FINDING, DreamFindingArgs, FRICTION, FRICTION_DUP, FrictionDupArgs, LIMITATION,
    LimitationArgs, ROSTER, ROSTER_NOTE, friction_def, friction_dup_def, limitation_def,
    roster_def, roster_note_def, run_dream_finding, run_friction_dup, run_limitation,
    run_roster_note,
};
pub use verbs::{
    ABANDON, AbandonArgs, COMMIT, CommitArgs, NOTE, NoteArgs, abandon_def, commit_def, note_def,
    run_abandon, run_commit, run_note,
};

// Crate-internal re-exports used by sibling `dream_*` modules and tests.
pub(crate) use run::{agent_alive, describe_worker, spawn_worker, stamp_now};
pub(crate) use scope::{read_floor, read_roots, read_scope, read_worktrees, scope_holds};
pub(crate) use sources::{
    docs_of, list_reports_for_dream, lookup_report_for_dream, machine_memory_dir,
};
pub(crate) use triage::triage_dup;
pub(crate) use verbs::{
    ANY_ROLE, DREAMER, Known, memory_problems, own_worker, record_memory, restore_memory,
};

// Test-only re-exports for `dream_test.rs`.
#[cfg(test)]
use run::rule_paths;
#[cfg(test)]
use sources::ensure_machine_memory;
#[cfg(test)]
use verbs::commit_in_repo;

/// The state key that names the dream an agent dreams.
pub const STATE_KEY_DREAM: &str = "dream";

/// A dream agent's name.
pub fn dream_agent_name(id: i64) -> String {
    format!("dream-{id}")
}

// `agent dream`

pub const DOC: Doc = Doc {
    use_line: "dream",
    short: "Review finished work: consolidate memory and triage friction",
    long: r#"A dream is a pass over finished work. A project dream covers one directory
of the dream scope: its sessions that have ended, handoff docs, memory, and
the commits in its repo. The global dream covers the machine: the project
dreams committed since the last one, every project's memory, the machine
memory (<data dir>/memory, whose start_here.md goes into every agent's
briefing), the friction box, and the evidence across projects.

A project dream's Claude agent, dream-<id>, reads them and writes back
only through agent dream's own verbs: it consolidates memory and keeps a
diary. The global dream is two agents and code: a synthesizer,
dream-<id>-synth, proposes a change set (memory changes, and friction
triage: duplicates; never resolving a report as fixed) as ideas; a critic on the
other model, dream-<id>-critic, checks each against the primary sources it
cites; and code applies the approved ones and commits.

Dreaming is opt-in by directory: only sessions run in a directory of the
dream scope (or below one) are reviewed, with their memory and commits;
the friction box is the host's whatever the scope. The first dream looks
back 7 days, and nothing older is ever taken unless it is written to again.

People (or a timer) run these:

  scope    choose the directories dreaming covers (add, remove, list)
  gather   what the next dream would review, without starting one
  run      start a dream: gather, record it, write its digest, spawn its agent
  list     the dreams so far
  show     one dream: its diary and what it was given
  schedule run dreams on a timer (daily HH:MM, every Nh, off, status)

A dream's agents run these, on their own open dream only:

  a project dream's agent: note, commit, abandon, friction dup,
    limitation, roster note, memory put|remove
  the global dream's synthesizer: idea, done (and note, abandon, limitation)
  the global dream's critic: judge, done (and note, abandon, limitation)
  any: ideas, memory get and check, show and list (they only read)

An item counts as reviewed once its dream commits, at the version it had
then: a session written to again or a friction entry voted on comes back.
A dream that is abandoned, or whose agent goes away, leaves its items for
the next one. With nothing new, a dream is recorded as quiet and no agent
starts, until the last committed dream (the project's, or the last global
one) is 7 days old. Only one dream is open at a time."#,
    example: r#"  agent dream scope add ~/src/app
  agent dream gather
  agent dream run --dry-run
  agent dream run
  agent dream run --global
  agent dream list
  agent dream show 3"#,
    args: ArgRule::Any,
    ..Doc::DEFAULT
};

pub fn def() -> Def {
    Def::group(
        &DOC,
        vec![
            scope_def(),
            gather_def(),
            super::dream_state::def(),
            super::dream_claims::def(),
            run_def(),
            list_def(),
            show_def(),
            note_def(),
            commit_def(),
            abandon_def(),
            friction_def(),
            limitation_def(),
            triage::dream_finding_def(),
            super::dream_read::read_def(),
            super::dream_config::config_def(),
            super::dream_steps::idea_def(),
            super::dream_steps::ideas_def(),
            super::dream_steps::judge_def(),
            super::dream_steps::done_def(),
            roster_def(),
            super::dream_act::act_def(),
            super::dream_proposals::propose_def(),
            super::dream_proposals::proposals_def(),
            super::dream_memory::def(),
            super::dream_schedule::def(),
        ],
    )
}

#[cfg(test)]
#[path = "dream_test.rs"]
mod dream_test;
