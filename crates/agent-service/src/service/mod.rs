//! Go `internal/service`: business logic for agent operations.
//!
//! [`AgentService`] keeps its Go shape: one struct, the Go methods as
//! methods, split over the same files (`impl AgentService` blocks per
//! file). Where the Go takes a `context.Context` only to end its waits, the
//! methods that can wait take a [`Ctx`] (see ctx.rs); the rest take none.

mod adopt;
mod agent_service;
mod caller;
mod confine;
mod ctx;
mod departed;
mod dialog;
mod errors;
mod events;
mod friction;
mod git_read;
mod gone;
mod handover;
mod held;
mod hook;
mod instructions;
mod message_lines;
mod model;
mod practice_status;
mod practice_wire;
mod resume;
pub mod revive;
mod rpc;
mod slash;
mod status;
mod submit;
mod task_claims;
mod tasks;
#[cfg(test)]
mod tasks_test;
mod transcripts;
mod trust;

pub use adopt::*;
pub use agent_service::*;
pub use caller::termd_cgroup_leaf;
pub use confine::STATE_KEY_DREAM_READ;
pub use ctx::{CancelFn, Context, ContextError};
pub use departed::{
    DepartedAgent, DepartedAgents, departed_agents, ended_runs_for_discovery, stat_transcript,
    transcript_harness,
};
pub use dialog::*;
pub use errors::AgentNotFoundError;
pub use events::*;
pub use friction::*;
pub use gone::*;
pub use handover::*;
pub use held::*;
pub use hook::*;
pub use instructions::{
    ACT_AGENT_COMMANDS, AGENT_SAFE_COMMANDS, AssignedWorkBrief, BRIEF_DATA_CLOSE, BRIEF_DATA_OPEN,
    BriefContext, DREAM_READ_COMMANDS, MAX_BRIEF_ANSWER_CHARS, MAX_BRIEF_DECISIONS_PER_TASK,
    MAX_BRIEF_QUESTION_CHARS, MAX_BRIEF_TASKS, MAX_BRIEF_TITLE_CHARS, MAX_BRIEF_TOTAL_BYTES,
    MAX_BRIEFING_BYTES, format_assigned_work, skill_text,
};
pub use message_lines::{message_line, message_preview, message_sender};
pub use model::{
    ResolvedSpawnModel, resolve_spawn_model_and_effort, validate_effort, validate_model,
};
pub use practice_status::practice_status_report;
pub use practice_wire::{
    practice_bundle_from_snapshot, practice_meta_from_snapshot, snapshot_bundle_from_wire,
    snapshot_meta_from_wire,
};
pub use resume::*;
pub use rpc::*;
pub use slash::*;
pub use status::*;
pub use submit::*;
pub use task_claims::*;
pub use tasks::*;
pub use transcripts::*;
pub use trust::*;

use std::time::Duration;

use agent_store::Time;

/// How long ago t was (Go's `time.Since(t)`); zero for a time in the future.
pub(crate) fn since(t: &Time) -> Duration {
    let d = Time::now().unix_nano().saturating_sub(t.unix_nano());
    if d <= 0 {
        Duration::ZERO
    } else {
        Duration::from_nanos(d as u64)
    }
}

/// Go's `time.Unix(0, nanos)`: that instant, in the local zone.
pub(crate) fn time_from_unix_nano(nanos: i64) -> Time {
    use chrono::TimeZone;
    Time(chrono::Local.timestamp_nanos(nanos).fixed_offset())
}

/// Go's `os.RemoveAll`: a path that doesn't exist is no error.
pub(crate) fn remove_all(path: &str) -> std::io::Result<()> {
    match std::fs::symlink_metadata(path) {
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(e) => Err(e),
        Ok(m) if m.is_dir() => match std::fs::remove_dir_all(path) {
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
            r => r,
        },
        Ok(_) => match std::fs::remove_file(path) {
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
            r => r,
        },
    }
}

/// Go's `os.UserHomeDir` error: "$HOME is not defined".
pub(crate) fn user_home_dir() -> anyhow::Result<String> {
    agent_base::gostd::os::user_home_dir()
}
