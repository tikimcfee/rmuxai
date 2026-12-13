//! SQLite-based persistence for the agent tool (Go `internal/storage`).
//!
//! The database is shared with the Go binary during rollout, so the schema,
//! migrations, pragmas and every stored value's text are the Go's exactly:
//! see [`gotime`] for timestamps and [`gojson`] for the JSON columns.

pub mod act;
pub mod commands;
pub mod dream_proposals;
pub mod dream_workers;
pub mod dreams;
pub mod findings;
pub mod friction;
pub mod friction_links;
pub mod gojson;
pub mod gotime;
pub mod host_rename;
pub mod host_state;
pub mod jobs;
pub mod manage;
pub mod models;
pub mod practice_proposals;
pub mod roster;
pub mod session_reports;
pub mod sqlite;
pub mod storage;
pub mod store_seq;
pub mod task_items;
pub mod task_outbox;
pub mod tree;

#[cfg(test)]
mod commands_test;
#[cfg(test)]
mod dream_workers_test;
#[cfg(test)]
mod dreams_test;
#[cfg(test)]
mod findings_test;
#[cfg(test)]
mod friction_links_test;
#[cfg(test)]
mod friction_test;
#[cfg(test)]
mod host_rename_test;
#[cfg(test)]
mod roster_test;
#[cfg(test)]
mod store_seq_test;
#[cfg(test)]
mod task_items_test;
#[cfg(test)]
mod task_outbox_test;
#[cfg(test)]
mod tree_test;

pub use act::{
    ACT_ABANDONED, ACT_ASKED, ACT_DONE, ACT_FAILED, ACT_OPEN, ActRun, SCOPE_ASK, SCOPE_BRANCH,
    SCOPE_COMMIT, SCOPE_FIX, SCOPES, scope_rank,
};
pub use dream_proposals::{
    PROPOSAL_ACCEPTED, PROPOSAL_PENDING, PROPOSAL_REJECTED, PROPOSAL_SKIP, Proposal,
};
pub use dream_workers::{
    CALLER_SYNTHESIS, DreamIdea, DreamWorker, IDEA_APPLIED, IDEA_APPROVED, IDEA_PROPOSED,
    IDEA_REJECTED, IDEA_SKIPPED, IdeaVote, ROLE_CRITIC, ROLE_DREAMER, ROLE_GENERATOR, ROLE_SWEEPER,
    Scores, Verdict, WORKER_DONE, WORKER_FAILED, WORKER_RUNNING,
};
pub use dreams::{
    DREAM_ABANDONED, DREAM_COMMITTED, DREAM_KIND_GLOBAL, DREAM_KIND_PROJECT, DREAM_OPEN,
    DREAM_QUIET, Dream, DreamItem, DreamOf,
};
pub use findings::{
    FINDING_CLOSED, FINDING_DROPPED, FINDING_DUPLICATE, FINDING_FIXED, FINDING_OPEN,
    FINDING_PENDING, FINDING_WONTFIX, Finding, FindingFilter,
};
pub use gotime::Time;
pub use host_rename::HostRenamed;
pub use jobs::{Job, PromotedScript};
pub use manage::{Pruned, Untracked, UsageRow};
pub use models::*;
pub use practice_proposals::{
    NewPracticeProposal, PRACTICE_PROPOSAL_ACCEPTED, PRACTICE_PROPOSAL_ACTION_ACCEPT,
    PRACTICE_PROPOSAL_ACTION_COMMENT, PRACTICE_PROPOSAL_ACTION_DECLINE,
    PRACTICE_PROPOSAL_ACTION_WITHDRAW, PRACTICE_PROPOSAL_DECLINED, PRACTICE_PROPOSAL_OPEN,
    PRACTICE_PROPOSAL_WITHDRAWN, PracticeProposalNote, PracticeProposalRecord,
};
pub use roster::{RosterEntry, RosterNote, RosterPick};
pub use session_reports::{PUBLISHED_SESSION_EVENTS, SessionReport};
pub use sqlite::{ClaimUpdate, InterruptHandle, MessageEvents, Store, new_sqlite_storage};
pub use storage::SQLiteStorage;
pub use store_seq::{
    SEQ_READER_BUSY_TIMEOUT, SEQ_SLICE_AGENTS, SEQ_SLICE_DECISIONS, SEQ_SLICE_FINDINGS,
    SEQ_SLICE_FLEET, SEQ_SLICE_FRICTION, SEQ_SLICE_JOBS, SEQ_SLICE_PRACTICE, SEQ_SLICE_SESSIONS,
    SEQ_SLICE_TASKS, STORE_META_TABLE, STORE_SLICE_SEQ_TABLE, StoreSeqReader, StoreSeqSnapshot,
    StoreWriteBarrier, TRACKED_SEQ_SLICES, TRACKED_SEQ_TABLES, TRACKED_TABLE_SLICES,
    TRIGGER_SCHEMA_VERSION, canonicalize_db_path,
};
pub use task_items::{
    MAX_TASK_SEQ, TASK_STORE_SCHEMA_VERSION, TaskUpdateConflictError, is_valid_host_prefix,
    parse_decision_id, parse_task_id,
};
pub use task_outbox::{
    LegacyImportInput, LegacyVoteInsert, OUTBOX_ACK_APPLIED, OUTBOX_ACK_REFUSED,
    OutboxApplyStoreOutcome, OutboxCreateReportInput, OutboxNoteInput, OutboxVoteInput,
    TaskAppliedRow, TaskLinkRow, TaskOutboxAckRow, TaskOutboxCounts, TaskOutboxEntryView,
    TaskOutboxNotFoundError, TaskOutboxRow,
};
pub use tree::{
    AGENT_MESSAGE, AGENT_REMOVED, AGENT_SPAWNED, AGENT_STATUS, AgentEvent, Run, Tree,
    open_read_only,
};
