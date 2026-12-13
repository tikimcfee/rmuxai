//! Wire payloads and op names for strictly local `control.sock` management ops
//! (`manage_backup`, `manage_prune`, `manage_track`, `manage_untrack`,
//! `friction_resolve`).
//!
//! None of these op names are registered in `agent-bus::ALL_OPS`,
//! `DEFAULT_REMOTE_OPS`, `RpcServer` queryables, or Zenoh peer ACLs. They
//! execute strictly in-process on the local host via `control.sock`.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use crate::actions::{FrictionEntry, FrictionRef};
use crate::fleet::Backup;
use crate::serde_helpers::{is_false, null_default};

/// Local-only `control.sock` op: copy this host's database to `backups/`.
pub const OP_MANAGE_BACKUP: &str = "manage_backup";

/// Local-only `control.sock` op: delete (or preview with `dry_run`) old records
/// of finished work.
pub const OP_MANAGE_PRUNE: &str = "manage_prune";

/// Local-only `control.sock` op: track previously untracked sessions again.
pub const OP_MANAGE_TRACK: &str = "manage_track";

/// Local-only `control.sock` op: stop tracking sessions (transcripts stay).
pub const OP_MANAGE_UNTRACK: &str = "manage_untrack";

/// Local-only `control.sock` op: resolve a local friction entry (and its
/// linked peer entries unless `only` is true).
pub const OP_FRICTION_RESOLVE: &str = "friction_resolve";

/// Local-only `control.sock` op: validate, commit an inline practice file edit
/// plus CHANGELOG stub on the practice store host (person-only).
pub const OP_PRACTICE_EDIT: &str = "practice_edit";

/// Local `control.sock` op: record a practice change proposal in the hub task DB.
pub const OP_PRACTICE_PROPOSE: &str = "practice_propose";

/// Local `control.sock` op: accept (with patch on store host, person-only),
/// decline, comment on, or withdraw a practice proposal.
pub const OP_PRACTICE_PROPOSAL_ANSWER: &str = "practice_proposal_answer";

/// Local-only `control.sock` op: fire-and-forget wake sent by the CLI after
/// appending an entry to this host's `task_outbox` so `OutboxWatcher` drains
/// immediately (zero timers or polling, schema v3).
pub const OP_OUTBOX_APPENDED: &str = "outbox_appended";

/// Request payload for local-only `control.sock` op [`OP_MANAGE_BACKUP`].
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ManageBackupRequest {
    /// After backing up, delete all but the newest `keep` backups created by
    /// `manage backup` (0 keeps all).
    #[serde(default)]
    pub keep: i64,
}

/// Response payload for local-only `control.sock` op [`OP_MANAGE_BACKUP`].
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ManageBackupResponse {
    pub backup: Backup,
    #[serde(default)]
    pub removed_backups: usize,
    #[serde(default)]
    pub freed_bytes: i64,
    #[serde(default)]
    pub output: String,
}

/// Request payload for local-only `control.sock` op [`OP_MANAGE_PRUNE`].
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ManagePruneRequest {
    /// Age cutoff: a duration back from now (`"30d"`, `"2w"`) or a local date
    /// (required).
    #[serde(default, deserialize_with = "null_default")]
    pub older_than: String,
    /// Preview what would be deleted without mutating the database or files.
    /// Required on the wire (no default) so omitting it never deletes by default.
    pub dry_run: bool,
    /// Also delete terminal logs of departed agents older than `older_than`.
    #[serde(default, skip_serializing_if = "is_false")]
    pub logs: bool,
    /// Skip the pre-prune database backup when `dry_run` is false.
    #[serde(default, skip_serializing_if = "is_false")]
    pub no_backup: bool,
}

/// Response payload for local-only `control.sock` op [`OP_MANAGE_PRUNE`].
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ManagePruneResponse {
    #[serde(default)]
    pub dry_run: bool,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "BTreeMap::is_empty"
    )]
    pub rows: BTreeMap<String, i64>,
    #[serde(default)]
    pub total_rows: i64,
    #[serde(default)]
    pub log_files: usize,
    #[serde(default)]
    pub log_bytes: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub backup: Option<Backup>,
    #[serde(default)]
    pub output: String,
}

/// Request payload for local-only `control.sock` op [`OP_MANAGE_TRACK`].
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ManageTrackRequest {
    /// Sessions to track again (`HARNESS:ID` or unique ID prefix).
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "Vec::is_empty"
    )]
    pub keys: Vec<String>,
    /// Track every untracked session again (mutually exclusive with `keys`).
    #[serde(default, skip_serializing_if = "is_false")]
    pub all: bool,
}

/// Response payload for local-only `control.sock` op [`OP_MANAGE_TRACK`].
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ManageTrackResponse {
    #[serde(default)]
    pub tracked: usize,
    #[serde(default)]
    pub output: String,
}

/// Request payload for local-only `control.sock` op [`OP_MANAGE_UNTRACK`].
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ManageUntrackRequest {
    /// Named sessions (`HARNESS:ID` or unique ID prefix). Mutually exclusive
    /// with filter flags (`state`, `older_than`, `harness`, `stale`).
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "Vec::is_empty"
    )]
    pub keys: Vec<String>,
    /// Allow untracking named sessions that are currently running.
    #[serde(default, skip_serializing_if = "is_false")]
    pub force: bool,
    /// Preview which sessions would be untracked without mutating the store.
    /// Required on the wire (no default) so omitting it never mutates by default.
    pub dry_run: bool,
    /// Comma-separated session states filter (`running`, `dormant`, `ended`,
    /// `missing`, `unknown`).
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub state: String,
    /// Age filter (`"30d"`, `"2w"`, or local date).
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub older_than: String,
    /// Harness filter (`"claude"`, `"agy"`, etc.).
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub harness: String,
    /// Only untrack sessions flagged stale.
    #[serde(default, skip_serializing_if = "is_false")]
    pub stale: bool,
}

/// Response payload for local-only `control.sock` op [`OP_MANAGE_UNTRACK`].
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ManageUntrackResponse {
    #[serde(default)]
    pub dry_run: bool,
    #[serde(default)]
    pub untracked: usize,
    #[serde(default)]
    pub bytes: i64,
    #[serde(default)]
    pub skipped_running: usize,
    #[serde(default)]
    pub output: String,
}

/// Request payload for local-only `control.sock` op [`OP_FRICTION_RESOLVE`].
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct FrictionResolveRequest {
    /// Local friction entry ID (must be `>= 1`).
    #[serde(default)]
    pub id: i64,
    /// Resolution note (required unless `linked` is true).
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub note: String,
    /// Close as `wontfix` instead of `resolved`.
    #[serde(default, skip_serializing_if = "is_false")]
    pub wontfix: bool,
    /// Resolve only this local entry without propagating to linked peers.
    #[serde(default, skip_serializing_if = "is_false")]
    pub only: bool,
    /// Propagate an already-closed entry's own resolution to still-open linked
    /// peers (`agent friction resolve <id> --linked`). Mutually exclusive with
    /// `note`, `wontfix`, and `only`.
    #[serde(default, skip_serializing_if = "is_false")]
    pub linked: bool,
}

/// Outcome of propagating a friction resolution to one linked entry.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FrictionPeerOutcome {
    Resolved,
    Already,
    Refused,
    Unreachable,
    NotFound,
}

/// Structured result for one peer entry visited while propagating a friction
/// resolution.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FrictionPeerResult {
    #[serde(default, deserialize_with = "null_default")]
    pub host: String,
    #[serde(default)]
    pub id: i64,
    pub outcome: FrictionPeerOutcome,
    /// Optional detail (refusal/unreachable error, already-closed status, or
    /// mismatched-entry summary) when non-empty.
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub detail: String,
}

/// Response payload for local-only `control.sock` op [`OP_FRICTION_RESOLVE`].
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct FrictionResolveResponse {
    pub entry: FrictionEntry,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "Vec::is_empty"
    )]
    pub peers: Vec<FrictionPeerResult>,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "Vec::is_empty"
    )]
    pub left: Vec<FrictionRef>,
    /// Non-empty when propagation failed partway after the local entry was
    /// resolved (or during a `linked` retry); `entry`, `peers`, and `left`
    /// preserve everything completed before the error.
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub error: String,
    #[serde(default)]
    pub output: String,
}
