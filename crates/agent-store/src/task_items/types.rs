//! Core types, errors, constants, and ID helpers for fleet task persistence.

use std::collections::BTreeMap;

use anyhow::{Context, Result, bail};

use crate::gotime::Time;

/// Current major schema version recorded in `task_meta.schema_version`.
/// Schema v3: four states plus badges, reports, links.
pub const TASK_STORE_SCHEMA_VERSION: u32 = 3;

/// Maximum sequence number accepted in `<host>-t<seq>` / `<host>-d<seq>` IDs
/// (`2^53 - 1`, matching JSON safe integer bounds and preventing `i64` overflow).
pub const MAX_TASK_SEQ: i64 = (1_i64 << 53) - 1;

/// Most characters a resolution may hold (design S0 §6).
pub const MAX_RESOLUTION_CHARS: usize = 2000;

/// Whether `err` is a failure a retry may get past: a storage or I/O error,
/// or a version conflict (the item changed under the caller).
pub fn is_retryable_store_error(err: &anyhow::Error) -> bool {
    err.chain().any(|e| {
        e.downcast_ref::<rusqlite::Error>().is_some()
            || e.downcast_ref::<std::io::Error>().is_some()
            || e.downcast_ref::<TaskUpdateConflictError>().is_some()
            || e.downcast_ref::<LandScanMovedError>().is_some()
    })
}

/// The recorded scan tip moved since the run read it (another run recorded
/// first): a rerun starts from the new one.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LandScanMovedError {
    pub source: String,
    pub expected: String,
    pub recorded: String,
}

impl std::fmt::Display for LandScanMovedError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let short = |s: &str| -> String {
            if s.is_empty() {
                "none".to_string()
            } else {
                s.chars().take(12).collect()
            }
        };
        write!(
            f,
            "the last scan of {} moved to {} since this run read {}: run land-check again",
            self.source,
            short(&self.recorded),
            short(&self.expected)
        )
    }
}

impl std::error::Error for LandScanMovedError {}

/// Optimistic-lock conflict returned by [`crate::sqlite::Store::mutate_task_item`] when
/// `expected_version` does not match the current row version (or the row was
/// modified concurrently).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TaskUpdateConflictError {
    pub id: String,
    pub expected: i64,
    pub actual: Option<i64>,
    /// How the error names the item (`t12` on its own store host).
    pub short_id: String,
    /// The item's state and owner now (schema v3, design S0 §7).
    pub state: String,
    pub owner: String,
}

impl std::fmt::Display for TaskUpdateConflictError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let name = if self.short_id.is_empty() {
            &self.id
        } else {
            &self.short_id
        };
        match self.actual {
            Some(actual) => {
                let owner = if self.owner.is_empty() {
                    "no owner".to_string()
                } else {
                    format!("owner {}", self.owner)
                };
                write!(
                    f,
                    "{name} is at version {actual}, not {expected} (--if-version {expected}): it changed since you read it (now {state}, {owner}). Run agent task show {name} and retry with --if-version {actual}.",
                    expected = self.expected,
                    state = self.state,
                )
            }
            None => write!(
                f,
                "update conflict on {}: item was modified concurrently",
                self.id
            ),
        }
    }
}

impl std::error::Error for TaskUpdateConflictError {}

/// Shortens a revision for display (12 characters, as elsewhere in the store).
pub(super) fn short12(rev: &str) -> String {
    rev.chars().take(12).collect()
}

/// Caps `s` at `max` characters, ending a cut text with an ellipsis.
pub(super) fn cap_chars(s: &str, max: usize) -> String {
    if s.chars().count() <= max {
        return s.to_string();
    }
    let mut out: String = s.chars().take(max.saturating_sub(1)).collect();
    out.push('…');
    out
}

/// Matches `agent_bus::validate_host` (`^[A-Za-z0-9][A-Za-z0-9_-]*$`).
pub fn is_valid_host_prefix(s: &str) -> bool {
    let mut bytes = s.bytes();
    let Some(first) = bytes.next() else {
        return false;
    };
    first.is_ascii_alphanumeric()
        && bytes.all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
}

/// Parses `<origin_host>-t<seq>` from the right so hyphenated hostnames
/// (such as `Mac-Studio-t14`) parse cleanly.
pub fn parse_task_id(id: &str) -> Result<(&str, i64)> {
    parse_prefixed_id(id, "-t", "task")
}

fn parse_prefixed_id<'a>(id: &'a str, sep: &str, kind: &str) -> Result<(&'a str, i64)> {
    let Some((host, seq_str)) = id.rsplit_once(sep) else {
        bail!("invalid {kind} id {id:?}: expected <host>{sep}<number>");
    };
    if !is_valid_host_prefix(host) {
        bail!("invalid {kind} id {id:?}: invalid host prefix {host:?}");
    }
    if seq_str.is_empty() || !seq_str.bytes().all(|b| b.is_ascii_digit()) {
        bail!("invalid {kind} id {id:?}: sequence {seq_str:?} must be a positive integer");
    }
    let seq: i64 = seq_str
        .parse()
        .with_context(|| format!("invalid {kind} id {id:?}: sequence out of range"))?;
    if seq <= 0 || seq > MAX_TASK_SEQ || seq.to_string() != seq_str {
        bail!(
            "invalid {kind} id {id:?}: sequence {seq_str:?} must be a canonical integer in 1..={MAX_TASK_SEQ}"
        );
    }
    Ok((host, seq))
}

/// Metadata kept in `task_meta`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TaskMeta {
    pub schema_version: u32,
    pub store_host: String,
    pub prefixes: Vec<String>,
    pub next_task_seq: i64,
}

/// Stored row in `task_items`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TaskItemRow {
    pub id: String,
    pub title: String,
    pub body: String,
    pub state: String,
    pub prev_state: String,
    pub blocked_reason: String,
    pub parent_id: String,
    pub source: String,
    pub target_hosts: Vec<String>,
    pub installed_hosts: Vec<String>,
    pub owner: String,
    pub claim_host: String,
    pub claim_agent: String,
    pub assigned_by: String,
    pub claimed_at: Time,
    pub priority: i32,
    pub created_by: String,
    pub created_at: Time,
    pub updated_at: Time,
    pub closed_at: Time,
    pub version: i64,
    /// Schema v3 (S0): `task` or `report`; empty reads as `task`.
    pub kind: String,
    pub resolution: String,
    /// Schema v3: `commit|note|action|wontfix|duplicate`, empty while open.
    pub outcome: String,
    pub error_signature: String,
    pub origin_host: String,
    pub check_rev: String,
    pub landed_rev: String,
    /// Optional check-in threshold in seconds from `claimed_at` (`0` = unset).
    pub budget_secs: i64,
    /// Last timestamp when evidence arrived on this task (claim, ref, check, note, budget).
    pub last_evidence_at: Time,
    /// Count of recorded check runs (`agent run --task` / `agent task check`).
    pub check_runs: i64,
    /// True while an active task is explicitly marked awaiting review.
    pub awaiting_review: bool,
    /// Links naming this item, either end (`task_links`, schema v3).
    pub links: Vec<TaskLinkRow>,
}

/// Stored row in `task_links` (schema v3): `task_id` resolves or duplicates
/// the report `report_id`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TaskLinkRow {
    pub task_id: String,
    pub report_id: String,
    pub kind: String,
    pub created_at: Time,
}

impl TaskItemRow {
    /// Whether this is a report (`kind = 'report'`, schema v3).
    pub fn is_report(&self) -> bool {
        self.kind == "report"
    }
}

/// Stored row in `task_deps`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TaskDepRow {
    pub item_id: String,
    pub depends_on: String,
    pub created_at: Time,
}

/// Stored row in `task_refs`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TaskRefRow {
    pub id: i64,
    pub item_id: String,
    pub source: String,
    pub line: String,
    pub revision: String,
    pub subject: String,
    pub verified_on: String,
    pub verified_at: Time,
    pub published: bool,
    pub source_url: String,
    pub is_head: bool,
}

/// Stored row in `task_installs`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TaskInstallRow {
    pub item_id: String,
    pub host: String,
    pub build_revision: String,
    pub installed_at: Time,
    pub source: String,
}

/// Stored row in `task_notes`.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct TaskNoteRow {
    pub id: i64,
    pub item_id: String,
    pub kind: String,
    pub author: String,
    pub body: String,
    pub meta: BTreeMap<String, serde_json::Value>,
    pub created_at: Time,
}

/// Stored row in `task_artifacts`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TaskArtifactRow {
    pub id: i64,
    pub item_id: String,
    pub kind: String,
    pub host: String,
    pub ref_value: String,
    pub created_by: String,
    pub created_at: Time,
    pub cleaned_at: Time,
}

/// Full item view returned by [`crate::sqlite::Store::get_task_detail`].
#[derive(Debug, Clone, Default, PartialEq)]
pub struct TaskDetailRow {
    pub item: TaskItemRow,
    pub refs: Vec<TaskRefRow>,
    pub deps: Vec<TaskDepRow>,
    pub children: Vec<TaskItemRow>,
    pub notes: Vec<TaskNoteRow>,
    pub installs: Vec<TaskInstallRow>,
    pub artifacts: Vec<TaskArtifactRow>,
}

/// Full store dump for JSONL export/import.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct TaskSnapshot {
    pub meta: TaskMeta,
    pub items: Vec<TaskItemRow>,
    pub deps: Vec<TaskDepRow>,
    pub refs: Vec<TaskRefRow>,
    pub installs: Vec<TaskInstallRow>,
    pub notes: Vec<TaskNoteRow>,
    pub artifacts: Vec<TaskArtifactRow>,
}

/// Counts and newly added prefixes returned by [`crate::sqlite::Store::import_task_snapshot`].
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TaskImportCounts {
    pub items: usize,
    pub deps: usize,
    pub refs: usize,
    pub installs: usize,
    pub notes: usize,
    pub artifacts: usize,
    pub prefixes_added: Vec<String>,
}

/// Input to [`crate::sqlite::Store::create_task_item`].
#[derive(Debug, Clone, Default)]
pub struct NewTaskItem {
    pub title: String,
    pub body: String,
    pub parent_id: String,
    pub depends_on: Vec<String>,
    pub source: String,
    pub target_hosts: Vec<String>,
    pub owner: String,
    pub claim_host: String,
    pub claim_agent: String,
    pub assigned_by: String,
    pub priority: i32,
    pub created_by: String,
    /// Schema v3 (S0): `task` (empty) or `report`.
    pub kind: String,
    pub error_signature: String,
    pub origin_host: String,
    /// Create it `active`, claimed by `owner` (`--claim`, schema v3): the
    /// dependency rule of a claim applies.
    pub claim: bool,
    /// Reports this task resolves (`--resolves`, schema v3).
    pub resolves: Vec<String>,
    /// Optional check-in threshold in seconds (`0` = unset).
    pub budget_secs: i64,
}

/// Input for attaching a verified revision ref inside an update transaction.
#[derive(Debug, Clone, Default)]
pub struct NewTaskRef {
    pub source: String,
    pub line: String,
    pub revision: String,
    pub subject: String,
    pub verified_on: String,
    pub published: bool,
    pub source_url: String,
}

/// Input for attaching an artifact inside an update transaction.
#[derive(Debug, Clone, Default)]
pub struct NewTaskArtifact {
    pub kind: String,
    pub host: String,
    pub ref_value: String,
    pub created_by: String,
}

/// Input for appending a timeline note inside a write transaction.
#[derive(Debug, Clone, Default)]
pub struct NewTaskNote {
    pub kind: String,
    pub author: String,
    pub body: String,
    pub meta: BTreeMap<String, serde_json::Value>,
}

/// Filter for [`crate::sqlite::Store::list_task_items`].
#[derive(Debug, Clone, Default)]
pub struct TaskItemFilter {
    pub state: Option<String>,
    pub owner: String,
    pub source: String,
    pub parent_id: String,
    pub all: bool,
    /// Schema v3 (S0): only `task` or only `report` items (empty: both).
    pub kind: String,
    /// Schema v3: only items filed from this host.
    pub origin_host: String,
}

/// Filter for [`crate::sqlite::Store::list_task_artifacts`].
#[derive(Debug, Clone, Default)]
pub struct TaskArtifactFilter {
    pub item_id: String,
    pub landed: bool,
    pub uncleaned: bool,
    pub host: String,
    pub source: String,
    pub kind: Option<String>,
}

/// Stored registered check entry persisted in `task_meta.checks`.
#[derive(Debug, Clone, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct StoredTaskCheck {
    pub name: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub sha256: String,
}

/// Registered check entry looked up for `item.repo` during [`crate::sqlite::Store::record_task_check`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RegisteredCheck<'a> {
    /// Expected promoted script name.
    pub name: &'a str,
    /// Optional 64-hex SHA-256 content pin (empty means name-only).
    pub sha256: &'a str,
}

/// Input to [`crate::sqlite::Store::record_task_check`].
#[derive(Clone, Debug)]
pub struct TaskCheckInput {
    pub item_id: String,
    pub job_id: i64,
    /// Bus-verified host (or local store host) where the job ran; never taken
    /// from an untrusted request field.
    pub job_host: String,
    pub script: String,
    /// Promoted script name from `jobs.promoted` (empty if run from a plain path).
    pub promoted_script: String,
    pub sha256: String,
    pub cwd: String,
    pub source_dir: String,
    pub source: String,
    pub revision: String,
    pub local_changes: i32,
    pub exit_code: Option<i32>,
    pub not_run: bool,
    pub author: String,
    /// `--if-version`: record only while the item is at this version.
    pub expected_version: Option<i64>,
}

/// Input to [`crate::sqlite::Store::record_batch_child_check`].
#[derive(Clone, Debug)]
pub struct BatchChildGreenInput {
    pub child_id: String,
    pub batch_parent: String,
    pub batch_revision: String,
    pub expected_source: String,
    pub expected_revision: String,
    pub job_ref: String,
    pub job_id: Option<i64>,
    pub job_host: String,
    pub script: String,
    pub promoted_script: String,
    pub sha256: String,
    pub author: String,
    pub extra_note: String,
}
