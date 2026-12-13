//! Wire types for the fleet Practice View (`Slice::Practice`, `HostView.practice`),
//! practice store edits (`OP_PRACTICE_EDIT`), and practice proposals
//! (`OP_PRACTICE_PROPOSE`, `OP_PRACTICE_PROPOSAL_ANSWER`).
//!
//! Strictly additive, zero-I/O wire contract shared between `agent-bus`,
//! `agent-manage`, `agent-manager-core`, and display clients (`glyph3d-rs`).

use serde::{Deserialize, Serialize};

use crate::serde_helpers::{is_false, is_zero_i64, is_zero_u64, null_default};

/// Status values for [`PracticeProposal::status`].
pub const PROPOSAL_STATUS_OPEN: &str = "open";
pub const PROPOSAL_STATUS_ACCEPTED: &str = "accepted";
pub const PROPOSAL_STATUS_DECLINED: &str = "declined";
pub const PROPOSAL_STATUS_WITHDRAWN: &str = "withdrawn";

/// Action values for [`PracticeProposalAnswerRequest::action`].
pub const PROPOSAL_ACTION_ACCEPT: &str = "accept";
pub const PROPOSAL_ACTION_DECLINE: &str = "decline";
pub const PROPOSAL_ACTION_COMMENT: &str = "comment";
pub const PROPOSAL_ACTION_WITHDRAW: &str = "withdraw";

/// Note kind values for [`ProposalNote::kind`].
pub const PROPOSAL_NOTE_COMMENT: &str = "comment";
pub const PROPOSAL_NOTE_ACCEPT: &str = "accept";
pub const PROPOSAL_NOTE_DECLINE: &str = "decline";
pub const PROPOSAL_NOTE_WITHDRAW: &str = "withdraw";

/// `HostView.practice` (slice `practice`), served by the practice store host only.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct PracticeView {
    #[serde(default, deserialize_with = "null_default")]
    pub store_id: String,
    /// Practice store git HEAD full SHA (empty if not a git repo).
    #[serde(default, deserialize_with = "null_default")]
    pub head: String,
    /// Monotonic sequence bumped on every proposal insert/answer/note.
    #[serde(default, skip_serializing_if = "is_zero_u64")]
    pub proposals_seq: u64,
    /// Newest published snapshot revision (`vN`, 0 if none).
    #[serde(default, skip_serializing_if = "is_zero_u64")]
    pub published_ver: u64,
    /// Store git SHA that `published_ver` was published from.
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub published_rev: String,
    /// Commits on the store since `published_rev`, newest first.
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "Vec::is_empty"
    )]
    pub unpublished: Vec<StoreCommit>,
    /// True iff the caller may invoke `practice_edit` locally on this host.
    #[serde(default, skip_serializing_if = "is_false")]
    pub editable: bool,
    /// Configured `max_always_on_bytes` budget ceiling.
    #[serde(default, skip_serializing_if = "is_zero_u64")]
    pub budget_bytes: u64,
    /// Rendered always-on totals per set (`global`, `host:<name>`, `repo:<name>`).
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "Vec::is_empty"
    )]
    pub rendered: Vec<RenderedSet>,
    /// Store files in INDEX order. Tree grouping is by `kind`, then `path`.
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "Vec::is_empty"
    )]
    pub items: Vec<PracticeItem>,
    /// Parsed `CHANGELOG.md` entries.
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "Vec::is_empty"
    )]
    pub changelog: Vec<ChangelogEntry>,
    /// Boundary baseline status relative to `boundary-baseline-2026-12-09`.
    #[serde(default)]
    pub baseline: PracticeBaseline,
    /// Open proposals plus up to 50 newest closed proposals.
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "Vec::is_empty"
    )]
    pub proposals: Vec<PracticeProposal>,
    /// Open friction citing a store file (counts per file plus citing entries).
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "Vec::is_empty"
    )]
    pub rubbing: Vec<PracticeRubbing>,
}

/// One commit on the practice store since the last published snapshot.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct StoreCommit {
    #[serde(default, deserialize_with = "null_default")]
    pub sha: String,
    #[serde(default, deserialize_with = "null_default")]
    pub by: String,
    #[serde(default, deserialize_with = "null_default")]
    pub at: String,
    #[serde(default, deserialize_with = "null_default")]
    pub subject: String,
}

/// One rendered always-on rule set total.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct RenderedSet {
    /// `"global"`, `"host:<name>"`, or `"repo:<name>"`.
    #[serde(default, deserialize_with = "null_default")]
    pub set: String,
    #[serde(default, deserialize_with = "null_default")]
    pub harness: String,
    #[serde(default)]
    pub bytes: u64,
}

/// One file in the practice store, in INDEX order.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct PracticeItem {
    /// Store-relative path, e.g. `"rules/10-how-to-work.md"`.
    #[serde(default, deserialize_with = "null_default")]
    pub path: String,
    /// `"rule" | "overlay" | "skill" | "role" | "hook" | "doc"`.
    #[serde(default, deserialize_with = "null_default")]
    pub kind: String,
    #[serde(default, deserialize_with = "null_default")]
    pub title: String,
    /// Rendered `RuleScope` labels (`"global"`, `"host:hub"`, `"repo:x"`, `"place:y"`).
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "Vec::is_empty"
    )]
    pub scopes: Vec<String>,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "Vec::is_empty"
    )]
    pub harnesses: Vec<String>,
    #[serde(default, skip_serializing_if = "is_zero_i64")]
    pub priority: i64,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub summary: String,
    /// Raw file size in bytes.
    #[serde(default)]
    pub bytes: u64,
    /// Bytes this item adds to an always-on rendered rule set (0 if not always-on).
    #[serde(default, skip_serializing_if = "is_zero_u64")]
    pub rendered_bytes: u64,
    /// Full UTF-8 file content (scrubbed on remote reads).
    #[serde(default, deserialize_with = "null_default")]
    pub content: String,
    /// Git blob SHA of `content` at `head` (edit base for CAS conflict detection).
    #[serde(default, deserialize_with = "null_default")]
    pub blob: String,
    /// True for `rules/30*` or `hooks/`: edits here are loosens-boundary candidates.
    #[serde(default, skip_serializing_if = "is_false")]
    pub boundary: bool,
    /// True when this file differs from the boundary baseline tag at `head`.
    #[serde(default, skip_serializing_if = "is_false")]
    pub changed_since_baseline: bool,
    /// True when `practice_edit` accepts this file path.
    #[serde(default, skip_serializing_if = "is_false")]
    pub editable: bool,
}

/// One parsed entry from `CHANGELOG.md`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ChangelogEntry {
    /// Section heading text, e.g. `"v8 (2026-12-09)"`.
    #[serde(default, deserialize_with = "null_default")]
    pub heading: String,
    /// Parsed version label (`"v8"`), empty when none.
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub version: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub date: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub what: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub why: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub hypothesis: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub measure: String,
    /// Joined `"Early result"` / `"Result"` lines; empty when none recorded yet.
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub result: String,
    /// True when `measure` is non-empty and `result` is empty.
    #[serde(default, skip_serializing_if = "is_false")]
    pub measure_open: bool,
    /// Verbatim markdown body of this section.
    #[serde(default, deserialize_with = "null_default")]
    pub body: String,
}

/// Security/approval boundary baseline metadata for the practice store.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct PracticeBaseline {
    #[serde(default, deserialize_with = "null_default")]
    pub tag: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub rev: String,
    /// Boundary files (`rules/30*`, `hooks/*`) differing from `tag` at `head`.
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "Vec::is_empty"
    )]
    pub changed_boundary_paths: Vec<String>,
}

/// One practice change proposal stored in the hub task DB beside friction.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct PracticeProposal {
    #[serde(default)]
    pub id: i64,
    /// `"open" | "accepted" | "declined" | "withdrawn"`.
    #[serde(default, deserialize_with = "null_default")]
    pub status: String,
    #[serde(default, deserialize_with = "null_default")]
    pub path: String,
    /// One-line summary of the proposed change.
    #[serde(default, deserialize_with = "null_default")]
    pub what: String,
    #[serde(default, deserialize_with = "null_default")]
    pub why: String,
    /// Unified diff against `base_blob`; empty for prose-only proposals.
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub patch: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub base_blob: String,
    /// Verified caller identity (`agent@host`, or person).
    #[serde(default, deserialize_with = "null_default")]
    pub proposed_by: String,
    #[serde(default, deserialize_with = "null_default")]
    pub created_at: String,
    #[serde(default, skip_serializing_if = "is_false")]
    pub loosens_boundary_candidate: bool,
    /// Comments and resolution notes, oldest first.
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "Vec::is_empty"
    )]
    pub notes: Vec<ProposalNote>,
    /// Store commit SHA when `status == "accepted"`.
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub commit: String,
}

/// One note or resolution record attached to a [`PracticeProposal`].
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProposalNote {
    #[serde(default, deserialize_with = "null_default")]
    pub by: String,
    #[serde(default, deserialize_with = "null_default")]
    pub at: String,
    /// `"comment" | "accept" | "decline" | "withdraw"`.
    #[serde(default, deserialize_with = "null_default")]
    pub kind: String,
    #[serde(default, deserialize_with = "null_default")]
    pub text: String,
}

/// Open friction entries citing one store file.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct PracticeRubbing {
    #[serde(default, deserialize_with = "null_default")]
    pub path: String,
    #[serde(default)]
    pub open: u64,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "Vec::is_empty"
    )]
    pub items: Vec<FrictionCite>,
}

/// Lightweight summary of one friction entry citing a practice file.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct FrictionCite {
    #[serde(default)]
    pub id: i64,
    /// Hub work-item id backing this cite (`<hub>-t<n>`, schema v3).
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub item_id: String,
    #[serde(default, deserialize_with = "null_default")]
    pub host: String,
    #[serde(default, deserialize_with = "null_default")]
    pub summary: String,
    #[serde(default, deserialize_with = "null_default")]
    pub status: String,
    #[serde(default)]
    pub votes: i64,
}

/// Request payload for local-only `control.sock` op `OP_PRACTICE_EDIT`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct PracticeEditRequest {
    #[serde(default, deserialize_with = "null_default")]
    pub path: String,
    #[serde(default, deserialize_with = "null_default")]
    pub content: String,
    /// One-line explanation for the CHANGELOG stub and commit message.
    #[serde(default, deserialize_with = "null_default")]
    pub why: String,
    /// Must equal the file's git blob SHA at HEAD, else `conflict:`.
    #[serde(default, deserialize_with = "null_default")]
    pub base_blob: String,
    /// `0`, or the open proposal ID that this edit accepts and links to the commit.
    #[serde(default, skip_serializing_if = "is_zero_i64")]
    pub proposal: i64,
}

/// Outcome reply for `OP_PRACTICE_EDIT` (clients never patch cached view from replies).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct PracticeEditResponse {
    #[serde(default, deserialize_with = "null_default")]
    pub commit: String,
    #[serde(default, deserialize_with = "null_default")]
    pub head: String,
    #[serde(default, skip_serializing_if = "is_false")]
    pub loosens_boundary_candidate: bool,
    /// Optional non-fatal warning after a commit landed (e.g., proposal link
    /// failed or a concurrently-edited working-tree file was left untouched).
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub warning: String,
}

/// Request payload for `OP_PRACTICE_PROPOSE`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct PracticeProposeRequest {
    #[serde(default, deserialize_with = "null_default")]
    pub path: String,
    #[serde(default, deserialize_with = "null_default")]
    pub what: String,
    #[serde(default, deserialize_with = "null_default")]
    pub why: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub patch: String,
    /// Optional git blob SHA at proposal time (wall sends `item.blob`; CLI may
    /// omit and the server fills it from store HEAD).
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub base_blob: String,
}

/// Outcome reply for `OP_PRACTICE_PROPOSE`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct PracticeProposeResponse {
    #[serde(default)]
    pub id: i64,
}

/// Request payload for `OP_PRACTICE_PROPOSAL_ANSWER`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct PracticeProposalAnswerRequest {
    #[serde(default)]
    pub id: i64,
    /// `"accept" | "decline" | "comment" | "withdraw"`.
    #[serde(default, deserialize_with = "null_default")]
    pub action: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub note: String,
}

/// Outcome reply for `OP_PRACTICE_PROPOSAL_ANSWER`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct PracticeProposalAnswerResponse {
    /// Resulting store commit SHA when `action == "accept"` with a patch.
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub commit: String,
    /// Optional non-fatal warning after a commit landed (e.g., proposal link
    /// failed or a concurrently-edited working-tree file was left untouched).
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub warning: String,
}

/// Reply payload for [`crate::TaskAction::PracticeProposalList`].
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct PracticeProposalsReply {
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "Vec::is_empty"
    )]
    pub proposals: Vec<PracticeProposal>,
    #[serde(default, skip_serializing_if = "is_zero_u64")]
    pub proposals_seq: u64,
}
