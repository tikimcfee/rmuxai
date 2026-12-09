//! Wire request and response payloads for bus RPC actions (`respond`, `logs`,
//! `resume`, `revive`, `cleanup`, `friction`, `stage`).
//!
//! Shared between `agent-bus` (which re-exports every type and constant here),
//! `agent-manager-core`, and display clients such as the wall without pulling
//! in Zenoh or I/O dependencies.

use serde::{Deserialize, Serialize};

use crate::serde_helpers::{is_false, is_zero_i64, null_default};
use crate::time::Time;

// Canonical bus RPC op names shared between wire types, `agent-bus`, and
// `agent-manager-core`.
pub const OP_RESPOND: &str = "respond";
pub const OP_LOGS: &str = "logs";
pub const OP_RESUME: &str = "resume";
pub const OP_FRICTION: &str = "friction";
pub const OP_FLEET: &str = "fleet";
/// The manager's view of a host (`agent manage view`): read-only.
pub const OP_MANAGE: &str = "manage";
/// Staging a command for a person in a display terminal (`agent stage`).
pub const OP_STAGE: &str = "stage";
/// Fleet task and decision store (`docs/TASKS.md`): served only by hosts with
/// the task store role enabled (which also advertise `rmux/<host>/serves/tasks`).
pub const OP_TASKS: &str = "tasks";
/// Cleaning up an agent (`agent cleanup NAME@HOST`): the host runs its own
/// cleanup for that name, with its own refusals. It stops a session.
pub const OP_CLEANUP: &str = "cleanup";
/// Reviving an ended agent (`agent revive NAME@HOST`): continues its last
/// session (or takes over a CLI already running in its pane) and re-briefs it
/// from its handoff doc.
pub const OP_REVIVE: &str = "revive";
/// Bounded, serving-host-scrubbed windowed transcript reads for a store-registered agent.
pub const OP_TRANSCRIPT: &str = "transcript";

// ---------------------------------------------------------------------------
// Respond (`OP_RESPOND`: approve / deny / deliver)
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct RespondRequest {
    #[serde(default, deserialize_with = "null_default")]
    pub agent: String,
    #[serde(default, deserialize_with = "null_default")]
    pub response: String,
    #[serde(default, skip_serializing_if = "is_false")]
    pub force: bool,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub expect_tool: String,
}

pub const RESPONSE_APPROVE: &str = "approve";
pub const RESPONSE_APPROVE_ALWAYS: &str = "approve_always";
pub const RESPONSE_DENY: &str = "deny";
pub const RESPONSE_DELIVER: &str = "deliver";

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct DeliverResponse {
    #[serde(default)]
    pub typed: i64,
    #[serde(default)]
    pub held: i64,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub status: String,
}

// ---------------------------------------------------------------------------
// Logs (`OP_LOGS`)
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct LogsRequest {
    #[serde(default, deserialize_with = "null_default")]
    pub agent: String,
    #[serde(default)]
    pub lines: i64,
    #[serde(default, skip_serializing_if = "is_false")]
    pub full: bool,
    #[serde(default, skip_serializing_if = "is_false")]
    pub json: bool,
    #[serde(default, skip_serializing_if = "is_false")]
    pub terminal: bool,
    /// `--talk`: only prompts, replies and one-line tool calls.
    #[serde(default, skip_serializing_if = "is_false")]
    pub talk: bool,
    /// `--grep`: only events containing this, ignoring case.
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub grep: String,
    /// `--start`: print from this event (1-based), 0 for the last lines.
    #[serde(default, skip_serializing_if = "is_zero_i64")]
    pub start: i64,
    /// `--since`, resolved by the caller: only events written at or after
    /// this RFC 3339 time.
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub since: String,
}

impl LogsRequest {
    /// Whether it reads a transcript in parts (talk, grep, start, since),
    /// which a host whose agent predates them doesn't read.
    pub fn parts(&self) -> bool {
        self.talk || !self.grep.is_empty() || self.start > 0 || !self.since.is_empty()
    }
}

pub const MAX_LOGS_REPLY: usize = 512 << 10;

/// Bounds one `OP_TRANSCRIPT` reply in encoded JSON bytes (matches [`MAX_LOGS_REPLY`]).
pub const MAX_TRANSCRIPT_REPLY: usize = 512 << 10;

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct LogsResponse {
    #[serde(default, deserialize_with = "null_default")]
    pub output: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub hint: String,
    #[serde(default, skip_serializing_if = "is_zero_i64")]
    pub truncated: i64,
    /// The serving host redacted what it read (secrets replaced in place, pasted blocks
    /// labelled as data). A host whose agent predates that sends none, and its output is
    /// unredacted.
    #[serde(default, skip_serializing_if = "is_false")]
    pub scrubbed: bool,
    /// The serving host read the request's talk, grep, start and since. A
    /// host whose agent predates them sends none, and printed its last lines
    /// as if they weren't asked for.
    #[serde(default, skip_serializing_if = "is_false")]
    pub parts: bool,
    /// Read in parts and cut to fit: the first and last event numbers (`#N`)
    /// the output holds; 0 when it wasn't cut or holds no numbered event.
    #[serde(default, skip_serializing_if = "is_zero_i64")]
    pub first: i64,
    #[serde(default, skip_serializing_if = "is_zero_i64")]
    pub last: i64,
}

// ---------------------------------------------------------------------------
// Resume (`OP_RESUME`)
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResumeRequest {
    #[serde(default, deserialize_with = "null_default")]
    pub agent: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub resumed_by: String,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResumeResponse {
    #[serde(default, deserialize_with = "null_default")]
    pub name: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub namespace: String,
    #[serde(default, deserialize_with = "null_default")]
    pub session: String,
    #[serde(default, deserialize_with = "null_default")]
    pub backend: String,
    #[serde(default, deserialize_with = "null_default")]
    pub session_id: String,
    #[serde(default, deserialize_with = "null_default")]
    pub cwd: String,
    #[serde(default, skip_serializing_if = "is_zero_i64")]
    pub held: i64,
    #[serde(default, deserialize_with = "null_default")]
    pub status: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub end_reason: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub detail: String,
}

// ---------------------------------------------------------------------------
// Revive (`OP_REVIVE`)
// ---------------------------------------------------------------------------

/// Request sent to `OP_REVIVE` (`agent revive NAME@HOST`).
/// Intentionally omits `skip_permissions` and `trust_workspace` so remote
/// callers cannot elevate permissions beyond the agent's saved `_launch_spec`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReviveRequest {
    #[serde(default, deserialize_with = "null_default")]
    pub agent: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub handoff: String,
    #[serde(default, skip_serializing_if = "is_false")]
    pub no_brief: bool,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub revived_by: String,
}

/// Reply from `OP_REVIVE`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReviveResponse {
    #[serde(default, deserialize_with = "null_default")]
    pub name: String,
    /// `"resumed"` or `"took_over"`.
    #[serde(default, deserialize_with = "null_default")]
    pub action: String,
    #[serde(default, deserialize_with = "null_default")]
    pub session: String,
    #[serde(default, deserialize_with = "null_default")]
    pub backend: String,
    #[serde(default, deserialize_with = "null_default")]
    pub session_id: String,
    #[serde(default, deserialize_with = "null_default")]
    pub cwd: String,
    #[serde(default, skip_serializing_if = "is_zero_i64")]
    pub held: i64,
    #[serde(default, deserialize_with = "null_default")]
    pub status: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub detail: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub handoff_path: String,
    #[serde(default, skip_serializing_if = "is_false")]
    pub brief_sent: bool,
}

// ---------------------------------------------------------------------------
// Cleanup (`OP_CLEANUP`)
// ---------------------------------------------------------------------------

/// Asks a host to clean up one of its agents (`agent cleanup NAME@HOST`).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct CleanupRequest {
    #[serde(default, deserialize_with = "null_default")]
    pub agent: String,
    /// Who asks, `name@host` (empty for a person); the serving host puts in
    /// the host the call came from.
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub cleaned_by: String,
}

/// What the host's cleanup did: the lines `agent cleanup` printed there
/// ("cleaned up", "refused" or "failed", and notes), and whether it cleaned
/// the agent up in full.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct CleanupResponse {
    #[serde(default, deserialize_with = "null_default")]
    pub output: String,
    #[serde(default)]
    pub cleaned: bool,
}

// ---------------------------------------------------------------------------
// Friction (`OP_FRICTION`)
// ---------------------------------------------------------------------------

pub const FRICTION_GET: &str = "get";
pub const FRICTION_LINK: &str = "link";
pub const FRICTION_UNLINK: &str = "unlink";
pub const FRICTION_RESOLVE: &str = "resolve";
/// Lists the serving host's entries (`agent friction list --host`): `status`
/// is a comma-separated filter (empty: open and accepted; "all": every
/// status), with `kind` and `filed_by`. Hosts older than this action answer
/// "unknown friction action".
pub const FRICTION_LIST: &str = "list";

/// The words a friction list's `status` may hold, comma-separated.
pub const FRICTION_LIST_STATUSES: &[&str] = &[
    "open",
    "accepted",
    "resolved",
    "wontfix",
    "duplicate",
    "all",
];

/// The most entries one friction list answer carries; `more` counts the rest.
pub const MAX_FRICTION_LIST: usize = 500;

pub const FRICTION_ACTIONS: &[&str] = &[
    FRICTION_GET,
    FRICTION_LIST,
    FRICTION_LINK,
    FRICTION_UNLINK,
    FRICTION_RESOLVE,
];

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct FrictionRequest {
    #[serde(default, deserialize_with = "null_default")]
    pub action: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "Vec::is_empty"
    )]
    pub ids: Vec<i64>,
    #[serde(default, skip_serializing_if = "is_zero_i64")]
    pub id: i64,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub uid: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub from: Option<FrictionEntry>,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub by: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub note: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub status: String,
    /// A list's kind filter.
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub kind: String,
    /// A list's filer filter (an agent name, or "user").
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub filed_by: String,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct FrictionRef {
    #[serde(default, deserialize_with = "null_default")]
    pub host: String,
    #[serde(default)]
    pub id: i64,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub uid: String,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct FrictionEntry {
    #[serde(default, deserialize_with = "null_default")]
    pub host: String,
    #[serde(default)]
    pub id: i64,
    #[serde(default, deserialize_with = "null_default")]
    pub uid: String,
    #[serde(default, deserialize_with = "null_default")]
    pub status: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub kind: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub summary: String,
    #[serde(default)]
    pub votes: i64,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub resolved_by: String,
    #[serde(default, skip_serializing_if = "Time::is_zero")]
    pub resolved_at: Time,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub resolution: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub requested: Option<FrictionRef>,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "Vec::is_empty"
    )]
    pub links: Vec<FrictionRef>,
    /// Who filed it (an agent name, or "user"); empty from older hosts.
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub filed_by: String,
    /// When it was filed; zero from older hosts.
    #[serde(default, skip_serializing_if = "Time::is_zero")]
    pub created_at: Time,
    /// Optional store-relative practice file cited by this friction entry.
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub practice_path: String,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct FrictionResponse {
    #[serde(default, deserialize_with = "null_default")]
    pub entries: Vec<FrictionEntry>,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "Vec::is_empty"
    )]
    pub missing: Vec<i64>,
    #[serde(default, skip_serializing_if = "is_false")]
    pub resolved: bool,
    /// A list's entries past MAX_FRICTION_LIST, left out.
    #[serde(default, skip_serializing_if = "is_zero_i64")]
    pub more: i64,
}

// ---------------------------------------------------------------------------
// Stage (`OP_STAGE`)
// ---------------------------------------------------------------------------

pub const STAGE_STAGE: &str = "stage";
pub const STAGE_LIST: &str = "list";
pub const STAGE_CLOSE: &str = "close";

pub const STAGE_ACTIONS: &[&str] = &[STAGE_STAGE, STAGE_LIST, STAGE_CLOSE];

pub const STAGE_NO_DISPLAY: &str = "no_display";
pub const STAGE_AMBIGUOUS_DISPLAY: &str = "ambiguous_display";
pub const STAGE_DISALLOWED_NS: &str = "disallowed_ns";
pub const STAGE_NOT_STAGED: &str = "not_staged";
pub const STAGE_NO_TERMINAL: &str = "no_terminal";
pub const STAGE_BUSY: &str = "busy";
pub const STAGE_INPUT_FULL: &str = "input_full";
pub const STAGE_UNANSWERED: &str = "unanswered";
pub const STAGE_ERROR: &str = "error";

/// Request payload for [`OP_STAGE`] (`rmux/<host>/rpc/stage/<caller>`).
///
/// `from` carries the bus sender (`name@host`); any caller-supplied `by` is
/// omitted from the wire type so serde ignores it.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct StageRequest {
    #[serde(default, deserialize_with = "null_default")]
    pub action: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub ns: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub id: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub text: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub cwd: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub from: String,
}

/// One display (or agent) namespace reported by [`StageResponse`].
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct StageDisplay {
    #[serde(default, deserialize_with = "null_default")]
    pub ns: String,
    #[serde(default, deserialize_with = "null_default")]
    pub kind: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub viewer: String,
    #[serde(default)]
    pub running: bool,
    #[serde(default)]
    pub active: bool,
    #[serde(default)]
    pub terminals: i64,
    #[serde(default)]
    pub staged: i64,
}

/// One live staged terminal reported by `agent stage --list`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct StagedTerminalInfo {
    #[serde(default, deserialize_with = "null_default")]
    pub ns: String,
    #[serde(default, deserialize_with = "null_default")]
    pub id: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub cwd: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub title: String,
    #[serde(default, skip_serializing_if = "is_zero_i64")]
    pub created_at: i64,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub by: String,
}

/// Details of the terminal staged or closed in [`StageResponse`].
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct StagedInfo {
    #[serde(default, deserialize_with = "null_default")]
    pub ns: String,
    #[serde(default, deserialize_with = "null_default")]
    pub id: String,
    #[serde(default, skip_serializing_if = "is_false")]
    pub created: bool,
    #[serde(default, skip_serializing_if = "is_false")]
    pub replaced: bool,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub kind: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub viewer: String,
    #[serde(default, skip_serializing_if = "is_false")]
    pub active: bool,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub cwd: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub cwd_mismatch: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub screen: String,
}

/// Reply payload for [`OP_STAGE`] and `agent stage --json`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct StageResponse {
    #[serde(default, deserialize_with = "null_default")]
    pub host: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub active_ns: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "Vec::is_empty"
    )]
    pub displays: Vec<StageDisplay>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub staged: Option<StagedInfo>,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "Vec::is_empty"
    )]
    pub terminals: Vec<StagedTerminalInfo>,
    #[serde(default, skip_serializing_if = "is_false")]
    pub closed: bool,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub reason: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub error: String,
}
