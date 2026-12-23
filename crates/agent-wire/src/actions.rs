//! Wire request and response payloads for bus RPC actions (`respond`, `logs`,
//! `resume`, `revive`, `cleanup`, `stage`).
//!
//! Shared between `agent-bus` (which re-exports every type and constant here),
//! `agent-manager-core`, and display clients such as the wall without pulling
//! in Zenoh or I/O dependencies.

use serde::{Deserialize, Serialize};

use crate::serde_helpers::{is_false, is_zero_i64, is_zero_u64, null_default};
use crate::validate::WireError;

// Canonical bus RPC op names shared between wire types, `agent-bus`, and
// `agent-manager-core`.
pub const OP_SEND: &str = "send";
pub const OP_RESPOND: &str = "respond";
pub const OP_LOGS: &str = "logs";
pub const OP_RESUME: &str = "resume";
pub const OP_FLEET: &str = "fleet";
/// The manager's view of a host (`OP_MANAGE` / `control.sock` `view`): read-only.
pub const OP_MANAGE: &str = "manage";
/// Opening a terminal with a command typed in, or run (`agent stage`).
pub const OP_STAGE: &str = "stage";
/// Fleet task and report store (`docs/TASKS.md`): served only by hosts with
/// the task store role enabled (which also advertise `rmux/<host>/serves/tasks`).
pub const OP_TASKS: &str = "tasks";
/// Cleaning up an agent (`agent cleanup NAME@HOST`): the host runs its own
/// cleanup for that name, with its own refusals. It stops a session.
pub const OP_CLEANUP: &str = "cleanup";
/// Reviving an ended agent (`OP_REVIVE`, used by `agent restart` and displays):
/// continues its last session (or takes over a CLI already running in its pane)
/// and re-briefs it from its handoff doc.
pub const OP_REVIVE: &str = "revive";
/// Bounded, serving-host-scrubbed windowed transcript reads for a store-registered agent.
pub const OP_TRANSCRIPT: &str = "transcript";
/// Bounded regular-file read on a bus host (`ReadFileRequest` -> `ReadFileResponse`).
pub const OP_READ_FILE: &str = "read_file";

// ---------------------------------------------------------------------------
// Send (`OP_SEND`)
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct SendRequest {
    #[serde(default, deserialize_with = "null_default")]
    pub agent: String,
    #[serde(default, deserialize_with = "null_default")]
    pub message: String,
    #[serde(default, skip_serializing_if = "is_false")]
    pub now: bool,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub from: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub urgency: String,
    #[serde(default, skip_serializing_if = "is_false")]
    pub replace: bool,
    #[serde(default, skip_serializing_if = "is_zero_i64")]
    pub supersede: i64,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub topic: String,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct SendResponse {
    #[serde(default, deserialize_with = "null_default")]
    pub status: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub detail: String,
    #[serde(default, skip_serializing_if = "is_false")]
    pub held: bool,
    #[serde(default, skip_serializing_if = "is_zero_i64")]
    pub held_count: i64,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub held_until: String,
    #[serde(default, skip_serializing_if = "is_zero_i64")]
    pub typed: i64,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub input_blocked: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub unchecked: String,
    #[serde(default, skip_serializing_if = "is_zero_i64")]
    pub message_id: i64,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "Vec::is_empty"
    )]
    pub superseded_ids: Vec<i64>,
    #[serde(default, skip_serializing_if = "is_zero_i64")]
    pub already_delivered_id: i64,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub already_delivered_via: String,
    #[serde(default, skip_serializing_if = "is_false")]
    pub interrupted: bool,
}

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
    /// The `status_at` of the prompt the sender saw (`AgentRow.status_at`):
    /// refused, with nothing sent, when the agent now shows another prompt.
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub expect_prompt: String,
    /// Freeform reply text (`RESPONSE_TEXT`), or fallback literal text when
    /// `y`/`yes`/`n`/`no` answers a question prompt instead of a permission menu.
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub text: String,
}

pub const RESPONSE_APPROVE: &str = "approve";
pub const RESPONSE_APPROVE_ALWAYS: &str = "approve_always";
pub const RESPONSE_DENY: &str = "deny";
pub const RESPONSE_DELIVER: &str = "deliver";
pub const RESPONSE_TEXT: &str = "text";

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct RespondResponse {
    /// True when the owning host typed a literal text reply (question prompt or
    /// `RESPONSE_TEXT`), false when it pressed a permission/trust/dialog key.
    #[serde(default, skip_serializing_if = "is_false")]
    pub as_text: bool,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub tool: String,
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
    pub backend: String,
    #[serde(default, skip_serializing_if = "is_false")]
    pub is_trust_or_dialog: bool,
}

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
    /// Whether it reads a transcript in parts (talk, grep, start, since).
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
    /// labelled as data).
    #[serde(default, skip_serializing_if = "is_false")]
    pub scrubbed: bool,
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

/// Request sent to `OP_REVIVE`.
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
// Stage (`OP_STAGE`)
// ---------------------------------------------------------------------------

pub const STAGE_STAGE: &str = "stage";
pub const STAGE_LIST: &str = "list";
pub const STAGE_CLOSE: &str = "close";

pub const STAGE_ACTIONS: &[&str] = &[STAGE_STAGE, STAGE_LIST, STAGE_CLOSE];

pub const STAGE_NOT_STAGED: &str = "not_staged";
pub const STAGE_NO_TERMINAL: &str = "no_terminal";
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
    /// Run the text now instead of typing it for a person (`agent stage --run`).
    #[serde(default, skip_serializing_if = "is_false")]
    pub run: bool,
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
    /// The terminal started by running the command (`run`).
    #[serde(default)]
    pub ran: bool,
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
    pub screen: String,
}

/// Reply payload for [`OP_STAGE`] and `agent stage --json`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct StageResponse {
    #[serde(default, deserialize_with = "null_default")]
    pub host: String,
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

// ---------------------------------------------------------------------------
// Bounded regular-file read (`OP_READ_FILE`)
// ---------------------------------------------------------------------------

/// Default soft byte cap for [`OP_READ_FILE`] when `ReadFileRequest::max_bytes`
/// is `0` (2 MiB).
pub const DEFAULT_READ_FILE_BYTES: u64 = 2 << 20;

/// Hard byte ceiling for [`OP_READ_FILE`] (8 MiB; ~10.67 MiB base64-encoded,
/// well below Zenoh and `control.sock`'s 16 MiB frame limit).
pub const MAX_READ_FILE_BYTES: u64 = 8 << 20;

/// Maximum byte length of [`ReadFileRequest::path`].
pub const MAX_READ_FILE_PATH_BYTES: usize = 4096;

/// Request payload for [`OP_READ_FILE`]: reads a bounded regular file from the
/// serving host.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReadFileRequest {
    /// Absolute path (`/...`) or tilde path (`~/...`) on the serving host.
    #[serde(default, deserialize_with = "null_default")]
    pub path: String,
    /// Soft byte cap for this read. `0` selects [`DEFAULT_READ_FILE_BYTES`]
    /// (2 MiB); values above [`MAX_READ_FILE_BYTES`] (8 MiB) are clamped.
    #[serde(default, skip_serializing_if = "is_zero_u64")]
    pub max_bytes: u64,
}

/// Reply payload for [`OP_READ_FILE`].
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReadFileResponse {
    /// Resolved absolute path read on the serving host (after `~` expansion).
    #[serde(default, deserialize_with = "null_default")]
    pub path: String,
    /// File size on disk in bytes at read time. For 0-`st_size` pseudo-files
    /// (such as `/proc/*`) that exceed `max_bytes`, this is a lower bound
    /// (`max_bytes + 1`).
    #[serde(default)]
    pub size: u64,
    /// Effective byte cap applied for this request.
    #[serde(default)]
    pub max_bytes: u64,
    /// Serving host's hard wire ceiling ([`MAX_READ_FILE_BYTES`]). When
    /// `too_large` is true and `size <= ceiling_bytes`, callers may offer an
    /// explicit confirmation and retry with `max_bytes: size`.
    #[serde(default)]
    pub ceiling_bytes: u64,
    /// True when the file exceeds `max_bytes`; `content_base64` is empty.
    #[serde(default, skip_serializing_if = "is_false")]
    pub too_large: bool,
    /// Exact file bytes encoded with standard base64 so bus JSON sanitization
    /// preserves every byte losslessly.
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub content_base64: String,
}

impl ReadFileResponse {
    /// Encodes raw file bytes for transport.
    pub fn encode_content(bytes: &[u8]) -> String {
        crate::base64::encode(bytes)
    }

    /// Decodes `content_base64`, failing fast when `too_large` is set and
    /// enforcing [`MAX_READ_FILE_BYTES`] before and after decoding.
    pub fn decode_content(&self) -> Result<Vec<u8>, WireError> {
        if self.too_large {
            return Err(WireError(format!(
                "read_file response is too_large ({} bytes > {} byte cap); no content",
                self.size, self.max_bytes
            )));
        }
        crate::base64::decode_bounded(&self.content_base64, MAX_READ_FILE_BYTES as usize).map_err(
            |e| match e {
                crate::base64::BoundedDecodeError::TooLarge => WireError(format!(
                    "read_file payload exceeds maximum size of {} bytes",
                    MAX_READ_FILE_BYTES
                )),
                crate::base64::BoundedDecodeError::InvalidBase64(reason) => {
                    WireError(format!("read_file content is not valid base64: {reason}"))
                }
            },
        )
    }
}
