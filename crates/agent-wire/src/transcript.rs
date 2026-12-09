//! Wire types for bounded, serving-host-scrubbed transcript reads (`OP_TRANSCRIPT`).
//!
//! By design, [`TranscriptSession`] omits host filesystem paths (`path`,
//! `workgroup.store`, and `cwd`) so no raw host path crosses the wire.

use serde::{Deserialize, Serialize};

use crate::serde_helpers::{
    default_neg_one, is_false, is_neg_one, is_zero_usize, lenient_time, null_default, null_neg_one,
};
use crate::time::Time;

/// Sentinel byte offset meaning "from the beginning" (`from`) or "to the end" (`until`).
pub const TRANSCRIPT_OFFSET_NONE: i64 = -1;

/// Reason carried on a marker record emitted in place of a single transcript
/// event (or single source line) whose serialized size exceeds one page budget.
pub const TRANSCRIPT_OMITTED_REASON: &str = "omitted: too large for one page";

/// Request payload for `OP_TRANSCRIPT`: reads one bounded, scrubbed page of a
/// store-registered agent's current transcript.
///
/// Both local (`control.sock`) and remote (`OP_TRANSCRIPT`) callers receive
/// the same bounded shape: scrubbing is mandatory on the serving host, model
/// request blobs (`requests: true`) are refused, `tool.result.structured` is
/// dropped, and tool text/JSON payloads (`tool.result.output`, `tool.input`,
/// `tool.detail`, `tool.file.text`, `tool.meta`, and `system.data`) are capped
/// at 8 KiB with a truncation note. Full shapes remain available only through
/// local CLI commands (`agent logs`, `agent transcript`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TranscriptRequest {
    /// Store-registered agent name on the serving host (never a path or raw session ID).
    #[serde(default, deserialize_with = "null_default")]
    pub agent: String,
    /// Resume strictly after the source line starting at this byte offset
    /// (`-1` reads from byte 0). Pass [`TranscriptResponse::next_from`] to page forward.
    #[serde(
        default = "default_neg_one",
        deserialize_with = "null_neg_one",
        skip_serializing_if = "is_neg_one"
    )]
    pub from: i64,
    /// Exclusive upper byte-offset bound (`-1` reads to EOF). Lines starting at
    /// or after `until` are omitted, while later rewinds still mark abandoned
    /// events inside the window.
    #[serde(
        default = "default_neg_one",
        deserialize_with = "null_neg_one",
        skip_serializing_if = "is_neg_one"
    )]
    pub until: i64,
    /// Maximum encoded reply size in bytes (`0` uses the server cap
    /// `MAX_TRANSCRIPT_REPLY`; larger values are clamped to it).
    #[serde(default, skip_serializing_if = "is_zero_usize")]
    pub max_bytes: usize,
    /// Keep only prompts, replies, and one-line tool calls (calls without input;
    /// defaults `results` to `"none"` when `results` is empty).
    #[serde(default, skip_serializing_if = "is_false")]
    pub talk: bool,
    /// Tool result retention: `"whole"`, `"once"`, or `"none"`. Empty defaults
    /// to `"none"` when `talk` is true, else `"whole"`. On `OP_TRANSCRIPT`,
    /// `tool.result.structured` is always dropped; `"whole"` and `"once"` keep
    /// bounded `tool.result.output` (capped at 8 KiB), while `"none"` keeps
    /// only `tool.result.status`.
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub results: String,
    /// Unsupported on `OP_TRANSCRIPT`: setting `requests: true` is refused
    /// with an RPC error (use local `agent transcript --requests` for model
    /// request blobs). Kept on the wire struct for explicit refusal.
    #[serde(default, skip_serializing_if = "is_false")]
    pub requests: bool,
    /// Opaque token returned in a previous [`TranscriptResponse::session_token`].
    /// When non-empty and the agent's current transcript no longer matches
    /// (e.g. `/clear`, respawn, or replaced file), the server returns
    /// `session_changed: true` with the new `session_token` so the caller
    /// restarts cleanly from `from = -1`.
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub session_token: String,
}

impl Default for TranscriptRequest {
    fn default() -> Self {
        Self {
            agent: String::new(),
            from: TRANSCRIPT_OFFSET_NONE,
            until: TRANSCRIPT_OFFSET_NONE,
            max_bytes: 0,
            talk: false,
            results: String::new(),
            requests: false,
            session_token: String::new(),
        }
    }
}

/// Parent session link on a subagent's [`TranscriptSession`].
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TranscriptParentSession {
    #[serde(default, deserialize_with = "null_default")]
    pub session_id: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub tool_id: String,
}

/// Session metadata returned alongside a [`TranscriptResponse`] page.
///
/// Intentionally omits host filesystem paths (`path`, `workgroup.store`, and `cwd`).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TranscriptSession {
    #[serde(default, deserialize_with = "null_default")]
    pub session_id: String,
    #[serde(default, deserialize_with = "null_default")]
    pub harness: String,
    #[serde(default)]
    pub size: i64,
    #[serde(
        default,
        deserialize_with = "lenient_time",
        skip_serializing_if = "Time::is_zero"
    )]
    pub mtime: Time,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub project: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub title: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub agent_name: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub model: String,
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
    pub git_branch: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub status: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub end_reason: String,
    #[serde(
        default,
        deserialize_with = "lenient_time",
        skip_serializing_if = "Time::is_zero"
    )]
    pub status_at: Time,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_session: Option<TranscriptParentSession>,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub continued_in: String,
}

/// Reply payload for `OP_TRANSCRIPT`: one bounded, scrubbed page of events.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TranscriptResponse {
    /// Store-validated agent name on the serving host.
    #[serde(default, deserialize_with = "null_default")]
    pub agent: String,
    /// Path-free session metadata with scrubbed `title` / `agent_name`.
    #[serde(default)]
    pub session: TranscriptSession,
    /// Scrubbed transcript events (`docs/EVENTS.md` Event objects), or compact
    /// omitted markers for single events that alone exceed the page budget.
    #[serde(default, deserialize_with = "null_default")]
    pub events: Vec<serde_json::Value>,
    /// The `from` byte offset applied to this page (`-1` when read from byte 0).
    #[serde(default = "default_neg_one", deserialize_with = "null_neg_one")]
    pub from: i64,
    /// Cursor to pass as `from` on the next page: byte offset of the last
    /// complete non-provisional in-window source line processed by this page
    /// (or `from` when the window contained no lines).
    #[serde(default = "default_neg_one", deserialize_with = "null_neg_one")]
    pub next_from: i64,
    /// Transcript file size in bytes as of this read.
    #[serde(default)]
    pub size: i64,
    /// True if `max_bytes` stopped this page before the end of the requested
    /// `(from, until)` window.
    #[serde(default, skip_serializing_if = "is_false")]
    pub truncated: bool,
    /// True if this page reached the end of the transcript file (`!truncated`
    /// and no lines remain past `until`).
    #[serde(default, skip_serializing_if = "is_false")]
    pub eof: bool,
    /// Always `true`: the serving host redacted secrets and labelled prompt
    /// blocks before serializing the reply.
    #[serde(default, skip_serializing_if = "is_false")]
    pub scrubbed: bool,
    /// Opaque token identifying the underlying transcript file on the serving
    /// host (contains no filesystem path). Pass back in
    /// [`TranscriptRequest::session_token`] on subsequent pages to detect
    /// transcript switches.
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub session_token: String,
    /// True when the caller supplied a `session_token` that no longer matches
    /// the agent's current transcript. `events` is empty, `session_token` holds
    /// the new transcript's token, and the caller should restart from `from = -1`.
    #[serde(default, skip_serializing_if = "is_false")]
    pub session_changed: bool,
}

impl Default for TranscriptResponse {
    fn default() -> Self {
        Self {
            agent: String::new(),
            session: TranscriptSession::default(),
            events: Vec::new(),
            from: TRANSCRIPT_OFFSET_NONE,
            next_from: TRANSCRIPT_OFFSET_NONE,
            size: 0,
            truncated: false,
            eof: false,
            scrubbed: false,
            session_token: String::new(),
            session_changed: false,
        }
    }
}

/// One-line JSON start/resume frame sent by a follower on `stream.sock`
/// `transcript/<agent>` immediately after dial succeeds (may be pipelined
/// right after the `{"op":"dial",...}\n` header line).
///
/// Serves the exact same bounded, serving-host-scrubbed shape as `OP_TRANSCRIPT`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TranscriptStreamStart {
    /// Resume strictly after the source line starting at this byte offset
    /// (`-1` reads from byte 0). When combined with `from_seq >= 0`, resumes
    /// strictly after `(from, from_seq)` within the line starting at `from`.
    #[serde(
        default = "default_neg_one",
        deserialize_with = "null_neg_one",
        skip_serializing_if = "is_neg_one"
    )]
    pub from: i64,
    /// Optional event `seq` within the source line starting at `from` (`-1`,
    /// the default, skips the entire source line at `from`; `>= 0` skips only
    /// events with `e.at < from || (e.at == from && e.seq <= from_seq)` so a
    /// drop mid-line resumes with zero loss and zero duplicates).
    #[serde(
        default = "default_neg_one",
        deserialize_with = "null_neg_one",
        skip_serializing_if = "is_neg_one"
    )]
    pub from_seq: i64,
    /// Opaque HMAC-authenticated cursor token returned by a previous
    /// `OP_TRANSCRIPT` reply or `transcript/<agent>` `"session"` frame.
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub session_token: String,
    /// Keep only prompts, replies, and one-line tool calls (calls without input;
    /// defaults `results` to `"none"` when `results` is empty).
    #[serde(default, skip_serializing_if = "is_false")]
    pub talk: bool,
    /// Tool result retention: `"whole"`, `"once"`, or `"none"`. Empty defaults
    /// to `"none"` when `talk` is true, else `"whole"`. `tool.result.structured`
    /// is always dropped on the served RPC/stream shape.
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub results: String,
    /// Unsupported on `transcript/<agent>`: setting `requests: true` is refused
    /// with a terminal `"error"` frame.
    #[serde(default, skip_serializing_if = "is_false")]
    pub requests: bool,
}

impl Default for TranscriptStreamStart {
    fn default() -> Self {
        Self {
            from: TRANSCRIPT_OFFSET_NONE,
            from_seq: TRANSCRIPT_OFFSET_NONE,
            session_token: String::new(),
            talk: false,
            results: String::new(),
            requests: false,
        }
    }
}

/// `"session"` NDJSON line payload on `stream.sock` `transcript/<agent>`:
/// flat path-free [`TranscriptSession`] fields plus `session_token` and
/// `scrubbed: true`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TranscriptStreamSession {
    #[serde(flatten)]
    pub session: TranscriptSession,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub session_token: String,
    #[serde(default, skip_serializing_if = "is_false")]
    pub scrubbed: bool,
}

/// Terminal `"session_changed"` NDJSON line emitted on `transcript/<agent>`
/// before clean EOF when the transcript switched (`/clear`, respawn) or was
/// replaced/truncated/rewritten in place.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TranscriptStreamSessionChanged {
    #[serde(default)]
    pub session: TranscriptSession,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub session_token: String,
    #[serde(default = "default_neg_one", deserialize_with = "null_neg_one")]
    pub from: i64,
    #[serde(default, skip_serializing_if = "is_false")]
    pub scrubbed: bool,
}

impl Default for TranscriptStreamSessionChanged {
    fn default() -> Self {
        Self {
            session: TranscriptSession::default(),
            session_token: String::new(),
            from: TRANSCRIPT_OFFSET_NONE,
            scrubbed: true,
        }
    }
}

/// Terminal `"end"` NDJSON line emitted on `transcript/<agent>` immediately
/// before clean close (`StreamFrame::Fin`) when the agent ends or is removed,
/// allowing followers to distinguish a clean agent end from a bare EOF caused
/// by a link drop or bus restart.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TranscriptStreamEnd {
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub reason: String,
}

/// Terminal `"error"` NDJSON line emitted on `transcript/<agent>` before close
/// when the start frame is invalid or the transcript becomes unreadable.
/// Never carries raw host filesystem paths.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TranscriptStreamError {
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub code: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub message: String,
}

/// One NDJSON frame sent from the serving host on `stream.sock` `transcript/<agent>`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum TranscriptStreamFrame {
    Session(TranscriptStreamSession),
    Event(serde_json::Map<String, serde_json::Value>),
    SessionChanged(TranscriptStreamSessionChanged),
    End(TranscriptStreamEnd),
    Error(TranscriptStreamError),
}
