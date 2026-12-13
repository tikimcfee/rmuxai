//! Subjects, op names, and wire types shared between hosts (`internal/natsbus/contract.go`).

use std::collections::BTreeMap;
use std::fmt;
use std::sync::LazyLock;

use agent_base::gostd::strconv::quote;
use regex::Regex;
use serde::{Deserialize, Deserializer, Serialize};

pub use agent_wire::actions::*;
pub use agent_wire::tasks::*;
pub use agent_wire::{
    AGENT_CHANGE_REASON_CLEANUP, AGENT_CHANGE_REASON_FAILED_SPAWN, AGENT_CHANGE_REASON_REPLACED,
    AGENT_CHANGE_REMOVED, AGENT_CHANGE_SPAWNED, AgentChangeEvent, CHANGED_AGENTS, CHANGED_DATA,
    CHANGED_DECISIONS, CHANGED_FINDINGS, CHANGED_FLEET, CHANGED_FRICTION, CHANGED_HISTORY,
    CHANGED_JOBS, CHANGED_PRACTICE, CHANGED_RESTART, CHANGED_ROSTER, CHANGED_SESSIONS,
    CHANGED_STATE, CHANGED_STORE, CHANGED_TASKS, CHANGED_USAGE, ChangedEvent, FleetAgent,
    FleetFinding, FleetFriction, FleetHandoff, FleetHost, FleetJob, FleetLongSession, FleetReport,
    FleetRequest, FleetView, FocusEvent, LINE_MESSAGE, MAX_TRANSCRIPT_SESSION_ID,
    MAX_TRANSCRIPT_SESSION_TOKEN, MESSAGE_DELIVERED, MESSAGE_HELD, MESSAGE_LINES_KEPT,
    MESSAGE_PREVIEW_CHARS, MESSAGE_TYPED, MESSAGE_UNSENT, MessageLine, OP_SPAWN, RPCResponse,
    SessionEvent, StatusEvent, TRANSCRIPT_OFFSET_NONE, TRANSCRIPT_OMITTED_REASON,
    TRANSCRIPT_SESSION_SERVICE_PREFIX, TranscriptParentSession, TranscriptRequest,
    TranscriptResponse, TranscriptSession, TranscriptStreamEnd, TranscriptStreamError,
    TranscriptStreamFrame, TranscriptStreamSession, TranscriptStreamSessionChanged,
    TranscriptStreamStart, VIA_BUS, VIA_LOCAL, validate_transcript_session_id,
};

use crate::gotime::Time;

/// Prefixes every v1 subject, so bus permissions can be scoped to it.
pub const SUBJECT_ROOT: &str = "rmux";

// RPC operations a bus serves. Each host's config allowlists which ones
// remote callers may use; OP_KEYS, OP_SPAWN and OP_RESUME are off for remote
// callers by default. Action/fleet op constants (`OP_RESPOND`, `OP_LOGS`,
// `OP_RESUME`, `OP_FRICTION`, `OP_FLEET`, `OP_MANAGE`, `OP_STAGE`, `OP_TASKS`,
// `OP_CLEANUP`, `OP_REVIVE`, `OP_TRANSCRIPT`) live in `agent_wire::actions` and
// are re-exported above.
pub const OP_LIST: &str = "list";
pub const OP_STATUS: &str = "status";
pub const OP_CAPTURE: &str = "capture";
pub const OP_SEND: &str = "send";
pub const OP_KEYS: &str = "keys";
pub const OP_TEMPLATE: &str = "template";
/// A host's roster (`agent roster`): read-only.
pub const OP_ROSTER: &str = "roster";
/// An agent's state (`agent state get|list NAME@HOST`): read-only, values
/// redacted.
pub const OP_STATE: &str = "state";
/// A search of the host's index (`agent index search` on a host with none,
/// or `--host`), or a show, tree or related of one of its ids: read-only.
/// The request and answer are the index's own JSON
/// (`agent_index::remote::{Ask, Answer}`, or `{ViewAsk, ViewAnswer}`, which
/// names its `ask`); a host with no index answers `{"indexed": false}`.
pub const OP_INDEX: &str = "index";
/// Practice over the bus: every host that allows it answers `status`; only
/// hosts with a configured practice store source (which also advertise
/// `rmux/<host>/serves/practice`) serve snapshot sync (`meta`, `bundle`).
pub const OP_PRACTICE: &str = "practice";

/// Liveliness capability suffix (`rmux/<host>/serves/practice-view`) declared
/// by a practice store host that supports `Slice::Practice` on `OP_MANAGE`.
pub const SERVES_PRACTICE_VIEW: &str = "practice-view";
/// Liveliness capability suffix (`rmux/<host>/serves/roster-view`) declared
/// by a host whose bus supports `Slice::Roster` on `OP_MANAGE`.
pub const SERVES_ROSTER_VIEW: &str = "roster-view";
/// Event-driven turn-boundary restart of a running or ended agent
/// (`agent restart`): waits for turn end, optional handoff, graceful exit,
/// optional practice apply, and revive with preserved launch spec.
pub const OP_RESTART: &str = "restart";
/// Generic bidirectional byte streams over the bus (`<bus_dir>/stream.sock`,
/// `rmux/<target>/stream/open/<caller>`). Terminal-agnostic transport gated on
/// `rmux/<host>/serves/stream` and `--remote-ops`.
pub const OP_STREAM: &str = "stream";

/// Bounds an `index` answer: hits are cut to fit, the provenance kept.
pub const MAX_INDEX_REPLY: usize = 512 << 10;

/// Bounds the total decoded file bytes of one practice snapshot bundle over
/// `OP_PRACTICE` (well below Zenoh's 16 MiB message cap).
pub const MAX_PRACTICE_BUNDLE_BYTES: usize = 4 << 20;

/// Lists every RPC op a bus serves to local clients.
pub const ALL_OPS: &[&str] = &[
    OP_LIST,
    OP_STATUS,
    OP_CAPTURE,
    OP_SEND,
    OP_RESPOND,
    OP_KEYS,
    OP_SPAWN,
    OP_FRICTION,
    OP_LOGS,
    OP_RESUME,
    OP_FLEET,
    OP_TEMPLATE,
    OP_MANAGE,
    OP_ROSTER,
    OP_STAGE,
    OP_STATE,
    OP_INDEX,
    OP_TASKS,
    OP_PRACTICE,
    OP_CLEANUP,
    OP_REVIVE,
    OP_RESTART,
    OP_STREAM,
    OP_TRANSCRIPT,
];

/// Ops a bus serves to other hosts unless configured otherwise: every op.
/// `--remote-ops` narrows the list.
pub const DEFAULT_REMOTE_OPS: &[&str] = ALL_OPS;

/// One bus op that earlier builds served and this build no longer accepts.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub struct RetiredOp {
    pub name: &'static str,
    /// Date the op was retired from the bus contract (ISO-8601 `YYYY-MM-DD`),
    /// when recorded.
    #[serde(skip_serializing_if = "str::is_empty")]
    pub retired_at: &'static str,
    /// Replacement op, when another op took over its role.
    #[serde(skip_serializing_if = "str::is_empty")]
    pub replaced_by: &'static str,
}

/// Ops retired from the bus contract (single canonical list used by
/// `agent bus ops`, settings migration, and `--remote-ops` validation).
pub const RETIRED_OPS: &[RetiredOp] = &[
    RetiredOp {
        name: "screen",
        retired_at: "2026-12-09",
        replaced_by: OP_STREAM,
    },
    RetiredOp {
        name: "input",
        retired_at: "2026-12-09",
        replaced_by: OP_STREAM,
    },
];

/// Reports whether `op` is listed in [`RETIRED_OPS`].
pub fn is_retired_op(op: &str) -> bool {
    RETIRED_OPS.iter().any(|r| r.name == op)
}

static BINARY_PATH_PATTERN: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"^/[A-Za-z0-9._+,@%=/-]*$").unwrap());

pub(crate) fn is_valid_name(s: &str) -> bool {
    agent_wire::is_valid_name(s)
}

/// Reports whether `host` can be used as a host name on the bus.
pub fn validate_host(host: &str) -> anyhow::Result<()> {
    agent_wire::validate_host(host).map_err(anyhow::Error::from)
}

/// Reports whether `name` can be used as an agent name on the bus.
pub fn validate_agent(name: &str) -> anyhow::Result<()> {
    agent_wire::validate_agent(name).map_err(anyhow::Error::from)
}

// Subjects are Zenoh key expressions: `/`-separated chunks, `*` matching one chunk and `**`
// any number. Replies travel back on the query's own path, so there are no inboxes.

/// The key `caller` calls `op` on `host` by, `rmux/<host>/rpc/<op>/<caller>`: every link's
/// access-control list lets a host call only with its own name there, so the serving host
/// takes the key's last chunk as the caller's verified host.
pub fn subject_rpc_from(host: &str, op: &str, caller: &str) -> String {
    format!("{SUBJECT_ROOT}/{host}/rpc/{op}/{caller}")
}

/// What `host` serves `op` on for every caller (a queryable): `rmux/<host>/rpc/<op>/*`.
pub fn subject_rpc_any_caller(host: &str, op: &str) -> String {
    subject_rpc_from(host, op, "*")
}

/// The verified caller a call's key names: the host chunk of
/// `rmux/<host>/rpc/<op>/<caller>`. Keys missing the caller chunk, keys with
/// extra chunks, or a caller chunk that isn't a valid host name are refused.
pub fn rpc_caller_of(key: &str) -> anyhow::Result<&str> {
    let mut parts = key.split('/');
    let (Some(SUBJECT_ROOT), Some(_host), Some("rpc"), Some(_op), Some(caller), None) = (
        parts.next(),
        parts.next(),
        parts.next(),
        parts.next(),
        parts.next(),
        parts.next(),
    ) else {
        anyhow::bail!("{} isn't a verified call's key", quote(key));
    };
    validate_host(caller).map_err(|e| anyhow::anyhow!("the caller in {}: {e}", quote(key)))?;
    Ok(caller)
}

/// How a log or a display marks a caller's host that nobody checked
/// (`laptop (host not verified)`), kept for reading and displaying historical
/// store and log entries from earlier releases.
pub const HOST_NOT_VERIFIED: &str = "(host not verified)";

/// Who called an op, as the serving host's bus knows it: handlers read it from their
/// [`crate::Context`] ([`crate::Context::caller`]). Every bus RPC arrives on a
/// verified-caller key (`rmux/<host>/rpc/<op>/<caller>`), so a bus [`Caller`] always
/// carries a verified host.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Caller {
    /// The caller's host, verified: the call's key named it ([`subject_rpc_from`]), and the
    /// access-control lists let a host call only with its own name. A call through the hub is
    /// as verified as the hub, which is trusted as the router.
    pub host: String,
}

impl Caller {
    /// A caller whose host the bus verified.
    pub fn verified(host: impl Into<String>) -> Self {
        Self { host: host.into() }
    }
}

/// A key only local clients of `host` can reach: peer links never carry
/// `rmux/<host>/local/**`.
pub fn subject_local(host: &str, name: &str) -> String {
    format!("{SUBJECT_ROOT}/{host}/local/{name}")
}

/// Where `host` publishes `agent`'s status events.
pub fn subject_status(host: &str, agent: &str) -> String {
    format!("{SUBJECT_ROOT}/{host}/agent/{agent}/status")
}

/// Matches every status event on `host` (`"*"` for all hosts).
pub fn subject_all_status(host: &str) -> String {
    format!("{SUBJECT_ROOT}/{host}/agent/*/status")
}

/// Where `host` publishes focus events (`"*"` for all hosts).
pub fn subject_focus(host: &str) -> String {
    format!("{SUBJECT_ROOT}/{host}/focus")
}

/// Matches focus events across every host (`rmux/*/focus`).
pub fn subject_all_focus() -> String {
    subject_focus("*")
}

/// Where `host` publishes the focus of display client `client` (a wall,
/// say), and where its bus answers a query for that client's current record
/// (`"*"` for every client, or every host). Separate from [`subject_focus`]:
/// `rmux/<host>/focus` matches none of these keys, nor they it.
pub fn subject_client_focus(host: &str, client: &str) -> String {
    format!("{SUBJECT_ROOT}/{host}/focus/{client}")
}

/// Where `host` publishes a line for each message one of its agents received, as `agent
/// export` records it (`"*"` for every host). Only `host` may publish there.
pub fn subject_message(host: &str) -> String {
    format!("{SUBJECT_ROOT}/{host}/message")
}

/// Where `host` publishes an agent's lifecycle changes ([`AgentChangeEvent`]: spawned,
/// removed), `"*"` for every agent (or host): a leaf beside [`subject_status`]'s, so a
/// subscriber to one gets none of the other.
pub fn subject_lifecycle(host: &str, agent: &str) -> String {
    format!("{SUBJECT_ROOT}/{host}/agent/{agent}/lifecycle")
}

/// Where `host` publishes a Claude session's reports ([`SessionEvent`]), `"*"` for every
/// host.
pub fn subject_session(host: &str) -> String {
    format!("{SUBJECT_ROOT}/{host}/session")
}

/// Where `host` publishes that a part of its store changed ([`ChangedEvent`]), `"*"` for
/// every host.
pub fn subject_changed(host: &str) -> String {
    format!("{SUBJECT_ROOT}/{host}/changed")
}

/// The liveliness token `host`'s `agent bus run` holds for as long as it runs, `"*"` for
/// every host. A token, not a put: Zenoh drops it when the process or its link goes.
pub fn subject_alive(host: &str) -> String {
    format!("{SUBJECT_ROOT}/{host}/alive")
}

/// The liveliness token by which `host` advertises that it serves `what` (an op, say), `"*"`
/// for every host or every `what`. Only `host` may hold its own, as with
/// [`subject_alive`]; anyone may follow them.
pub fn subject_serves(host: &str, what: &str) -> String {
    format!("{SUBJECT_ROOT}/{host}/serves/{what}")
}

/// Direction chunk for caller-to-target stream frames (`rmux/<target>/s/<caller>/<id>/c2s`).
pub const STREAM_DIR_C2S: &str = "c2s";
/// Direction chunk for target-to-caller stream frames (`rmux/<target>/s/<caller>/<id>/s2c`).
pub const STREAM_DIR_S2C: &str = "s2c";

/// Largest payload bytes carried in one stream `DATA` frame (32 KiB, so a single
/// frame fits inside a Zenoh 64 KiB transport batch).
pub const STREAM_CHUNK_MAX: usize = 32 * 1024;
/// Credit window per direction (256 KiB, 8 max-size chunks in flight).
pub const STREAM_WINDOW: u32 = 256 * 1024;
/// Bytes written locally before replenishing credit with a cumulative `WIN`
/// frame (quarter window = 64 KiB). `WIN` is cumulative: duplicates and stale
/// values are harmless, and a lost `WIN` is recovered by any later `WIN`. At
/// the default window, one or two consecutive losses always recover. Delivery
/// relies on Zenoh reliable/Block, where a loss implies transport teardown,
/// which closes the stream.
pub const STREAM_WIN_THRESHOLD: u32 = STREAM_WINDOW / 4;
/// Maximum simultaneous incoming streams served by one host.
pub const MAX_STREAMS_PER_HOST: usize = 64;
/// Maximum simultaneous incoming streams a single peer caller may hold on one target host.
pub const MAX_STREAMS_PER_CALLER: usize = 16;

/// Error codes returned on `stream.sock` dial replies and remote `stream/open` replies.
pub const STREAM_ERR_NO_HOST: &str = "no_host";
pub const STREAM_ERR_HOST_OFFLINE: &str = "host_offline";
pub const STREAM_ERR_NOT_READY: &str = "not_ready";
pub const STREAM_ERR_LOCAL: &str = "local";
pub const STREAM_ERR_REFUSED: &str = "refused";
pub const STREAM_ERR_NOT_FOUND: &str = "not_found";
pub const STREAM_ERR_TOO_MANY: &str = "too_many";
pub const STREAM_ERR_BUS_DOWN: &str = "bus_down";
pub const STREAM_ERR_TIMEOUT: &str = "timeout";
pub const STREAM_ERR_BAD_REQUEST: &str = "bad_request";

/// The query key `caller` uses to open a generic byte stream on `target`:
/// `rmux/<target>/stream/open/<caller>`. The ACL binds `<caller>` to the link's
/// verified peer identity.
pub fn subject_stream_open(target: &str, caller: &str) -> String {
    format!("{SUBJECT_ROOT}/{target}/stream/open/{caller}")
}

/// What `target` declares its stream-open queryable on: `rmux/<target>/stream/open/*`.
pub fn subject_stream_open_any_caller(target: &str) -> String {
    subject_stream_open(target, "*")
}

/// Extracts and validates the verified caller host from a stream-open query key
/// `rmux/<target>/stream/open/<caller>`. Never accepts a keyless/unverified form.
pub fn stream_open_caller_of(key: &str) -> anyhow::Result<&str> {
    let mut parts = key.split('/');
    let (Some(SUBJECT_ROOT), Some(target), Some("stream"), Some("open"), Some(caller), None) = (
        parts.next(),
        parts.next(),
        parts.next(),
        parts.next(),
        parts.next(),
        parts.next(),
    ) else {
        anyhow::bail!("{} is not a stream open key", quote(key));
    };
    validate_host(target).map_err(|e| anyhow::anyhow!("the target in {}: {e}", quote(key)))?;
    validate_host(caller).map_err(|e| anyhow::anyhow!("the caller in {}: {e}", quote(key)))?;
    Ok(caller)
}

/// Per-stream liveliness token held by `caller` for stream `id`:
/// `rmux/<caller>/stream/<id>` (`"*"` for wildcard subscriptions).
pub fn subject_stream_token(caller: &str, id: &str) -> String {
    format!("{SUBJECT_ROOT}/{caller}/stream/{id}")
}

/// Validates a stream `<id>` chunk (`1..=64` ASCII letters, digits, `-`, `_`).
pub fn validate_stream_id(id: &str) -> anyhow::Result<()> {
    let ok = !id.is_empty()
        && id.len() <= 64
        && id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_');
    if !ok {
        anyhow::bail!(
            "invalid stream id {}: must be 1 to 64 bytes of [A-Za-z0-9_-]",
            quote(id)
        );
    }
    Ok(())
}

/// Splits a stream liveliness key `rmux/<caller>/stream/<id>` into `(caller, id)`,
/// or `None` if `key` doesn't match that shape with a valid host and stream id.
pub fn stream_token_parts(key: &str) -> Option<(&str, &str)> {
    let mut parts = key.split('/');
    let (Some(SUBJECT_ROOT), Some(caller), Some("stream"), Some(id), None) = (
        parts.next(),
        parts.next(),
        parts.next(),
        parts.next(),
        parts.next(),
    ) else {
        return None;
    };
    (is_valid_name(caller) && validate_stream_id(id).is_ok()).then_some((caller, id))
}

/// Data/control pub-sub key for one direction (`c2s` or `s2c`) of a stream:
/// `rmux/<target>/s/<caller>/<id>/<dir>`.
pub fn subject_stream_data(target: &str, caller: &str, id: &str, dir: &str) -> String {
    format!("{SUBJECT_ROOT}/{target}/s/{caller}/{id}/{dir}")
}

/// Validates a generic stream service name (`1..=128` printable non-whitespace ASCII bytes).
/// Specific service allowlists (such as `"termd/<ns>"`) apply stricter rules on top.
pub fn validate_stream_service(service: &str) -> anyhow::Result<()> {
    let ok = !service.is_empty()
        && service.len() <= 128
        && service.bytes().all(|b| b.is_ascii_graphic());
    if !ok {
        anyhow::bail!(
            "invalid stream service {}: must be 1 to 128 printable non-whitespace ASCII bytes",
            quote(service)
        );
    }
    Ok(())
}

/// The host a host-level key names (`rmux/<host>/<what>`: session, changed, alive), or
/// `""` when `key` isn't one of `what`.
pub fn host_of_key<'a>(key: &'a str, what: &str) -> &'a str {
    key.strip_prefix(SUBJECT_ROOT)
        .and_then(|r| r.strip_prefix('/'))
        .and_then(|r| r.strip_suffix(what))
        .and_then(|r| r.strip_suffix('/'))
        .filter(|h| is_valid_name(h))
        .unwrap_or("")
}

/// Addresses an agent, optionally on another host (`""` = local host).
#[derive(Debug, Clone, Default, PartialEq, Eq, Hash)]
pub struct AgentRef {
    pub name: String,
    pub host: String,
}

impl AgentRef {
    pub fn new(name: impl Into<String>, host: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            host: host.into(),
        }
    }

    pub fn local(name: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            host: String::new(),
        }
    }
}

/// Parses `"name"` or `"name@host"`.
pub fn parse_agent_ref(s: &str) -> anyhow::Result<AgentRef> {
    let (name, host) = match s.split_once('@') {
        Some((n, h)) => {
            validate_host(h)?;
            (n, h)
        }
        None => (s, ""),
    };
    validate_agent(name)?;
    Ok(AgentRef {
        name: name.to_string(),
        host: host.to_string(),
    })
}

impl fmt::Display for AgentRef {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.host.is_empty() {
            f.write_str(&self.name)
        } else {
            write!(f, "{}@{}", self.name, self.host)
        }
    }
}

/// Reports whether `path`, from another host's `list` reply, is safe to run
/// there: an absolute path of plain characters.
pub fn validate_agent_binary(path: &str) -> anyhow::Result<()> {
    if !BINARY_PATH_PATTERN.is_match(path) {
        anyhow::bail!(
            "its agent binary's path {} isn't an absolute path of letters, digits and ._+,@%=/-",
            quote(path)
        );
    }
    Ok(())
}

pub(crate) fn is_false(b: &bool) -> bool {
    !*b
}

pub(crate) fn is_zero_i64(n: &i64) -> bool {
    *n == 0
}

pub(crate) fn is_zero_u32(n: &u32) -> bool {
    *n == 0
}

pub(crate) fn is_zero_u64(n: &u64) -> bool {
    *n == 0
}

pub(crate) fn null_default<'de, D, T>(d: D) -> Result<T, D::Error>
where
    D: Deserializer<'de>,
    T: Default + Deserialize<'de>,
{
    Ok(Option::<T>::deserialize(d)?.unwrap_or_default())
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ListRequest {
    /// Also send the host's newest message lines ([`ListResponse::messages`]).
    /// A host that predates them ignores it and sends none.
    #[serde(default, skip_serializing_if = "is_false")]
    pub messages: bool,
}

/// Flags this host's `agent attach` accepts when forwarded over ssh
/// ([`ListResponse::attach_flags`]).
pub const ATTACH_FLAGS: &[&str] = &["--no-take", "--watch", "--force"];

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ListResponse {
    #[serde(default, deserialize_with = "null_default")]
    pub agents: Vec<AgentInfo>,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub agent_binary: String,
    /// Flags this host's `agent attach` accepts (e.g. `["--no-take", "--watch",
    /// "--force"]`); empty from a host whose `agent` predates them.
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "Vec::is_empty"
    )]
    pub attach_flags: Vec<String>,
    /// The host's newest message lines ([`MESSAGE_LINES_KEPT`]), oldest
    /// first, when the request asked for them; `None` otherwise, and from a
    /// host that predates them (unknown).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub messages: Option<Vec<MessageLine>>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct AgentInfo {
    #[serde(default, deserialize_with = "null_default")]
    pub name: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub namespace: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub session: String,
    #[serde(default, deserialize_with = "null_default")]
    pub backend: String,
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
    pub spawned_by: String,
    #[serde(default, skip_serializing_if = "is_false")]
    pub adopted: bool,
    #[serde(default)]
    pub created_at: Time,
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
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub detail: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub session_id: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub cwd: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub attached: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resumable: Option<bool>,
    /// Practice revision the agent started on (0 if unset / pre-practice host).
    #[serde(default, skip_serializing_if = "is_zero_u64")]
    pub practice_ver: u64,
    /// True when the host's active practice revision is newer than the agent's.
    #[serde(default, skip_serializing_if = "is_false")]
    pub practice_stale: bool,
    /// Installed CLI version recorded when this agent started.
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub cli_version: String,
    /// True when the installed harness binary on this host differs from `cli_version`.
    #[serde(default, skip_serializing_if = "is_false")]
    pub cli_stale: bool,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct StatusRequest {
    #[serde(default, deserialize_with = "null_default")]
    pub agent: String,
}

/// Mirrors `service.StatusInfo`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct StatusResponse {
    #[serde(default, deserialize_with = "null_default")]
    pub status: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub end_reason: String,
    #[serde(default, deserialize_with = "null_default")]
    pub source: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub event: String,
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
    pub tool: String,
    #[serde(default)]
    pub updated_at: Time,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub tool_input: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub reported_status: String,
    #[serde(default)]
    pub reported_at: Time,
    #[serde(default)]
    pub sent_at: Time,
    #[serde(default)]
    pub turn_at: Time,
    #[serde(default, skip_serializing_if = "is_zero_i64")]
    pub held: i64,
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
    pub effort: String,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct CaptureRequest {
    #[serde(default, deserialize_with = "null_default")]
    pub agent: String,
    #[serde(default)]
    pub lines: i64,
    #[serde(default)]
    pub raw: bool,
    /// Ask for the screen as cells (termd's grid capture). A host that can answers with
    /// `CaptureResponse::grid` and leaves `output` empty; an older one ignores this.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub grid: bool,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct CaptureResponse {
    #[serde(default, deserialize_with = "null_default")]
    pub output: String,
    /// The screen as cells (termd's `CaptureGridReply` JSON), when the request asked for `grid`
    /// and this host's termd has grid capture. Carried as raw JSON (`RawValue`) so `agent-bus`
    /// stays independent of `g3d-wire` and does not materialize a JSON value tree from an
    /// untrusted peer; the asker parses and draws it itself.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub grid: Option<Box<serde_json::value::RawValue>>,
}

impl PartialEq for CaptureResponse {
    fn eq(&self, other: &Self) -> bool {
        self.output == other.output
            && self.grid.as_deref().map(serde_json::value::RawValue::get)
                == other.grid.as_deref().map(serde_json::value::RawValue::get)
    }
}

impl Eq for CaptureResponse {}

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

// `RespondRequest`, `DeliverResponse`, and `RESPONSE_*` live in `agent_wire::actions`
// and are re-exported at the top of this module.

/// Asks a host to type into a managed agent's terminal (`agent`, with `text`
/// and/or a special `key`), or, with `terminal`, into any g3d-termd terminal
/// there by its id (`agent keys --terminal`): `text`, then Enter if `enter`,
/// in namespace `ns` (empty: the namespace that host runs its agents in).
/// A terminal request names no agent and no key; its reply is a
/// [`KeysResponse`]. An agent request's reply is empty.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct KeysRequest {
    #[serde(default, deserialize_with = "null_default")]
    pub agent: String,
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
    pub key: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub terminal: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub ns: String,
    #[serde(default, skip_serializing_if = "is_false")]
    pub enter: bool,
}

/// Typing into a terminal's reply (`agent keys --terminal`, and its `--json`
/// output): `typed`, or why not. `reason` is termd's refusal (`no_terminal`,
/// `input_full`), or, from the CLI only, `unanswered` (no bus answered for the
/// host: down, not linked, or it doesn't serve keys to peers) or `error`
/// (anything else, said in `error`).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct KeysResponse {
    #[serde(default)]
    pub typed: bool,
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

pub const KEYS_NO_TERMINAL: &str = "no_terminal";
pub const KEYS_INPUT_FULL: &str = "input_full";
pub const KEYS_UNANSWERED: &str = "unanswered";
pub const KEYS_ERROR: &str = "error";

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct SpawnRequest {
    #[serde(default, deserialize_with = "null_default")]
    pub agent: String,
    #[serde(default, deserialize_with = "null_default")]
    pub backend: String,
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
    pub task_file: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub task_content: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub spawned_by: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub model: String,
    /// The CLI's --effort; a host that predates it ignores it, and its
    /// SpawnResponse then says none.
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub effort: String,
    /// Fleet task ID to link the spawned agent to (`agent spawn --task-id`);
    /// a host that predates it ignores it, and its SpawnResponse then says none.
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub task_item: String,
}

/// Outcome of registering task artifacts on a remote `spawn --task-id`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SpawnTaskStatus {
    /// No `--task-id` was requested, or the serving host predates this field.
    #[default]
    None,
    /// Task artifacts were registered on the task store.
    Registered,
    /// No task store was reachable from the serving host; spawn still succeeded.
    StoreUnreachable,
    /// Registering task artifacts failed; see `SpawnResponse.task_error`.
    Error,
}

impl SpawnTaskStatus {
    pub fn is_none(&self) -> bool {
        matches!(self, SpawnTaskStatus::None)
    }
}

/// Validates a fleet task item ID (`<host>-t<n>`, parsed from the rightmost
/// `-t` so hyphenated hostnames work), refusing control characters, leading
/// zeros, and invalid host prefixes.
pub fn validate_task_id(id: &str) -> anyhow::Result<(&str, i64)> {
    agent_wire::validate_task_id(id).map_err(|e| anyhow::anyhow!("{e}"))
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct SpawnResponse {
    #[serde(default, deserialize_with = "null_default")]
    pub name: String,
    #[serde(default, deserialize_with = "null_default")]
    pub session: String,
    #[serde(default, deserialize_with = "null_default")]
    pub backend: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub spawned_by: String,
    #[serde(default, deserialize_with = "null_default")]
    pub cwd: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub task_file: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub model: String,
    /// Where `model` came from on the target host: `"request"` (from
    /// `SpawnRequest.model`), `"config"` (from target host's `spawn.models`),
    /// or `""` (backend default / older peer).
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub model_source: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub effort: String,
    /// Where `effort` came from on the target host: `"request"` (from
    /// `SpawnRequest.effort`), `"config"` (from target host's `spawn.effort`),
    /// or `""` (backend default / older peer).
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub effort_source: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub task_item: String,
    #[serde(default, skip_serializing_if = "SpawnTaskStatus::is_none")]
    pub task_status: SpawnTaskStatus,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "Vec::is_empty"
    )]
    pub task_artifacts: Vec<TaskArtifactKind>,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub task_error: String,
    /// Non-fatal note from task-artifact registration (e.g. a secondary
    /// checkout's current line could not be read, so only `agent`/`checkout`
    /// were registered).
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub task_warning: String,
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
    pub end_reason: String,
}

// `LogsRequest`, `LogsResponse`, `MAX_LOGS_REPLY`, and `MAX_TRANSCRIPT_REPLY` live in
// `agent_wire::actions` and are re-exported at the top of this module.

/// Asks for an agent's state (`agent state get|list NAME@HOST`): one key, or
/// with `key` empty every key.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct StateRequest {
    #[serde(default, deserialize_with = "null_default")]
    pub agent: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub key: String,
}

/// The most a `state` reply carries: values are cut, longest first, to fit.
pub const MAX_STATE_REPLY: usize = 512 << 10;

/// One state entry as the bus serves it, its value redacted.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct StateEntryInfo {
    #[serde(default, deserialize_with = "null_default")]
    pub key: String,
    #[serde(default, deserialize_with = "null_default")]
    pub value: String,
    #[serde(default)]
    pub updated_at: Time,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct StateResponse {
    /// The key asked for (none if it isn't set), or every key, sorted.
    #[serde(default, deserialize_with = "null_default")]
    pub entries: Vec<StateEntryInfo>,
    /// When the key asked for isn't set: the keys that are, so the caller
    /// can say which it may have meant.
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "Vec::is_empty"
    )]
    pub keys: Vec<String>,
    /// The keys whose values had secrets replaced by markers.
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "Vec::is_empty"
    )]
    pub redacted: Vec<String>,
    /// The keys whose values were cut to fit [`MAX_STATE_REPLY`], and how
    /// many bytes were left out in all.
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "Vec::is_empty"
    )]
    pub cut: Vec<String>,
    #[serde(default, skip_serializing_if = "is_zero_i64")]
    pub truncated: i64,
}

// `ResumeRequest`/`ResumeResponse`, `CleanupRequest`/`CleanupResponse`, and
// `FrictionRequest`/`FrictionResponse` (+ `FrictionRef`/`FrictionEntry`/`FRICTION_*`)
// live in `agent_wire::actions` and are re-exported at the top of this module.

// Wire event types (`StatusEvent`, `AgentChangeEvent`, `SessionEvent`,
// `ChangedEvent`, `FocusEvent`, `MessageLine`) and canonical fleet types
// (`FleetRequest`, `FleetView`, `FleetHost`, `FleetAgent`, ...) live in
// `agent-wire` and are re-exported at the top of this module.

pub const TEMPLATE_LIST: &str = "list";
pub const TEMPLATE_START: &str = "start";
pub const TEMPLATE_RESUME: &str = "resume";

pub const TEMPLATE_ACTIONS: &[&str] = &[TEMPLATE_LIST, TEMPLATE_START, TEMPLATE_RESUME];

/// One template entry in `<data dir>/templates.json` and [`TemplateResponse`].
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Template {
    #[serde(default, deserialize_with = "null_default")]
    pub name: String,
    #[serde(default, deserialize_with = "null_default")]
    pub backend: String,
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
    pub effort: String,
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
    pub brief: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub problem: String,
}

/// Request payload for `OP_TEMPLATE` (`rmux/<host>/rpc/template/<caller>`).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TemplateRequest {
    #[serde(default, deserialize_with = "null_default")]
    pub action: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub template: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub from: String,
}

/// Response payload for `OP_TEMPLATE`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TemplateResponse {
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "Vec::is_empty"
    )]
    pub templates: Vec<Template>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent: Option<AgentInfo>,
}

// `StageRequest`, `StageDisplay`, `StagedTerminalInfo`, `StagedInfo`, `StageResponse`,
// and `STAGE_*` live in `agent_wire::actions` and are re-exported at the top of this module.

/// Sentinel error meaning no bus is running on this host.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("no agent bus running on this host (start one with `agent bus start`)")]
pub struct ErrNoBus;

/// Reports whether `err` is, or wraps, [`ErrNoBus`].
pub fn is_no_bus(err: &anyhow::Error) -> bool {
    err.chain().any(|e| e.downcast_ref::<ErrNoBus>().is_some())
}

// Fleet task & decision layer wire types (`TaskRequest`, `TaskAction`,
// `AnswerProof`, `TaskReply`, `TaskDetail`, `DecisionDetail`, ...) live in
// `agent_wire::tasks` and are re-exported at the top of this module.

/// Wire metadata for a published practice snapshot (`OP_PRACTICE`).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct PracticeMeta {
    #[serde(default)]
    pub schema_version: u32,
    #[serde(default, deserialize_with = "null_default")]
    pub store_id: String,
    #[serde(default)]
    pub practice_ver: u64,
    #[serde(default, deserialize_with = "null_default")]
    pub content_sha256: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub git_rev: String,
    #[serde(default, deserialize_with = "null_default")]
    pub published_at: String,
    #[serde(default)]
    pub file_count: usize,
    #[serde(default)]
    pub total_bytes: usize,
}

/// Self-contained immutable practice snapshot bundle carried over `OP_PRACTICE`.
/// File payloads are standard base64-encoded strings keyed by store-relative path.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct PracticeBundle {
    pub meta: PracticeMeta,
    #[serde(default)]
    pub files: std::collections::BTreeMap<String, String>,
}

/// Action requested over `OP_PRACTICE`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "action", rename_all = "snake_case")]
pub enum PracticeAction {
    /// Return metadata for the host's active published snapshot (or `None`).
    Meta,
    /// Return the full content-addressed snapshot bundle (`expected_ver` is an
    /// optional floor; 0 means latest).
    Bundle {
        #[serde(default, skip_serializing_if = "is_zero_u64")]
        expected_ver: u64,
    },
    /// Return the host's practice status (`agent practice status --host`):
    /// active and applied versions, harnesses, repo overlays, stale agents.
    /// Read-only. A host whose `agent` predates it fails to decode the request
    /// and answers with that error.
    Status,
}

/// Request sent to `OP_PRACTICE`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PracticeRequest {
    #[serde(flatten)]
    pub action: PracticeAction,
}

impl PracticeRequest {
    pub fn meta() -> Self {
        Self {
            action: PracticeAction::Meta,
        }
    }

    pub fn bundle(expected_ver: u64) -> Self {
        Self {
            action: PracticeAction::Bundle { expected_ver },
        }
    }

    pub fn status() -> Self {
        Self {
            action: PracticeAction::Status,
        }
    }
}

/// Wire reply returned by `OP_PRACTICE`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "reply", content = "data", rename_all = "snake_case")]
#[allow(clippy::large_enum_variant)]
pub enum PracticeReply {
    Meta(Option<PracticeMeta>),
    Bundle(PracticeBundle),
    Status(PracticeStatus),
}

/// A host's practice status, as `agent practice status` prints it (and its
/// `--json`), and as `OP_PRACTICE`'s `status` action answers it.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct PracticeStatus {
    pub host: String,
    /// The host's configured practice store directory (empty on a leaf).
    pub source: String,
    pub store_id: String,
    pub active_ver: u64,
    pub active_sha: String,
    pub git_rev: String,
    /// Version the host last applied globally (0: never).
    pub applied_ver: u64,
    /// `active_ver > 0` and `applied_ver != active_ver`.
    pub drift: bool,
    /// Per-harness applied version.
    pub harnesses: BTreeMap<String, u64>,
    pub stale_agents: Vec<PracticeStaleAgent>,
    /// Repo roots `apply --repo` materialized overlays in (absolute paths on
    /// that host).
    pub repo_overlays: Vec<PracticeRepoOverlay>,
}

/// A live agent on an older practice revision or CLI, in a [`PracticeStatus`].
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct PracticeStaleAgent {
    pub name: String,
    pub backend: String,
    pub practice_ver: u64,
    pub practice_stale: bool,
    pub cli_version: String,
    pub cli_stale: bool,
}

/// One recorded repo overlay root, in a [`PracticeStatus`].
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct PracticeRepoOverlay {
    pub root: String,
    pub practice_ver: u64,
    /// Where `practice_ver` came from: `applied` (applied.json), `header`
    /// (the overlay file's managed header) or `unknown` (`practice_ver` 0).
    pub ver_source: String,
    pub stale: bool,
    /// The root's directory is gone; the host's next apply forgets it, unless
    /// `parent_missing`.
    pub missing: bool,
    /// The root is gone and so is the directory that held it (maybe an
    /// unmounted volume): the host's apply keeps its records. False from an
    /// agent that predates the field.
    pub parent_missing: bool,
}

// `ReviveRequest` and `ReviveResponse` live in `agent_wire::actions` and are
// re-exported at the top of this module.

/// Request sent to `OP_RESTART` (`agent restart`).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct RestartRequest {
    #[serde(default, deserialize_with = "null_default")]
    pub agent: String,
    /// Skip waiting for the current turn to end (send exit immediately if idle
    /// or interrupt/exit now).
    #[serde(default, skip_serializing_if = "is_false")]
    pub now: bool,
    /// Explicit handoff file path on the target host to store and re-brief from.
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub handoff: String,
    /// Before exiting, ask the agent to update its handoff doc and wait for
    /// that turn to finish cleanly.
    #[serde(default, skip_serializing_if = "is_false")]
    pub with_handoff: bool,
    /// Revive without sending a re-brief.
    #[serde(default, skip_serializing_if = "is_false")]
    pub no_brief: bool,
    /// Apply the host's active practice snapshot before relaunching.
    #[serde(default, skip_serializing_if = "is_false")]
    pub apply_practice: bool,
    /// Return immediately after the bus controller has registered its event
    /// subscription for `agent` (required for `--self` so the caller can finish
    /// its own turn and trigger the restart).
    #[serde(default, skip_serializing_if = "is_false")]
    pub detach: bool,
    /// Ask the host controller to decide whether to detach: if the agent is
    /// currently mid-turn or has running background jobs (and `!now`), arm the
    /// watch and return immediately with `detached: true`; otherwise run
    /// synchronously.
    #[serde(default, skip_serializing_if = "is_false")]
    pub detach_if_busy: bool,
    /// Cancel an in-flight pre-exit restart for `agent` without starting a new
    /// one (`agent restart --cancel`).
    #[serde(default, skip_serializing_if = "is_false")]
    pub cancel: bool,
    /// Failure-bound timeout in milliseconds (0 = host default).
    #[serde(default, skip_serializing_if = "is_zero_u64")]
    pub timeout_ms: u64,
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
    pub requested_by: String,
}

/// Reply from `OP_RESTART`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct RestartResponse {
    #[serde(default, deserialize_with = "null_default")]
    pub name: String,
    #[serde(default)]
    pub generation: u64,
    /// `"waiting_turn_end"`, `"waiting_jobs"`, `"handoff"`, `"stopping"`,
    /// `"restarting"`, `"restarted"`, `"skipped"`, `"cancelled"`,
    /// `"interrupted"`, or `"failed"`.
    #[serde(default, deserialize_with = "null_default")]
    pub phase: String,
    #[serde(default, skip_serializing_if = "is_false")]
    pub detached: bool,
    #[serde(default, skip_serializing_if = "is_false")]
    pub skipped: bool,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub skip_reason: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub handoff_path: String,
    #[serde(default, skip_serializing_if = "is_zero_u64")]
    pub old_practice_ver: u64,
    #[serde(default, skip_serializing_if = "is_zero_u64")]
    pub new_practice_ver: u64,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub old_cli_version: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub new_cli_version: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub error: String,
}

/// Local queryable name on `rmux/<host>/local/probe`, answered by `agent-busd`.
pub const LOCAL_PROBE: &str = "probe";

/// Probe reasons recognized by `agent-busd` and `agent bus probe`.
pub const PROBE_REASON_WAKE: &str = "wake";
pub const PROBE_REASON_NETWORK: &str = "network";
pub const PROBE_REASON_MANUAL: &str = "manual";

/// Local request to `agent-busd` (`subject_local(host, LOCAL_PROBE)`).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProbeRequest {
    /// Why the probe was triggered (`"wake"`, `"network"`, or `"manual"`).
    /// Empty defaults to `"manual"`.
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub reason: String,
    /// Optional local IP addresses known to have disappeared (for example,
    /// from netlink `RTM_DELADDR` or a test simulating address loss).
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "Vec::is_empty"
    )]
    pub gone_addrs: Vec<String>,
}

/// Reply from `agent-busd`'s local `probe` queryable.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProbeResponse {
    /// Peer TLS links closed because their local address or route was no longer valid.
    #[serde(default)]
    pub closed: usize,
    /// Whether a router-level probe transmission was forced over surviving peer links.
    #[serde(default)]
    pub transmitted: bool,
    /// Whether wakeable connect-retry backoff was woken to redial immediately.
    #[serde(default)]
    pub redial_woken: bool,
    /// Number of currently linked peer routers at the time of reply.
    #[serde(default)]
    pub linked: usize,
}

/// Query payload for `rmux/<target>/stream/open/<caller>`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct StreamOpenRequest {
    #[serde(default, deserialize_with = "null_default")]
    pub service: String,
    #[serde(default, deserialize_with = "null_default")]
    pub stream_id: String,
    #[serde(default)]
    pub init_window: u32,
}

/// Reply payload for `rmux/<target>/stream/open/<caller>`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct StreamOpenReply {
    #[serde(default)]
    pub ok: bool,
    #[serde(default, skip_serializing_if = "is_zero_u32")]
    pub init_window: u32,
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

impl StreamOpenReply {
    pub fn ok(init_window: u32) -> Self {
        Self {
            ok: true,
            init_window,
            code: String::new(),
            message: String::new(),
        }
    }

    pub fn err(code: impl Into<String>, message: impl Into<String>) -> Self {
        Self {
            ok: false,
            init_window: 0,
            code: code.into(),
            message: message.into(),
        }
    }
}

/// Active byte-stream counts reported by `agent bus status`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct StreamCounts {
    /// Active incoming streams served by this host.
    #[serde(default)]
    pub incoming: usize,
    /// Active outgoing streams dialed through this host's `stream.sock`.
    #[serde(default)]
    pub outgoing: usize,
    /// Active outgoing streams grouped by target host.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub by_host: BTreeMap<String, usize>,
    /// Active incoming streams grouped by verified caller host.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub by_caller: BTreeMap<String, usize>,
}

#[cfg(test)]
mod task_contract_tests {
    use super::*;

    fn sample_time() -> Time {
        Time::date_utc(2026, 12, 4, 21, 15, 0, 0)
    }

    #[test]
    fn task_enums_round_trip() {
        for state in TaskState::ALL {
            let json = serde_json::to_string(state).unwrap();
            assert_eq!(json, format!("\"{}\"", state.as_str()));
            assert_eq!(serde_json::from_str::<TaskState>(&json).unwrap(), *state);
            assert_eq!(state.as_str().parse::<TaskState>().unwrap(), *state);
        }
        assert!("bogus".parse::<TaskState>().is_err());

        for kind in DecisionKind::ALL {
            let json = serde_json::to_string(kind).unwrap();
            assert_eq!(json, format!("\"{}\"", kind.as_str()));
            assert_eq!(serde_json::from_str::<DecisionKind>(&json).unwrap(), *kind);
            assert_eq!(kind.as_str().parse::<DecisionKind>().unwrap(), *kind);
        }
        for needs in [
            DecisionNeeds::Relay,
            DecisionNeeds::Person,
            DecisionNeeds::Signed,
        ] {
            let json = serde_json::to_string(&needs).unwrap();
            assert_eq!(json, format!("\"{}\"", needs.as_str()));
            assert_eq!(serde_json::from_str::<DecisionNeeds>(&json).unwrap(), needs);
            assert_eq!(needs.as_str().parse::<DecisionNeeds>().unwrap(), needs);
        }
        assert!(DecisionNeeds::Relay < DecisionNeeds::Person);
        assert!(DecisionNeeds::Person < DecisionNeeds::Signed);

        assert!(ProofKind::Relayed.satisfies(DecisionNeeds::Relay));
        assert!(!ProofKind::Relayed.satisfies(DecisionNeeds::Person));
        assert!(!ProofKind::Relayed.satisfies(DecisionNeeds::Signed));
        assert!(ProofKind::CliUnverifiedPerson.satisfies(DecisionNeeds::Relay));
        assert!(ProofKind::CliUnverifiedPerson.satisfies(DecisionNeeds::Person));
        assert!(!ProofKind::CliUnverifiedPerson.satisfies(DecisionNeeds::Signed));
        assert!(ProofKind::UiDirect.satisfies(DecisionNeeds::Person));
        assert!(!ProofKind::UiDirect.satisfies(DecisionNeeds::Signed));
        assert!(ProofKind::SignedPresence.satisfies(DecisionNeeds::Signed));

        for pk in [
            ProofKind::Relayed,
            ProofKind::CliUnverifiedPerson,
            ProofKind::UiDirect,
            ProofKind::SignedPresence,
        ] {
            let json = serde_json::to_string(&pk).unwrap();
            assert_eq!(json, format!("\"{}\"", pk.as_str()));
            assert_eq!(serde_json::from_str::<ProofKind>(&json).unwrap(), pk);
            assert_eq!(pk.as_str().parse::<ProofKind>().unwrap(), pk);
        }

        for ak in [AnswerKind::Verbatim, AnswerKind::Summary] {
            let json = serde_json::to_string(&ak).unwrap();
            assert_eq!(json, format!("\"{}\"", ak.as_str()));
            assert_eq!(serde_json::from_str::<AnswerKind>(&json).unwrap(), ak);
            assert_eq!(ak.as_str().parse::<AnswerKind>().unwrap(), ak);
        }

        let floors = TaskDecisionFloors::default();
        for kind in DecisionKind::ALL {
            assert_eq!(floors.floor_for(*kind), DecisionNeeds::Relay);
        }
    }

    #[test]
    fn changed_event_id_is_backwards_compatible() {
        let legacy_json = r#"{"host":"hub","what":"friction","at":"2026-12-04T21:15:00Z"}"#;
        let ev: ChangedEvent = serde_json::from_str(legacy_json).unwrap();
        assert_eq!(ev.host, "hub");
        assert_eq!(ev.what, CHANGED_FRICTION);
        assert_eq!(ev.id, "");
        // Empty id is omitted on the wire so older decoders see the exact legacy shape.
        let encoded = serde_json::to_string(&ev).unwrap();
        assert!(!encoded.contains("\"id\""));

        let null_id_json = r#"{"host":"hub","what":"tasks","id":null,"at":"2026-12-04T21:15:00Z"}"#;
        let ev_null: ChangedEvent = serde_json::from_str(null_id_json).unwrap();
        assert_eq!(ev_null.what, CHANGED_TASKS);
        assert_eq!(ev_null.id, "");

        let with_id = ChangedEvent {
            host: "hub".into(),
            what: CHANGED_DECISIONS.into(),
            id: "hub-d4".into(),
            at: sample_time(),
        };
        let encoded = serde_json::to_string(&with_id).unwrap();
        assert!(encoded.contains(r#""id":"hub-d4""#));
        assert_eq!(
            serde_json::from_str::<ChangedEvent>(&encoded).unwrap(),
            with_id
        );
    }

    #[test]
    fn task_request_all_actions_round_trip() {
        let t = sample_time();
        let cases: Vec<(&str, TaskRequest)> = vec![
            ("info", TaskRequest::new(TaskAction::Info)),
            (
                "where",
                TaskRequest::new(TaskAction::Where {
                    id: "hub-t5".into(),
                }),
            ),
            (
                "create",
                TaskRequest::new(TaskAction::Create(TaskCreateRequest {
                    title: "Wall phase 4: edges".into(),
                    body: "details".into(),
                    parent_id: "hub-t1".into(),
                    depends_on: vec!["hub-t2".into()],
                    source: "glyph3d-rs".into(),
                    owner: "worker@laptop".into(),
                    target_hosts: vec!["laptop".into()],
                    priority: Some(1),
                }))
                .with_from("lead"),
            ),
            (
                "claim",
                TaskRequest::new(TaskAction::Claim(TaskClaimRequest {
                    id: "hub-t13".into(),
                    as_owner: "worker@laptop".into(),
                    expected_version: Some(1),
                }))
                .with_from("lead"),
            ),
            (
                "update",
                TaskRequest::new(TaskAction::Update(Box::new(TaskUpdateRequest {
                    id: "hub-t13".into(),
                    state: Some(TaskState::Review),
                    source_ref: Some(TaskRefInput {
                        source: "glyph3d-rs".into(),
                        line: "wall-ui-dev".into(),
                        revision: "60c8777e00000000000000000000000000000000".into(),
                        subject: "fix takeover".into(),
                        published: true,
                        source_url: "https://example.invalid/repo.git".into(),
                    }),
                    add_deps: vec!["hub-t2".into()],
                    add_artifacts: vec![TaskArtifactInput {
                        kind: TaskArtifactKind::Line,
                        host: "laptop".into(),
                        ref_value: "wall-ui-dev".into(),
                        ..Default::default()
                    }],
                    job_id: Some(42),
                    note: "ready for review".into(),
                    expected_version: Some(2),
                    ..Default::default()
                }))),
            ),
            (
                "block",
                TaskRequest::new(TaskAction::Block(TaskBlockRequest {
                    id: "hub-t12".into(),
                    reason: "awaiting scope".into(),
                    decision_id: String::new(),
                    ask: Some(DecisionAskRequest {
                        kind: DecisionKind::Design,
                        needs: Some(DecisionNeeds::Relay),
                        blocking: true,
                        question: "Wall phase 4 scope?".into(),
                        options: vec![DecisionOption {
                            key: "A".into(),
                            label: "Edges first".into(),
                            detail: String::new(),
                        }],
                        recommendation: "A first".into(),
                        ..Default::default()
                    }),
                })),
            ),
            (
                "done",
                TaskRequest::new(TaskAction::Done(TaskDoneRequest {
                    id: "hub-t14".into(),
                    note: "cleanup complete".into(),
                    force_reason: String::new(),
                })),
            ),
            (
                "list",
                TaskRequest::new(TaskAction::List(TaskListRequest {
                    state: Some(TaskState::Open),
                    source: "rmuxai".into(),
                    ..Default::default()
                })),
            ),
            (
                "ready",
                TaskRequest::new(TaskAction::Ready(TaskReadyRequest {
                    source: "glyph3d-rs".into(),
                    parent_id: String::new(),
                })),
            ),
            (
                "show",
                TaskRequest::new(TaskAction::Show {
                    id: "hub-t13".into(),
                }),
            ),
            (
                "artifacts",
                TaskRequest::new(TaskAction::Artifacts(TaskArtifactsRequest {
                    landed: true,
                    uncleaned: true,
                    host: "laptop".into(),
                    ..Default::default()
                })),
            ),
            (
                "mark_artifact_cleaned",
                TaskRequest::new(TaskAction::MarkArtifactCleaned { artifact_id: 7 }),
            ),
            (
                "record_check",
                TaskRequest::new(TaskAction::RecordCheck(TaskRecordCheckRequest {
                    item_id: "hub-t13".into(),
                    job_id: 42,
                    script: "rmuxai-check".into(),
                    promoted_script: "rmuxai-check".into(),
                    sha256: "ab".repeat(32),
                    cwd: "/srv/scripts".into(),
                    source_dir: "/srv/repo".into(),
                    source: "rmuxai".into(),
                    revision: "60c8777e00000000000000000000000000000000".into(),
                    local_changes: 0,
                    exit_code: Some(0),
                    not_run: false,
                    batch_children: Vec::new(),
                })),
            ),
            (
                "record_install",
                TaskRequest::new(TaskAction::RecordInstall(TaskRecordInstallRequest {
                    item_id: "hub-t13".into(),
                    host: "laptop".into(),
                    build_revision: "60c8777e00000000000000000000000000000000".into(),
                    source: TaskInstallSource::Manual,
                })),
            ),
            ("export", TaskRequest::new(TaskAction::Export)),
            (
                "import",
                TaskRequest::new(TaskAction::Import(TaskImportRequest {
                    jsonl: "{\"record\":\"meta\",\"schema_version\":1}\n".into(),
                })),
            ),
            ("config_show", TaskRequest::new(TaskAction::ConfigShow)),
            (
                "config_check_script",
                TaskRequest::new(TaskAction::ConfigCheckScript {
                    source: "rmuxai".into(),
                }),
            ),
            (
                "config_set_check",
                TaskRequest::new(TaskAction::ConfigSetCheck(TaskConfigSetCheckRequest {
                    source: "rmuxai".into(),
                    script: "rmuxai-check".into(),
                    pin: true,
                })),
            ),
            (
                "config_rm_check",
                TaskRequest::new(TaskAction::ConfigRmCheck {
                    source: "rmuxai".into(),
                }),
            ),
            (
                "config_set_source",
                TaskRequest::new(TaskAction::ConfigSetSource(TaskConfigSetSourceRequest {
                    source: "rmuxai".into(),
                    dir: "/srv/rmuxai".into(),
                })),
            ),
            (
                "config_rm_source",
                TaskRequest::new(TaskAction::ConfigRmSource {
                    source: "rmuxai".into(),
                }),
            ),
            (
                "config_set_floor",
                TaskRequest::new(TaskAction::ConfigSetFloor(TaskConfigSetFloorRequest {
                    kind: DecisionKind::Install,
                    floor: DecisionNeeds::Person,
                })),
            ),
            (
                "decide_ask",
                TaskRequest::new(TaskAction::DecideAsk(DecisionAskRequest {
                    item_id: "hub-t15".into(),
                    kind: DecisionKind::Install,
                    needs: Some(DecisionNeeds::Person),
                    blocking: true,
                    question: "Install across fleet?".into(),
                    ..Default::default()
                })),
            ),
            (
                "decide_set_needs",
                TaskRequest::new(TaskAction::DecideSetNeeds(DecisionSetNeedsRequest {
                    id: "hub-d5".into(),
                    needs: DecisionNeeds::Relay,
                }))
                .with_proof(AnswerProof::Person),
            ),
            (
                "decide_answer",
                TaskRequest::new(TaskAction::DecideAnswer(DecisionAnswerRequest {
                    id: "hub-d4".into(),
                    answer_verbatim: "Do A first.".into(),
                    chosen_option: "A".into(),
                }))
                .with_from("lead")
                .with_proof(AnswerProof::Relayed {
                    from_host: "phone".into(),
                    msg_ref: "hub:1842".into(),
                    msg_created_at: Time::date_utc(2026, 12, 4, 15, 0, 0, 0),
                }),
            ),
            (
                "decide_answer",
                TaskRequest::new(TaskAction::DecideAnswer(DecisionAnswerRequest {
                    id: "hub-d5".into(),
                    answer_verbatim: "Approved.".into(),
                    chosen_option: String::new(),
                }))
                .with_proof(AnswerProof::Signed {
                    key_id: "k1".into(),
                    sig: "c2ln".into(),
                    nonce: "00112233".into(),
                    answered_at: t,
                }),
            ),
            (
                "decide_record",
                TaskRequest::new(TaskAction::DecideRecord(DecisionRecordRequest {
                    item_id: "hub-t13".into(),
                    kind: DecisionKind::Design,
                    needs: Some(DecisionNeeds::Relay),
                    question: "Should tasks speak neutral terms?".into(),
                    options: vec![DecisionOption {
                        key: "A".into(),
                        label: "Neutral now".into(),
                        detail: String::new(),
                    }],
                    recommendation: "A".into(),
                    answer_verbatim: "Abstract now.".into(),
                    chosen_option: "A".into(),
                    relayer_note: "Voice note before question".into(),
                }))
                .with_from("lead")
                .with_proof(AnswerProof::Relayed {
                    from_host: "hub".into(),
                    msg_ref: "hub:5713".into(),
                    msg_created_at: Time::date_utc(2026, 12, 4, 15, 0, 0, 0),
                }),
            ),
            (
                "decide_note",
                TaskRequest::new(TaskAction::DecideNote(DecisionNoteRequest {
                    id: "hub-d5".into(),
                    body: "Operator said looks good on voice; awaiting terminal confirm".into(),
                }))
                .with_from("lead"),
            ),
            (
                "decide_list",
                TaskRequest::new(TaskAction::DecideList(DecisionListRequest {
                    all: false,
                    needs: Some(DecisionNeeds::Person),
                    kind: Some(DecisionKind::Install),
                    ..Default::default()
                })),
            ),
            (
                "decide_show",
                TaskRequest::new(TaskAction::DecideShow {
                    id: "hub-d4".into(),
                }),
            ),
        ];

        for (expected_action, req) in cases {
            let json = serde_json::to_string(&req).unwrap();
            let v: serde_json::Value = serde_json::from_str(&json).unwrap();
            assert_eq!(
                v.get("action").and_then(|a| a.as_str()),
                Some(expected_action),
                "top-level action tag for {json}"
            );
            let back: TaskRequest = serde_json::from_str(&json).unwrap();
            assert_eq!(back, req, "round-trip for {expected_action}");
        }

        // Minimal wire JSON with omitted optional fields decodes cleanly.
        let min_info: TaskRequest = serde_json::from_str(r#"{"action":"info"}"#).unwrap();
        assert_eq!(min_info, TaskRequest::new(TaskAction::Info));
        let min_list: TaskRequest = serde_json::from_str(r#"{"action":"list"}"#).unwrap();
        assert_eq!(
            min_list,
            TaskRequest::new(TaskAction::List(TaskListRequest::default()))
        );
    }

    #[test]
    fn task_reply_and_spec_json_shapes_round_trip() {
        let t = sample_time();
        let item = TaskItem {
            id: "hub-t12".into(),
            title: "Wall phase 4: edges".into(),
            state: TaskState::Open,
            source: "glyph3d-rs".into(),
            target_hosts: vec!["laptop".into()],
            created_by: "lead@hub".into(),
            created_at: t,
            updated_at: t,
            ..Default::default()
        };
        let item_json: serde_json::Value =
            serde_json::from_str(&serde_json::to_string(&item).unwrap()).unwrap();
        assert_eq!(item_json["id"], "hub-t12");
        assert_eq!(item_json["state"], "open");
        assert_eq!(item_json["version"], 1);
        assert_eq!(item_json["priority"], 2);
        assert!(item_json.get("green_revision").is_none());

        let green_item = TaskItem {
            green_revision: "a".repeat(40),
            ..item.clone()
        };
        let green_json: serde_json::Value =
            serde_json::from_str(&serde_json::to_string(&green_item).unwrap()).unwrap();
        assert_eq!(green_json["green_revision"], "a".repeat(40));
        let back: TaskItem = serde_json::from_value(green_json).unwrap();
        assert_eq!(back.green_revision, "a".repeat(40));

        let block_reply = TaskBlockReply {
            item_id: "hub-t12".into(),
            state: TaskState::Blocked,
            decision_id: "hub-d4".into(),
            needs: Some(DecisionNeeds::Relay),
            blocked_reason: String::new(),
            blocked_by_decision: true,
        };
        let block_json: serde_json::Value =
            serde_json::from_str(&serde_json::to_string(&block_reply).unwrap()).unwrap();
        assert_eq!(block_json["item_id"], "hub-t12");
        assert_eq!(block_json["state"], "blocked");
        assert_eq!(block_json["decision_id"], "hub-d4");
        assert_eq!(block_json["needs"], "relay");
        assert_eq!(block_json["blocked_by_decision"], true);

        let answered = DecisionAnswerReply {
            decision: Decision {
                id: "hub-d4".into(),
                item_id: "hub-t12".into(),
                kind: DecisionKind::Design,
                blocking: true,
                question: "Wall phase 4 scope?".into(),
                question_sha256: "deadbeef".into(),
                needs: DecisionNeeds::Relay,
                asked_by: "lead@hub".into(),
                asked_at: t,
                status: DecisionStatus::Answered,
                answer_verbatim: "Do A first.".into(),
                answer_kind: AnswerKind::Verbatim,
                chosen_option: "A".into(),
                answered_by: "lead@hub".into(),
                answered_host: "hub".into(),
                answered_at: t,
                proof_kind: Some(ProofKind::Relayed),
                relayed_from_host: "phone".into(),
                relayed_msg_ref: "hub:1842".into(),
                ..Default::default()
            },
            unblocked: vec!["hub-t12".into()],
        };
        let ans_json: serde_json::Value =
            serde_json::from_str(&serde_json::to_string(&answered).unwrap()).unwrap();
        assert_eq!(ans_json["id"], "hub-d4");
        assert_eq!(ans_json["status"], "answered");
        assert_eq!(ans_json["kind"], "design");
        assert_eq!(ans_json["needs"], "relay");
        assert_eq!(ans_json["proof_kind"], "relayed");
        assert_eq!(ans_json["answered_by"], "lead@hub");
        assert_eq!(ans_json["answer_kind"], "verbatim");
        assert_eq!(ans_json["relayed_from_host"], "phone");
        assert_eq!(ans_json["relayed_msg_ref"], "hub:1842");
        assert_eq!(ans_json["unblocked"], serde_json::json!(["hub-t12"]));

        let mut meta = BTreeMap::new();
        meta.insert("old".into(), serde_json::json!("open"));
        meta.insert("new".into(), serde_json::json!("in_progress"));
        let note = TaskNote {
            id: 1,
            item_id: "hub-t12".into(),
            kind: TaskNoteKind::Transition,
            author: "worker@laptop".into(),
            body: "claimed".into(),
            meta,
            created_at: t,
        };
        let dec_note = DecisionNote {
            id: 1,
            decision_id: "hub-d4".into(),
            author: "lead@hub".into(),
            host: "hub".into(),
            body: "context".into(),
            created_at: t,
        };
        let replies = vec![
            TaskReply::Info(TaskStoreInfo {
                store_host: "hub".into(),
                schema_version: TASK_SCHEMA_VERSION,
                prefixes: vec!["hub".into()],
                floors: TaskDecisionFloors::default(),
                features: vec![agent_wire::TASK_FEATURE_PRACTICE_PROPOSALS.into()],
            }),
            TaskReply::Where(TaskWhereReply {
                id: "hub-t12".into(),
                found: true,
                store_host: "hub".into(),
                kind: "task".into(),
            }),
            TaskReply::Item(item.clone()),
            TaskReply::Items(vec![item.clone()]),
            TaskReply::Detail(TaskDetail {
                item: item.clone(),
                notes: vec![note.clone()],
                ..Default::default()
            }),
            TaskReply::Blocked(block_reply),
            TaskReply::Artifacts(vec![]),
            TaskReply::Artifact(TaskArtifact {
                id: 1,
                item_id: "hub-t12".into(),
                kind: TaskArtifactKind::Line,
                host: "laptop".into(),
                ref_value: "wall-ui-dev".into(),
                created_by: "worker@laptop".into(),
                created_at: t,
                cleaned_at: Time::zero(),
            }),
            TaskReply::Export(TaskExportReply {
                jsonl: String::new(),
            }),
            TaskReply::Import(TaskImportReply {
                items: 1,
                prefixes_added: vec!["hub".into()],
                ..Default::default()
            }),
            TaskReply::Decision(answered.decision.clone()),
            TaskReply::Decisions(vec![answered.decision.clone()]),
            TaskReply::DecisionDetail(DecisionDetail {
                decision: answered.decision.clone(),
                notes: vec![dec_note.clone()],
                shared_msg_decisions: vec!["hub-d1".into()],
            }),
            TaskReply::DecisionAnswered(answered.clone()),
            TaskReply::DecisionRecorded(DecisionRecordReply {
                decision: answered.decision,
                shared_msg_decisions: vec!["hub-d1".into()],
            }),
            TaskReply::DecisionNote(dec_note.clone()),
        ];
        for reply in replies {
            let json = serde_json::to_string(&reply).unwrap();
            let back: TaskReply = serde_json::from_str(&json).unwrap();
            assert_eq!(back, reply);
        }

        let export_rec = TaskExportRecord::Note(note);
        let rec_json = serde_json::to_string(&export_rec).unwrap();
        assert!(rec_json.contains(r#""record":"note""#));
        assert_eq!(
            serde_json::from_str::<TaskExportRecord>(&rec_json).unwrap(),
            export_rec
        );
    }

    #[test]
    fn v1_wire_aliases_decode_and_emit_v2_neutral_names() {
        let sha = "60c8777e00000000000000000000000000000000";

        // 1. Old TaskUpdateRequest with `repo`, `git_ref` (v1 fields), `land_check` (v1 fields),
        //    and `branch` / `worktree` artifact kinds decodes cleanly and re-emits ONLY v2 names.
        let v1_update = format!(
            r#"{{
                "action": "update",
                "id": "hub-t1",
                "repo": "rmuxai",
                "git_ref": {{
                    "repo": "rmuxai",
                    "branch": "feat-x",
                    "commit_sha": "{sha}",
                    "subject": "old wire",
                    "pushed_origin": true,
                    "origin_url": "github.com/org/rmuxai"
                }},
                "land_check": {{
                    "default_ref": "origin/main",
                    "default_tip_sha": "{sha}"
                }},
                "add_artifacts": [
                    {{"kind": "branch", "host": "hub", "ref_value": "feat-x"}},
                    {{"kind": "worktree", "host": "hub", "ref_value": "/var/tmp/wt"}}
                ]
            }}"#
        );
        let req: TaskRequest = serde_json::from_str(&v1_update).unwrap();
        let TaskAction::Update(u) = &req.action else {
            panic!("expected update");
        };
        assert_eq!(u.source.as_deref(), Some("rmuxai"));
        let sr = u.source_ref.as_ref().unwrap();
        assert_eq!(sr.source, "rmuxai");
        assert_eq!(sr.line, "feat-x");
        assert_eq!(sr.revision, sha);
        assert!(sr.published);
        assert_eq!(sr.source_url, "github.com/org/rmuxai");
        let lc = u.land_check.as_ref().unwrap();
        assert_eq!(lc.published_line, "origin/main");
        assert_eq!(lc.published_tip, sha);
        assert_eq!(u.add_artifacts[0].kind, TaskArtifactKind::Line);
        assert_eq!(u.add_artifacts[1].kind, TaskArtifactKind::Checkout);

        let re_encoded = serde_json::to_string(&req).unwrap();
        for old_key in [
            "\"repo\"",
            "\"branch\"",
            "\"worktree\"",
            "\"commit_sha\"",
            "\"pushed_origin\"",
            "\"origin_url\"",
            "\"git_ref\"",
            "\"default_ref\"",
            "\"default_tip_sha\"",
        ] {
            assert!(
                !re_encoded.contains(old_key),
                "re-encoded JSON must not emit legacy key {old_key}: {re_encoded}"
            );
        }
        for new_key in [
            "\"source\"",
            "\"line\"",
            "\"checkout\"",
            "\"revision\"",
            "\"published\"",
            "\"source_url\"",
            "\"source_ref\"",
            "\"published_line\"",
            "\"published_tip\"",
        ] {
            assert!(
                re_encoded.contains(new_key),
                "re-encoded JSON missing new key {new_key}: {re_encoded}"
            );
        }

        // 2. Old TaskRef, TaskItem, TaskInstall, TaskRecordInstallRequest decode & re-emit v2.
        let v1_item: TaskItem =
            serde_json::from_str(r#"{"id":"hub-t1","title":"T","repo":"rmuxai"}"#).unwrap();
        assert_eq!(v1_item.source, "rmuxai");
        let item_out = serde_json::to_string(&v1_item).unwrap();
        assert!(item_out.contains(r#""source":"rmuxai""#));
        assert!(!item_out.contains(r#""repo""#));

        let v1_inst: TaskInstall = serde_json::from_str(&format!(
            r#"{{"item_id":"hub-t1","host":"laptop","build_commit":"{sha}","source":"fleet_build"}}"#
        ))
        .unwrap();
        assert_eq!(v1_inst.build_revision, sha);
        let inst_out = serde_json::to_string(&v1_inst).unwrap();
        assert!(inst_out.contains(r#""build_revision""#));
        assert!(!inst_out.contains(r#""build_commit""#));

        let v1_rec_inst: TaskRecordInstallRequest = serde_json::from_str(&format!(
            r#"{{"item_id":"hub-t1","host":"laptop","build_commit":"{sha}","source":"manual"}}"#
        ))
        .unwrap();
        assert_eq!(v1_rec_inst.build_revision, sha);
    }

    #[test]
    fn rpc_caller_of_requires_verified_caller_chunk() {
        assert_eq!(
            rpc_caller_of("rmux/hub/rpc/status/laptop").unwrap(),
            "laptop"
        );
        assert_eq!(
            rpc_caller_of("rmux/workstation/rpc/tasks/laptop-2").unwrap(),
            "laptop-2"
        );
        // Retired 4-segment legacy key, wildcards, extra chunks, and bad host names are refused.
        for bad in [
            "rmux/hub/rpc/status",
            "rmux/hub/rpc/status/",
            "rmux/hub/rpc/status/*",
            "rmux/hub/rpc/status/**",
            "rmux/hub/rpc/status/laptop/extra",
            "rmux/hub/rpc/status/bad host",
            "rmux/hub/other/status/laptop",
            "other/hub/rpc/status/laptop",
        ] {
            assert!(
                rpc_caller_of(bad).is_err(),
                "expected rpc_caller_of({bad:?}) to fail"
            );
        }
    }
}
