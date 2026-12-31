//! Subjects, op names, and wire types shared between hosts (`internal/natsbus/contract.go`).

use std::collections::BTreeMap;
use std::fmt;

use agent_base::gostd::strconv::quote;
use serde::{Deserialize, Deserializer, Serialize};

pub use agent_dp_wire::{
    STREAM_ERR_BAD_REQUEST, STREAM_ERR_BUS_DOWN, STREAM_ERR_HOST_OFFLINE, STREAM_ERR_LOCAL,
    STREAM_ERR_NO_HOST, STREAM_ERR_NOT_FOUND, STREAM_ERR_NOT_READY, STREAM_ERR_REFUSED,
    STREAM_ERR_TIMEOUT, STREAM_ERR_TOO_MANY, StreamOpenReply, StreamSockReq,
};
pub use agent_wire::actions::*;
pub use agent_wire::doctor::*;
pub use agent_wire::tasks::*;
pub use agent_wire::{
    AGENT_CHANGE_REASON_CLEANUP, AGENT_CHANGE_REASON_FAILED_SPAWN, AGENT_CHANGE_REASON_REPLACED,
    AGENT_CHANGE_REMOVED, AGENT_CHANGE_SPAWNED, AgentChangeEvent, CHANGED_AGENTS, CHANGED_DATA,
    CHANGED_FLEET, CHANGED_FRICTION, CHANGED_HISTORY, CHANGED_JOBS, CHANGED_PRACTICE,
    CHANGED_RESTART, CHANGED_ROSTER, CHANGED_SESSIONS, CHANGED_STATE, CHANGED_STORE, CHANGED_TASKS,
    CHANGED_USAGE, ChangedEvent, FleetAgent, FleetFriction, FleetHandoff, FleetHost, FleetJob,
    FleetLongSession, FleetReport, FleetRequest, FleetView, FocusEvent, LINE_MESSAGE,
    MAX_TRANSCRIPT_SESSION_ID, MAX_TRANSCRIPT_SESSION_TOKEN, MESSAGE_DELIVERED, MESSAGE_HELD,
    MESSAGE_LINES_KEPT, MESSAGE_PREVIEW_CHARS, MESSAGE_TYPED, MESSAGE_UNSENT, MessageLine,
    OP_SPAWN, RPCResponse, SessionEvent, StatusEvent, TRANSCRIPT_OFFSET_NONE,
    TRANSCRIPT_OMITTED_REASON, TRANSCRIPT_SESSION_SERVICE_PREFIX, TranscriptParentSession,
    TranscriptRequest, TranscriptResponse, TranscriptSession, TranscriptStreamEnd,
    TranscriptStreamError, TranscriptStreamFrame, TranscriptStreamSession,
    TranscriptStreamSessionChanged, TranscriptStreamStart, VIA_BUS, VIA_LOCAL,
    validate_transcript_session_id,
};

use crate::gotime::Time;

/// Prefixes every v1 subject, so bus permissions can be scoped to it.
pub const SUBJECT_ROOT: &str = "rmux";

// RPC operations a bus serves. Each host's config allowlists which ones
// remote callers may use. Action/fleet op constants (`OP_RESPOND`, `OP_LOGS`,
// `OP_RESUME`, `OP_FLEET`, `OP_MANAGE`, `OP_STAGE`, `OP_TASKS`,
// `OP_CLEANUP`, `OP_REVIVE`, `OP_TRANSCRIPT`) live in `agent_wire::actions` and
// are re-exported above.
pub const OP_STATUS: &str = "status";
pub const OP_CAPTURE: &str = "capture";
pub const OP_KEYS: &str = "keys";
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

/// Event-driven turn-boundary restart of a running or ended agent
/// (`agent restart`): waits for turn end, optional handoff, graceful exit,
/// optional practice apply, and revive with preserved launch spec.
pub const OP_RESTART: &str = "restart";
/// Generic bidirectional byte streams over the bus (`<bus_dir>/stream.sock`,
/// `rmux/<target>/stream/open/<caller>`). Terminal-agnostic transport gated on
/// `rmux/<host>/serves/stream` and `--remote-ops`.
pub const OP_STREAM: &str = "stream";
/// One-shot hub -> leaf wakeup RPC asking an outbound-only leaf's Data Plane
/// (`agent-busd`) to dial the hub's QUIC listener (`rmux/<leaf>/rpc/dp_nudge/<hub>`).
pub const OP_DP_NUDGE: &str = "dp_nudge";

/// Service tag advertised on `rmux/<host>/serves/dp` when a host speaks `rmux-dp/1`.
pub const SERVES_DP: &str = "dp";

/// Bounds an `index` answer: hits are cut to fit, the provenance kept.
pub const MAX_INDEX_REPLY: usize = 512 << 10;

/// Bounds the total decoded file bytes of one practice snapshot bundle over
/// `OP_PRACTICE` (well below Zenoh's 16 MiB message cap).
pub const MAX_PRACTICE_BUNDLE_BYTES: usize = 4 << 20;

/// Lists every RPC op a bus serves to local clients.
pub const ALL_OPS: &[&str] = &[
    OP_STATUS,
    OP_CAPTURE,
    OP_SEND,
    OP_RESPOND,
    OP_KEYS,
    OP_SPAWN,
    OP_LOGS,
    OP_RESUME,
    OP_FLEET,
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
    OP_READ_FILE,
    OP_DP_NUDGE,
    OP_DOCTOR,
];

/// Ops a bus serves to other hosts unless configured otherwise: every op.
/// `--remote-ops` narrows the list.
pub const DEFAULT_REMOTE_OPS: &[&str] = ALL_OPS;

/// Symbolic `--remote-ops` token meaning "serve every op in [`DEFAULT_REMOTE_OPS`]".
/// Saved symbolically in `bus/settings.json` so hosts automatically inherit newly
/// added default ops on upgrade instead of freezing a static op list.
pub const REMOTE_OPS_DEFAULT: &str = "default";

/// Symbolic `--remote-ops` token meaning "serve every op in [`ALL_OPS`]".
/// Saved symbolically in `bus/settings.json` so hosts automatically serve newly
/// added ops on upgrade.
pub const REMOTE_OPS_ALL: &str = "all";

/// Validation failure for a `--remote-ops` list.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RemoteOpsError {
    /// A symbolic token (`default` or `all`) was combined with other op names.
    MixedSymbolic(String),
    /// One or more op names are not in [`ALL_OPS`].
    Unknown(Vec<String>),
}

/// Returns `Some("default")` or `Some("all")` when `ops` is a single symbolic
/// `--remote-ops` policy token.
pub fn symbolic_remote_ops_mode(ops: &[String]) -> Option<&'static str> {
    match ops {
        [single] if single == REMOTE_OPS_DEFAULT => Some(REMOTE_OPS_DEFAULT),
        [single] if single == REMOTE_OPS_ALL => Some(REMOTE_OPS_ALL),
        _ => None,
    }
}

/// Validates a `--remote-ops` list (symbolic `["default"]`/`["all"]`, empty `[]`,
/// or explicit subset of [`ALL_OPS`]). Rejects mixing symbolic tokens with explicit
/// op names or unknown ops.
pub fn validate_remote_ops_tokens(ops: &[String]) -> Result<(), RemoteOpsError> {
    if symbolic_remote_ops_mode(ops).is_some() {
        return Ok(());
    }
    if let Some(sym) = ops
        .iter()
        .find(|o| o.as_str() == REMOTE_OPS_DEFAULT || o.as_str() == REMOTE_OPS_ALL)
    {
        return Err(RemoteOpsError::MixedSymbolic(sym.clone()));
    }
    let unknown: Vec<String> = ops
        .iter()
        .filter(|op| !ALL_OPS.contains(&op.as_str()))
        .cloned()
        .collect();
    if !unknown.is_empty() {
        return Err(RemoteOpsError::Unknown(unknown));
    }
    Ok(())
}

/// Expands symbolic `["default"]` / `["all"]` into the concrete op list for this
/// build; explicit lists (including `[]`) are returned unchanged.
pub fn resolve_remote_ops(ops: &[String]) -> Vec<String> {
    match symbolic_remote_ops_mode(ops) {
        Some(REMOTE_OPS_DEFAULT) => DEFAULT_REMOTE_OPS
            .iter()
            .map(|s| (*s).to_string())
            .collect(),
        Some(REMOTE_OPS_ALL) => ALL_OPS.iter().map(|s| (*s).to_string()).collect(),
        _ => ops.to_vec(),
    }
}

/// Reports whether `ops` (symbolic `default`/`all` or explicit list) allows `op`.
pub fn remote_ops_allows(ops: &[String], op: &str) -> bool {
    match symbolic_remote_ops_mode(ops) {
        Some(REMOTE_OPS_DEFAULT) => DEFAULT_REMOTE_OPS.contains(&op),
        Some(REMOTE_OPS_ALL) => ALL_OPS.contains(&op),
        _ => ops.iter().any(|o| o == op),
    }
}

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

/// Payload-less liveliness token advertising that `host` speaks the Fleet Data
/// Plane (`rmux-dp/1`): `rmux/<host>/serves/dp` (matching existing `serves/*` ACLs).
pub fn serves_dp_key(host: &str) -> String {
    subject_serves(host, SERVES_DP)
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

// `STREAM_ERR_*` constants live in `agent_dp_wire` and are re-exported above.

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
    agent_dp_wire::validate_stream_service(service).map_err(|e| anyhow::anyhow!("{e}"))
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

pub(crate) fn is_false(b: &bool) -> bool {
    !*b
}

pub(crate) fn is_zero_i64(n: &i64) -> bool {
    *n == 0
}

pub(crate) fn is_zero_u16(n: &u16) -> bool {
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

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct StatusRequest {
    #[serde(default, deserialize_with = "null_default")]
    pub agent: String,
}

/// Request payload for `OP_DP_NUDGE` (`rmux/<leaf>/rpc/dp_nudge/<hub>`).
///
/// The leaf always resolves the target IP/host strictly from its own local
/// trusted `peers/<verified_caller>.json` bundle URL; `dp_port` optionally
/// carries the hub's bound Data Plane UDP port (`0` = use the leaf's
/// configured `--dp-port`, default `7423`).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct DpNudgeRequest {
    #[serde(default, skip_serializing_if = "is_zero_u16")]
    pub dp_port: u16,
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
    /// Ask for the screen as cells (termd's grid capture); the serving host
    /// answers with `CaptureResponse::grid` and leaves `output` empty.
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

// `SendRequest`, `SendResponse`, `RespondRequest`, `DeliverResponse`, and
// `RESPONSE_*` live in `agent_wire::actions` and are re-exported at the top of
// this module.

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
    /// The CLI's `--effort`.
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub effort: String,
    /// Fleet task ID to link the spawned agent to (`agent spawn --task-id`).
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
    /// No `--task-id` was requested.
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
    /// or `""` (backend default).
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
    /// or `""` (backend default).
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

// `ResumeRequest`/`ResumeResponse` and `CleanupRequest`/`CleanupResponse`
// live in `agent_wire::actions` and are re-exported at the top of this module.

// Wire event types (`StatusEvent`, `AgentChangeEvent`, `SessionEvent`,
// `ChangedEvent`, `FocusEvent`, `MessageLine`) and canonical fleet types
// (`FleetRequest`, `FleetView`, `FleetHost`, `FleetAgent`, ...) live in
// `agent-wire` and are re-exported at the top of this module.

// `StageRequest`, `StagedTerminalInfo`, `StagedInfo`, `StageResponse`,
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
    /// active and applied versions, harnesses, and stale agents. Read-only.
    Status,
    /// Explicitly materialize the host's already-synced active practice
    /// snapshot into installed harnesses (`agent practice apply --host | --fleet`).
    Apply(PracticeApplyRequest),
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

    pub fn apply(req: PracticeApplyRequest) -> Self {
        Self {
            action: PracticeAction::Apply(req),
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
    Apply(PracticeApplyResponse),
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

/// Local queryable name on `rmux/<host>/local/reload_trust`, answered by `agent-busd`.
pub const LOCAL_RELOAD_TRUST: &str = "reload_trust";

/// Local read-only queryable name on `rmux/<host>/local/trusted`, answered by `agent-busd`
/// with the peer host names currently applied in the live router and data plane.
pub const LOCAL_TRUSTED: &str = "trusted";

/// Reply from `agent-busd`'s local `trusted` queryable.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TrustedPeersResponse {
    /// Peer host names currently applied in the running `agent-busd`.
    #[serde(default, deserialize_with = "null_default")]
    pub trusted: Vec<String>,
    /// The ones among them it holds to one way. An `agent-busd` from before one-way links
    /// never says any.
    #[serde(default, deserialize_with = "null_default")]
    pub one_way: Vec<String>,
}

/// Reply from `agent-busd`'s local `reload_trust` queryable.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReloadTrustResponse {
    /// Currently trusted peer host names after reloading `peers/*.json`.
    #[serde(default, deserialize_with = "null_default")]
    pub trusted: Vec<String>,
    /// The ones among them this router now holds to one way (as in [`TrustedPeersResponse`]).
    #[serde(default, deserialize_with = "null_default")]
    pub one_way: Vec<String>,
    /// Live peer TLS links closed because their peer certificate is no longer allowed.
    #[serde(default)]
    pub tls_closed: usize,
    /// Live Data Plane QUIC connections closed because their peer is no longer trusted or renamed.
    #[serde(default)]
    pub dp_closed: usize,
    /// Connect endpoints configured on this router after reloading (hub endpoints on a leaf).
    #[serde(default, deserialize_with = "null_default")]
    pub connect: Vec<String>,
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

// `StreamSockReq` and `StreamOpenReply` live in `agent_dp_wire` and are
// re-exported at the top of this module.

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

        assert_eq!(
            TaskState::ALL,
            &[
                TaskState::Open,
                TaskState::Active,
                TaskState::Blocked,
                TaskState::Done,
                TaskState::Cancelled
            ]
        );
        for kind in TaskKind::ALL {
            assert_eq!(kind.as_str().parse::<TaskKind>().unwrap(), *kind);
        }
        for outcome in TaskOutcome::ALL {
            let json = serde_json::to_string(outcome).unwrap();
            assert_eq!(json, format!("\"{}\"", outcome.as_str()));
            assert_eq!(outcome.as_str().parse::<TaskOutcome>().unwrap(), *outcome);
        }
        for kind in TaskLinkKind::ALL {
            assert_eq!(kind.as_str().parse::<TaskLinkKind>().unwrap(), *kind);
        }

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
            what: CHANGED_TASKS.into(),
            id: "hub-t4".into(),
            at: sample_time(),
        };
        let encoded = serde_json::to_string(&with_id).unwrap();
        assert!(encoded.contains(r#""id":"hub-t4""#));
        assert_eq!(
            serde_json::from_str::<ChangedEvent>(&encoded).unwrap(),
            with_id
        );
    }

    #[test]
    fn task_request_all_actions_round_trip() {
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
                    ..Default::default()
                }))
                .with_from("lead"),
            ),
            (
                "claim",
                TaskRequest::new(TaskAction::Claim(TaskClaimRequest {
                    id: "hub-t13".into(),
                    as_owner: "worker@laptop".into(),
                    expected_version: Some(1),
                    ..Default::default()
                }))
                .with_from("lead"),
            ),
            (
                "update",
                TaskRequest::new(TaskAction::Update(Box::new(TaskUpdateRequest {
                    id: "hub-t13".into(),
                    state: Some(TaskState::Active),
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
                    expected_version: Some(3),
                })),
            ),
            (
                "done",
                TaskRequest::new(TaskAction::Done(TaskDoneRequest {
                    id: "hub-t14".into(),
                    note: "cleanup complete".into(),
                    ..Default::default()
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
                    ..Default::default()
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
        assert!(item_json.get("check_rev").is_none());

        let badged = TaskItem {
            check_rev: "a".repeat(40),
            landed_rev: "b".repeat(40),
            ..item.clone()
        };
        let badged_json: serde_json::Value =
            serde_json::from_str(&serde_json::to_string(&badged).unwrap()).unwrap();
        assert_eq!(badged_json["check_rev"], "a".repeat(40));
        let back: TaskItem = serde_json::from_value(badged_json).unwrap();
        assert_eq!(back.landed_rev, "b".repeat(40));

        let block_reply = TaskBlockReply {
            item_id: "hub-t12".into(),
            state: TaskState::Blocked,
            blocked_reason: "waiting".into(),
        };
        let block_json: serde_json::Value =
            serde_json::from_str(&serde_json::to_string(&block_reply).unwrap()).unwrap();
        assert_eq!(block_json["item_id"], "hub-t12");
        assert_eq!(block_json["state"], "blocked");
        assert_eq!(block_json["blocked_reason"], "waiting");

        let mut meta = BTreeMap::new();
        meta.insert("old".into(), serde_json::json!("open"));
        meta.insert("new".into(), serde_json::json!("active"));
        let note = TaskNote {
            id: 1,
            item_id: "hub-t12".into(),
            kind: TaskNoteKind::Transition,
            author: "worker@laptop".into(),
            body: "claimed".into(),
            meta,
            created_at: t,
        };
        let replies = vec![
            TaskReply::Info(TaskStoreInfo {
                store_host: "hub".into(),
                prefixes: vec!["hub".into()],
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

    #[test]
    fn stream_sock_wire_shapes() {
        let dial = StreamSockReq::Dial {
            host: "hub".into(),
            service: "termd/agents".into(),
        };
        assert_eq!(
            serde_json::to_string(&dial).unwrap(),
            r#"{"op":"dial","host":"hub","service":"termd/agents"}"#
        );
        assert_eq!(
            serde_json::to_string(&StreamSockReq::WatchLinks).unwrap(),
            r#"{"op":"watch_links"}"#
        );
        assert_eq!(
            serde_json::from_str::<StreamSockReq>(r#"{"op":"probe"}"#).unwrap(),
            StreamSockReq::Probe {
                reason: String::new()
            }
        );
        assert_eq!(
            serde_json::to_string(&StreamOpenReply::ok(0)).unwrap(),
            r#"{"ok":true}"#
        );
        assert_eq!(
            serde_json::to_string(&StreamOpenReply::err("not_ready", "down")).unwrap(),
            r#"{"ok":false,"code":"not_ready","message":"down"}"#
        );
    }

    #[test]
    fn symbolic_remote_ops_validate_resolve_and_check_membership() {
        let def = vec![REMOTE_OPS_DEFAULT.to_string()];
        let all = vec![REMOTE_OPS_ALL.to_string()];
        let subset = vec![OP_STATUS.to_string(), OP_DOCTOR.to_string()];
        let empty: Vec<String> = Vec::new();

        assert_eq!(symbolic_remote_ops_mode(&def), Some("default"));
        assert_eq!(symbolic_remote_ops_mode(&all), Some("all"));
        assert_eq!(symbolic_remote_ops_mode(&subset), None);
        assert_eq!(symbolic_remote_ops_mode(&empty), None);

        validate_remote_ops_tokens(&def).unwrap();
        validate_remote_ops_tokens(&all).unwrap();
        validate_remote_ops_tokens(&subset).unwrap();
        validate_remote_ops_tokens(&empty).unwrap();

        assert_eq!(
            validate_remote_ops_tokens(&["default".into(), "fleet".into()]),
            Err(RemoteOpsError::MixedSymbolic("default".into()))
        );
        assert_eq!(
            validate_remote_ops_tokens(&["all".into(), "default".into()]),
            Err(RemoteOpsError::MixedSymbolic("all".into()))
        );
        assert_eq!(
            validate_remote_ops_tokens(&["fleet".into(), "bogus".into()]),
            Err(RemoteOpsError::Unknown(vec!["bogus".into()]))
        );

        assert_eq!(resolve_remote_ops(&def), DEFAULT_REMOTE_OPS);
        assert_eq!(resolve_remote_ops(&all), ALL_OPS);
        assert_eq!(resolve_remote_ops(&subset), subset);
        assert!(resolve_remote_ops(&empty).is_empty());

        assert!(remote_ops_allows(&def, OP_DOCTOR));
        assert!(remote_ops_allows(&all, OP_TASKS));
        assert!(remote_ops_allows(&subset, OP_DOCTOR));
        assert!(!remote_ops_allows(&subset, OP_TASKS));
        assert!(!remote_ops_allows(&empty, OP_STATUS));
    }

    #[test]
    fn reload_trust_response_json_round_trip_and_defaults() {
        assert_eq!(LOCAL_RELOAD_TRUST, "reload_trust");
        assert_eq!(LOCAL_TRUSTED, "trusted");
        let trusted_resp = TrustedPeersResponse {
            trusted: vec!["laptop".into()],
            one_way: vec!["laptop".into()],
        };
        let trusted_json = serde_json::to_string(&trusted_resp).unwrap();
        assert_eq!(
            serde_json::from_str::<TrustedPeersResponse>(&trusted_json).unwrap(),
            trusted_resp
        );
        assert_eq!(
            serde_json::from_str::<TrustedPeersResponse>(r#"{"trusted":null}"#).unwrap(),
            TrustedPeersResponse::default()
        );
        let resp = ReloadTrustResponse {
            trusted: vec!["laptop".into(), "phone".into()],
            one_way: vec!["laptop".into()],
            tls_closed: 1,
            dp_closed: 2,
            connect: vec!["tls/hub.lan:7422".into()],
        };
        let json = serde_json::to_string(&resp).unwrap();
        let back: ReloadTrustResponse = serde_json::from_str(&json).unwrap();
        assert_eq!(back, resp);

        let empty: ReloadTrustResponse = serde_json::from_str("{}").unwrap();
        assert_eq!(empty, ReloadTrustResponse::default());

        let nulls: ReloadTrustResponse =
            serde_json::from_str(r#"{"trusted":null,"connect":null}"#).unwrap();
        assert_eq!(nulls, ReloadTrustResponse::default());
    }
}
