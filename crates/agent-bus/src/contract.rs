//! Subjects, op names, and wire types shared between hosts (`internal/natsbus/contract.go`).

use std::collections::BTreeMap;
use std::fmt;
use std::sync::LazyLock;

use agent_base::gostd::strconv::quote;
use regex::Regex;
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::value::RawValue;

use crate::gotime::Time;

/// Prefixes every v1 subject, so bus permissions can be scoped to it.
pub const SUBJECT_ROOT: &str = "rmux";

// RPC operations a bus serves. Each host's config allowlists which ones
// remote callers may use; OP_KEYS, OP_SPAWN and OP_RESUME are off for remote
// callers by default.
pub const OP_LIST: &str = "list";
pub const OP_STATUS: &str = "status";
pub const OP_CAPTURE: &str = "capture";
pub const OP_SEND: &str = "send";
pub const OP_RESPOND: &str = "respond";
pub const OP_KEYS: &str = "keys";
pub const OP_SPAWN: &str = "spawn";
pub const OP_LOGS: &str = "logs";
pub const OP_RESUME: &str = "resume";
pub const OP_FRICTION: &str = "friction";
pub const OP_FLEET: &str = "fleet";
pub const OP_TEMPLATE: &str = "template";
/// The manager's view of a host (`agent manage view`): read-only.
pub const OP_MANAGE: &str = "manage";
/// A host's roster (`agent roster`): read-only.
pub const OP_ROSTER: &str = "roster";
/// Staging a command for a person in a display terminal (`agent stage`).
pub const OP_STAGE: &str = "stage";
/// An agent's state (`agent state get|list NAME@HOST`): read-only, values
/// redacted.
pub const OP_STATE: &str = "state";
/// A live, read-only view of an agent's terminal (`agent screen NAME@HOST`):
/// termd's own frames, relayed a pull at a time.
pub const OP_SCREEN: &str = "screen";
/// Typing into an agent's terminal, for a view of it (`agent screen
/// NAME@HOST` with a view that types): an input-only termd subscription per
/// session, and taking the terminal to resize it. It changes state.
pub const OP_INPUT: &str = "input";
/// A search of the host's index (`agent index search` on a host with none,
/// or `--host`): read-only. The request and answer are the index's own JSON
/// (`agent_index::remote::{Ask, Answer}`); a host with no index answers
/// `{"indexed": false}`.
pub const OP_INDEX: &str = "index";

/// Bounds an `index` answer: hits are cut to fit, the provenance kept.
pub const MAX_INDEX_REPLY: usize = 512 << 10;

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
    OP_SCREEN,
    OP_INPUT,
    OP_INDEX,
];

/// Ops a bus serves to other hosts unless configured otherwise: every op.
/// `--remote-ops` narrows the list.
pub const DEFAULT_REMOTE_OPS: &[&str] = ALL_OPS;

static NAME_PATTERN: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"^[A-Za-z0-9][A-Za-z0-9_-]*$").unwrap());

static BINARY_PATH_PATTERN: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"^/[A-Za-z0-9._+,@%=/-]*$").unwrap());

pub(crate) fn is_valid_name(s: &str) -> bool {
    NAME_PATTERN.is_match(s)
}

/// Reports whether `host` can be used as a host name on the bus.
pub fn validate_host(host: &str) -> anyhow::Result<()> {
    if !is_valid_name(host) {
        anyhow::bail!(
            "invalid host name {}: use letters, digits, '-' and '_'",
            quote(host)
        );
    }
    Ok(())
}

/// Reports whether `name` can be used as an agent name on the bus.
pub fn validate_agent(name: &str) -> anyhow::Result<()> {
    if !is_valid_name(name) {
        anyhow::bail!("invalid agent name {}", quote(name));
    }
    Ok(())
}

// Subjects are Zenoh key expressions: `/`-separated chunks, `*` matching one chunk and `**`
// any number. Replies travel back on the query's own path, so there are no inboxes.

/// The legacy key of `op` on `host`, `rmux/<host>/rpc/<op>`: a call there names no caller, so
/// the serving host can't verify who asks. Hosts still serve it, and callers fall back to it
/// when [`subject_rpc_from`] is unanswered (an older host or hub).
// TODO(verified-caller): remove the legacy key, its queryables, its ACL rules and the
// fallback one release after branch verified-caller.
pub fn subject_rpc(host: &str, op: &str) -> String {
    format!("{SUBJECT_ROOT}/{host}/rpc/{op}")
}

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

/// The caller a call's key names: `Some` with the host chunk of
/// `rmux/<host>/rpc/<op>/<caller>`, `None` for the legacy `rmux/<host>/rpc/<op>`. A last chunk
/// that isn't a host name is an error: it is never a verified host.
pub fn rpc_caller_of(key: &str) -> anyhow::Result<Option<&str>> {
    let mut parts = key.split('/');
    let (Some(SUBJECT_ROOT), Some(_host), Some("rpc"), Some(_op)) =
        (parts.next(), parts.next(), parts.next(), parts.next())
    else {
        anyhow::bail!("{} isn't a call's key", quote(key));
    };
    let caller = parts.next();
    if parts.next().is_some() {
        anyhow::bail!("{} isn't a call's key", quote(key));
    }
    match caller {
        None => Ok(None),
        Some(c) => {
            validate_host(c).map_err(|e| anyhow::anyhow!("the caller in {}: {e}", quote(key)))?;
            Ok(Some(c))
        }
    }
}

/// How a log or a display marks a caller's host that nobody checked (a call on the legacy
/// key): `laptop (host not verified)`.
pub const HOST_NOT_VERIFIED: &str = "(host not verified)";

/// Who called an op, as the serving host's bus knows it: handlers read it from their
/// [`crate::Context`] ([`crate::Context::caller`]).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Caller {
    /// The caller's host, verified: the call's key named it ([`subject_rpc_from`]), and the
    /// access-control lists let a host call only with its own name. A call through the hub is
    /// as verified as the hub, which is trusted as the router. `None`: a call on the legacy
    /// key ([`subject_rpc`]), from an older host or through an older hub, whose host nobody
    /// checked.
    pub host: Option<String>,
}

impl Caller {
    /// A caller whose host the bus verified.
    pub fn verified(host: impl Into<String>) -> Self {
        Self {
            host: Some(host.into()),
        }
    }

    /// A caller on the legacy key: its host is what it claims.
    pub fn unverified() -> Self {
        Self { host: None }
    }

    /// How a log or a display names the caller's host, given the host its request claims:
    /// the verified host, or the claimed one marked [`HOST_NOT_VERIFIED`].
    pub fn show_host(&self, claimed: &str) -> String {
        match (&self.host, claimed.is_empty()) {
            (Some(h), _) => h.clone(),
            (None, true) => HOST_NOT_VERIFIED.to_string(),
            (None, false) => format!("{claimed} {HOST_NOT_VERIFIED}"),
        }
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

pub(crate) fn is_zero_usize(n: &usize) -> bool {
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

fn raw_value_present<'de, D>(d: D) -> Result<Option<Box<RawValue>>, D::Error>
where
    D: Deserializer<'de>,
{
    let raw = Box::<RawValue>::deserialize(d)?;
    Ok(Some(raw))
}

/// Wraps every RPC reply. `error` is set when the op failed; `data` holds the
/// op's response type otherwise (absent for ops with no data).
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct RPCResponse {
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub error: String,
    #[serde(
        default,
        deserialize_with = "raw_value_present",
        skip_serializing_if = "Option::is_none"
    )]
    pub data: Option<Box<RawValue>>,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ListRequest {
    /// Also send the host's newest message lines ([`ListResponse::messages`]),
    /// which only `agent export` reads. A host that predates them ignores
    /// it and sends none.
    #[serde(default, skip_serializing_if = "is_false")]
    pub messages: bool,
}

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

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct CaptureResponse {
    #[serde(default, deserialize_with = "null_default")]
    pub output: String,
    /// The screen as cells, when the request asked for `grid` and this host's termd has grid
    /// capture. The asker draws it itself, so no escape sequence from this host is printed there.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub grid: Option<g3d_wire::CaptureGridReply>,
}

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
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub effort: String,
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
}

pub const MAX_LOGS_REPLY: usize = 512 << 10;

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
}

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

/// `screen` actions: open a stream, pull its next frames, close it.
pub const SCREEN_OPEN: &str = "open";
pub const SCREEN_NEXT: &str = "next";
pub const SCREEN_CLOSE: &str = "close";
pub const SCREEN_ACTIONS: &[&str] = &[SCREEN_OPEN, SCREEN_NEXT, SCREEN_CLOSE];

/// The most a `screen` `next` reply carries, and what it carries when the
/// request names no `max_bytes` (a single termd frame larger than this still
/// goes whole, alone).
pub const MAX_SCREEN_BYTES: usize = 256 << 10;
/// The most `screen` streams a host serves at once; it refuses one more.
pub const MAX_SCREEN_STREAMS: usize = 16;
/// How long a `next` waits for a frame before answering with none.
pub const SCREEN_POLL: std::time::Duration = std::time::Duration::from_secs(20);
/// A stream no `next` pulls for this long closes itself.
pub const SCREEN_IDLE: std::time::Duration = std::time::Duration::from_secs(60);

/// Asks for a `screen` action. `open` names `agent` (and `history_rows`, the
/// scrollback rows to put before the screen in the first repaint); `next`
/// and `close` name the `stream` `open` returned, and `next` the most bytes
/// it wants (`max_bytes`, 0 for [`MAX_SCREEN_BYTES`], which also caps it).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ScreenRequest {
    #[serde(default, deserialize_with = "null_default")]
    pub action: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub agent: String,
    #[serde(default, skip_serializing_if = "is_zero_u32")]
    pub history_rows: u32,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub stream: String,
    #[serde(default, skip_serializing_if = "is_zero_usize")]
    pub max_bytes: usize,
}

/// A `screen` `open` reply: the stream to pull, and the fields of termd's
/// own `subscribe` reply (the terminal's handle, which every frame carries,
/// its size, and the output position its first repaint is drawn at).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ScreenOpened {
    #[serde(default, deserialize_with = "null_default")]
    pub stream: String,
    #[serde(default)]
    pub handle: u32,
    #[serde(default)]
    pub cols: u16,
    #[serde(default)]
    pub rows: u16,
    #[serde(default)]
    pub seq: u64,
}

/// A `screen` `next` reply's Zenoh attachment. The reply's payload is termd's
/// frames, whole and in order, as termd sent them (12-byte headers included);
/// this says what they hold: `seq`, where output continues after them;
/// `lagged`, termd resynced the stream (a `lagged` event and a fresh repaint
/// are among them); `closed`, the terminal is gone and so is the stream. An
/// `error` means no frames: the stream failed (with `closed`, it is gone).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ScreenAttachment {
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub stream: String,
    #[serde(default)]
    pub seq: u64,
    #[serde(default, skip_serializing_if = "is_false")]
    pub lagged: bool,
    #[serde(default, skip_serializing_if = "is_false")]
    pub closed: bool,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub error: String,
}

/// What a `screen` `next` pulled: termd's frames (`frames`, whole, as termd
/// sent them; empty when none came within [`SCREEN_POLL`]), and what they
/// hold ([`ScreenAttachment`]'s fields).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ScreenFrames {
    pub frames: Vec<u8>,
    pub seq: u64,
    pub lagged: bool,
    pub closed: bool,
}

/// `input` actions: open a session, send a batch of input, take the terminal
/// (become its owner), resize it, release it, close the session.
pub const INPUT_OPEN: &str = "open";
pub const INPUT_SEND: &str = "send";
pub const INPUT_TAKE: &str = "take";
pub const INPUT_RESIZE: &str = "resize";
pub const INPUT_RELEASE: &str = "release";
pub const INPUT_CLOSE: &str = "close";
pub const INPUT_ACTIONS: &[&str] = &[
    INPUT_OPEN,
    INPUT_SEND,
    INPUT_TAKE,
    INPUT_RESIZE,
    INPUT_RELEASE,
    INPUT_CLOSE,
];

/// The most `input` sessions a host serves at once; it refuses one more.
pub const MAX_INPUT_SESSIONS: usize = 16;
/// A session nothing sends, takes or resizes on for this long closes itself
/// (letting go of a take, its size put back).
pub const INPUT_IDLE: std::time::Duration = std::time::Duration::from_secs(60);
/// The most bytes one `send` carries: its bytes (decoded), key text and paste
/// text together.
pub const MAX_INPUT_BATCH: usize = 64 << 10;

/// Asks for an `input` action. `open` names `agent`, and `from`, who asks
/// (`name@host`, `user@host` for a person; recorded in the host's command
/// log); every other action names the `session` `open` returned. `send`
/// carries `seq` (applied once per session) and `items`; `take` the size to
/// set (`cols`, `rows`; 0 keeps a side) and `force` (take it from another
/// owner); `resize` the size.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct InputRequest {
    #[serde(default, deserialize_with = "null_default")]
    pub action: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub agent: String,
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
    pub session: String,
    #[serde(default, skip_serializing_if = "is_zero_u64")]
    pub seq: u64,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "Vec::is_empty"
    )]
    pub items: Vec<InputItem>,
    #[serde(default, skip_serializing_if = "is_zero_u16")]
    pub cols: u16,
    #[serde(default, skip_serializing_if = "is_zero_u16")]
    pub rows: u16,
    #[serde(default, skip_serializing_if = "is_false")]
    pub force: bool,
}

/// One item of a `send`: exactly one of `bytes` (base64, standard alphabet
/// with padding: what a terminal sends, written as termd's `INPUT`), `key`
/// (a key event termd encodes in the program's modes) or `paste` (text termd
/// frames as a paste; `allow_unsafe` answers its paste protection).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct InputItem {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bytes: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub key: Option<InputKey>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub paste: Option<String>,
    #[serde(default, skip_serializing_if = "is_false")]
    pub allow_unsafe: bool,
}

/// The most items one `input` `send` carries.
pub const MAX_INPUT_ITEMS: usize = 4096;

impl InputItem {
    /// Bytes to type, as a terminal sends them.
    pub fn of_bytes(b: &[u8]) -> Self {
        use base64::Engine as _;
        Self {
            bytes: Some(base64::engine::general_purpose::STANDARD.encode(b)),
            ..Default::default()
        }
    }

    /// `bytes`, decoded; `None` for a key or a paste.
    pub fn decoded(&self) -> anyhow::Result<Option<Vec<u8>>> {
        use base64::Engine as _;
        match &self.bytes {
            None => Ok(None),
            Some(b) => base64::engine::general_purpose::STANDARD
                .decode(b)
                .map(Some)
                .map_err(|e| anyhow::anyhow!("an input item's bytes aren't base64: {e}")),
        }
    }

    /// Checks the item is exactly one thing; returns what it counts against
    /// [`MAX_INPUT_BATCH`].
    pub fn check(&self) -> anyhow::Result<usize> {
        let set = [
            self.bytes.is_some(),
            self.key.is_some(),
            self.paste.is_some(),
        ];
        if set.iter().filter(|s| **s).count() != 1 {
            anyhow::bail!("an input item must have exactly one of bytes, key and paste");
        }
        if self.allow_unsafe && self.paste.is_none() {
            anyhow::bail!("an input item's allow_unsafe goes with a paste only");
        }
        if let Some(b) = self.decoded()? {
            return Ok(b.len());
        }
        if let Some(k) = &self.key {
            return Ok(k.code.len()
                + k.key.len()
                + k.text.len()
                + k.mods.iter().map(String::len).sum::<usize>());
        }
        Ok(self.paste.as_deref().map_or(0, str::len))
    }
}

/// A key event, as termd's `key` takes it (W3C `KeyboardEvent` fields), for
/// the session's terminal.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct InputKey {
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
    pub key: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "Vec::is_empty"
    )]
    pub mods: Vec<String>,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub text: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub action: Option<g3d_wire::KeyAction>,
    #[serde(default, skip_serializing_if = "g3d_wire::OptionAsAlt::is_auto")]
    pub option_as_alt: g3d_wire::OptionAsAlt,
}

impl InputKey {
    /// The key as termd's `key` request, for terminal `handle`.
    pub fn to_wire(&self, handle: u32) -> g3d_wire::Key {
        g3d_wire::Key {
            handle,
            code: self.code.clone(),
            key: self.key.clone(),
            mods: self.mods.clone(),
            text: self.text.clone(),
            action: self.action,
            option_as_alt: self.option_as_alt,
        }
    }

    /// The key event termd's `key` request (from a view) describes.
    pub fn from_wire(k: &g3d_wire::Key) -> Self {
        Self {
            code: k.code.clone(),
            key: k.key.clone(),
            mods: k.mods.clone(),
            text: k.text.clone(),
            action: k.action,
            option_as_alt: k.option_as_alt,
        }
    }
}

/// An `input` `open` reply: the session, and the terminal's handle and size.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct InputOpened {
    #[serde(default, deserialize_with = "null_default")]
    pub session: String,
    #[serde(default)]
    pub handle: u32,
    #[serde(default)]
    pub cols: u16,
    #[serde(default)]
    pub rows: u16,
}

/// An `input` `send` reply: the `seq` it answers; the bytes termd wrote for
/// each item applied, in order; `duplicate`, the seq was applied before (so
/// nothing was now; for the session's last seq, the answer is that one's);
/// `failed`, the item termd refused (the items after it weren't sent); and
/// `owner`, whether the session owns the terminal now (someone else's take
/// ends that; a take whose answer was lost may have begun it). `owner` is
/// absent from a host that doesn't say: unknown.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct InputSent {
    #[serde(default)]
    pub seq: u64,
    #[serde(default, deserialize_with = "null_default")]
    pub written: Vec<u64>,
    #[serde(default, skip_serializing_if = "is_false")]
    pub duplicate: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub failed: Option<InputFailed>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owner: Option<bool>,
}

/// The item of a `send` that wasn't applied: its index in `items`, and
/// termd's error code and message (`restart`: termd dropped the connection
/// under it, and it isn't sent again; `timeout`: termd didn't answer).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct InputFailed {
    #[serde(default)]
    pub item: usize,
    #[serde(default, deserialize_with = "null_default")]
    pub code: String,
    #[serde(default, deserialize_with = "null_default")]
    pub message: String,
}

/// An `input` `take`, `resize` or `release` reply: the terminal's size after.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct InputSize {
    #[serde(default)]
    pub cols: u16,
    #[serde(default)]
    pub rows: u16,
}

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

pub const FRICTION_GET: &str = "get";
pub const FRICTION_LINK: &str = "link";
pub const FRICTION_UNLINK: &str = "unlink";
pub const FRICTION_RESOLVE: &str = "resolve";

pub const FRICTION_ACTIONS: &[&str] = &[
    FRICTION_GET,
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
}

/// Published on `subject_status` whenever an agent's reported status is recorded.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct StatusEvent {
    #[serde(default, deserialize_with = "null_default")]
    pub host: String,
    #[serde(default, deserialize_with = "null_default")]
    pub agent: String,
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
    pub at: Time,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "Vec::is_empty"
    )]
    pub delivered_ids: Vec<i64>,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "Vec::is_empty"
    )]
    pub superseded_ids: Vec<i64>,
}

/// An [`AgentChangeEvent`]'s `change`: spawn (or resume, or revive) opened a run.
pub const AGENT_CHANGE_SPAWNED: &str = "spawned";
/// An [`AgentChangeEvent`]'s `change`: cleanup (or a failed spawn) deleted the record, or
/// a resume or revive closed its run before opening the next.
pub const AGENT_CHANGE_REMOVED: &str = "removed";

/// Published on [`subject_lifecycle`] when the store records an agent's spawned or removed
/// event, after it commits.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct AgentChangeEvent {
    #[serde(default, deserialize_with = "null_default")]
    pub host: String,
    #[serde(default, deserialize_with = "null_default")]
    pub agent: String,
    /// [`AGENT_CHANGE_SPAWNED`] or [`AGENT_CHANGE_REMOVED`].
    #[serde(default, deserialize_with = "null_default")]
    pub change: String,
    #[serde(default)]
    pub at: Time,
}

/// Published on [`subject_session`] when the global Claude hook records a session's report
/// for SessionStart, UserPromptSubmit, Stop, SessionEnd or Notification.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct SessionEvent {
    #[serde(default, deserialize_with = "null_default")]
    pub host: String,
    /// `claude` (the only harness whose sessions are published).
    #[serde(default, deserialize_with = "null_default")]
    pub harness: String,
    #[serde(default, deserialize_with = "null_default")]
    pub session_id: String,
    /// The hook event (SessionStart, Stop, ...).
    #[serde(default, deserialize_with = "null_default")]
    pub event: String,
    /// The status the session report records ("" for an event that records none).
    #[serde(default, deserialize_with = "null_default")]
    pub status: String,
    /// The agent that owns the session; absent for a session no agent owns.
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub agent: String,
    #[serde(default)]
    pub at: Time,
}

/// A [`ChangedEvent`]'s `what`: friction entries, votes or links.
pub const CHANGED_FRICTION: &str = "friction";
/// A [`ChangedEvent`]'s `what`: the roster (entries, notes, saved picks).
pub const CHANGED_ROSTER: &str = "roster";
/// A [`ChangedEvent`]'s `what`: a command log row of a command that changes something.
pub const CHANGED_HISTORY: &str = "history";

/// Published on [`subject_changed`] when a part of a host's store changed: re-read it.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ChangedEvent {
    #[serde(default, deserialize_with = "null_default")]
    pub host: String,
    /// [`CHANGED_FRICTION`], [`CHANGED_ROSTER`] or [`CHANGED_HISTORY`].
    #[serde(default, deserialize_with = "null_default")]
    pub what: String,
    #[serde(default)]
    pub at: Time,
}

/// Published on `subject_focus` whenever a host's focused agent changes.
/// `agent` `""` means nothing has focus (`agent focus --clear`).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct FocusEvent {
    #[serde(default, deserialize_with = "null_default")]
    pub host: String,
    #[serde(default, deserialize_with = "null_default")]
    pub agent: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub session: String,
    #[serde(default, skip_serializing_if = "Time::is_zero")]
    pub at: Time,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub by: String,
}

/// `type` of a [`MessageLine`].
pub const LINE_MESSAGE: &str = "message";

// A message line's `state`.
/// Typed into the agent's terminal.
pub const MESSAGE_TYPED: &str = "typed";
/// Held for a busy agent.
pub const MESSAGE_HELD: &str = "held";
/// A held message handed over: by a hook, the deliverer, `agent deliver`,
/// `agent watch`, or typed ahead of a later send.
pub const MESSAGE_DELIVERED: &str = "delivered";
/// Typed, but its Enter didn't submit it (`agent status` shows `unsent:`).
pub const MESSAGE_UNSENT: &str = "unsent";

// A message line's `via`.
/// Sent on the recording host.
pub const VIA_LOCAL: &str = "local";
/// Sent from another host, over the bus.
pub const VIA_BUS: &str = "bus";

/// How many of its newest message lines a host gives in its `list` reply,
/// and `agent export`'s snapshot has of this host's.
pub const MESSAGE_LINES_KEPT: usize = 50;

/// MESSAGE_PREVIEW_CHARS bounds a message line's `preview`, in characters.
pub const MESSAGE_PREVIEW_CHARS: usize = 120;

/// One step of a message to one of a host's agents, as the receiving host
/// records it: `agent export`'s message line, published on
/// [`subject_message`] and carried by the `list` reply. `msg` is
/// `"<recording host>:<n>"`, the same for every line of one message (a held
/// line, then a delivered one). `id` is the recording host's agent event id.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct MessageLine {
    /// `"message"`
    #[serde(rename = "type", default, deserialize_with = "null_default")]
    pub r#type: String,
    #[serde(default)]
    pub id: i64,
    #[serde(default, deserialize_with = "null_default")]
    pub msg: String,
    /// The host it was sent from.
    #[serde(default, deserialize_with = "null_default")]
    pub origin: String,
    /// As its `[from ...]` tag says: `name@host`, `person@host` or
    /// `claude-session@host`.
    #[serde(default, deserialize_with = "null_default")]
    pub from: String,
    /// `name@host`: the agent it was for, on the recording host.
    #[serde(default, deserialize_with = "null_default")]
    pub to: String,
    #[serde(default)]
    pub at: Time,
    /// [`MESSAGE_TYPED`], [`MESSAGE_HELD`], [`MESSAGE_DELIVERED`] or
    /// [`MESSAGE_UNSENT`].
    #[serde(default, deserialize_with = "null_default")]
    pub state: String,
    /// [`VIA_LOCAL`] or [`VIA_BUS`].
    #[serde(default, deserialize_with = "null_default")]
    pub via: String,
    /// The message's first [`MESSAGE_PREVIEW_CHARS`] characters, after its
    /// `[from ...]` tag, stripped of terminal control sequences.
    #[serde(default, deserialize_with = "null_default")]
    pub preview: String,
}

impl MessageLine {
    /// The host that recorded it: `msg`'s part before its `:`.
    pub fn host(&self) -> &str {
        self.msg.split_once(':').map_or("", |(h, _)| h)
    }
}

/// Request payload for `OP_FLEET` (`rmux/<host>/rpc/fleet`).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct FleetRequest {
    #[serde(default, skip_serializing_if = "is_false")]
    pub report: bool,
}

/// Combined cross-host fleet document (`agent fleet --json`).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct FleetView {
    #[serde(default)]
    pub at: Time,
    #[serde(default, deserialize_with = "null_default")]
    pub hosts: Vec<FleetHost>,
}

/// One host's fleet snapshot (`OP_FLEET` reply and element of [`FleetView`]).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct FleetHost {
    #[serde(default, deserialize_with = "null_default")]
    pub host: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub build: String,
    #[serde(default)]
    pub reachable: bool,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub error: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "Vec::is_empty"
    )]
    pub agents: Vec<FleetAgent>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub focus: Option<FocusEvent>,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "Vec::is_empty"
    )]
    pub jobs: Vec<FleetJob>,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "Vec::is_empty"
    )]
    pub handoffs: Vec<FleetHandoff>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub friction: Option<FleetFriction>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub report: Option<FleetReport>,
    /// The host's open findings (`agent findings`), oldest first; absent
    /// from a host on an older `agent`.
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "Vec::is_empty"
    )]
    pub findings: Vec<FleetFinding>,
}

/// One open finding in a [`FleetHost`].
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct FleetFinding {
    #[serde(default)]
    pub id: i64,
    /// The directory it is about; "" for the machine.
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub project: String,
    #[serde(default, deserialize_with = "null_default")]
    pub kind: String,
    #[serde(default, deserialize_with = "null_default")]
    pub summary: String,
    /// The agent it was routed to; "" while it waits for one.
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub owner: String,
}

/// One agent in a [`FleetHost`].
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct FleetAgent {
    #[serde(default, deserialize_with = "null_default")]
    pub name: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub session: String,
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
    #[serde(default, skip_serializing_if = "Time::is_zero")]
    pub since: Time,
    #[serde(default, skip_serializing_if = "is_zero_i64")]
    pub held: i64,
    #[serde(default, skip_serializing_if = "Time::is_zero")]
    pub oldest_held: Time,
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
    pub session_name: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub cwd: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "Vec::is_empty"
    )]
    pub flags: Vec<String>,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "Vec::is_empty"
    )]
    pub children: Vec<FleetAgent>,
}

/// A running `agent run` job in [`FleetHost`].
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct FleetJob {
    #[serde(default)]
    pub id: i64,
    #[serde(default, deserialize_with = "null_default")]
    pub script: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub by: String,
    #[serde(default, skip_serializing_if = "Time::is_zero")]
    pub started_at: Time,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub unit: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub memory_max: String,
}

/// A handoff document older than its repo's latest commit in [`FleetHost`].
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct FleetHandoff {
    #[serde(default, deserialize_with = "null_default")]
    pub agent: String,
    #[serde(default, deserialize_with = "null_default")]
    pub path: String,
    #[serde(default, skip_serializing_if = "Time::is_zero")]
    pub doc_at: Time,
    #[serde(default, skip_serializing_if = "Time::is_zero")]
    pub commit_at: Time,
}

/// Open friction summary in [`FleetHost`].
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct FleetFriction {
    #[serde(default)]
    pub open: i64,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "BTreeMap::is_empty"
    )]
    pub by_kind: BTreeMap<String, i64>,
}

/// Baseline metrics returned when `FleetRequest { report: true }` is set.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct FleetReport {
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "BTreeMap::is_empty"
    )]
    pub agents_by_status: BTreeMap<String, i64>,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "BTreeMap::is_empty"
    )]
    pub agents_by_backend: BTreeMap<String, i64>,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "BTreeMap::is_empty"
    )]
    pub sessions_7d_by_harness: BTreeMap<String, i64>,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "BTreeMap::is_empty"
    )]
    pub messages_per_day_7d: BTreeMap<String, i64>,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "BTreeMap::is_empty"
    )]
    pub friction_open_by_kind: BTreeMap<String, i64>,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "BTreeMap::is_empty"
    )]
    pub friction_resolved_by_kind: BTreeMap<String, i64>,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "Vec::is_empty"
    )]
    pub long_sessions: Vec<FleetLongSession>,
}

/// A session running longer than 3 days in [`FleetReport`].
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct FleetLongSession {
    #[serde(default, deserialize_with = "null_default")]
    pub agent: String,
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
    pub backend: String,
    #[serde(default, skip_serializing_if = "Time::is_zero")]
    pub started_at: Time,
    #[serde(default)]
    pub compactions: i64,
}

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

/// Request payload for `OP_TEMPLATE` (`rmux/<host>/rpc/template`).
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

/// Request payload for [`OP_STAGE`] (`rmux/<host>/rpc/stage`).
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

/// Sentinel error meaning no bus is running on this host.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("no agent bus running on this host (start one with `agent bus start`)")]
pub struct ErrNoBus;

/// Reports whether `err` is, or wraps, [`ErrNoBus`].
pub fn is_no_bus(err: &anyhow::Error) -> bool {
    err.chain().any(|e| e.downcast_ref::<ErrNoBus>().is_some())
}
