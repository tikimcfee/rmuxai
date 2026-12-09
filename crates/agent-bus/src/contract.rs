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
/// or `--host`), or a show, tree or related of one of its ids: read-only.
/// The request and answer are the index's own JSON
/// (`agent_index::remote::{Ask, Answer}`, or `{ViewAsk, ViewAnswer}`, which
/// names its `ask`); a host with no index answers `{"indexed": false}`.
pub const OP_INDEX: &str = "index";
/// Fleet task and decision store (`docs/TASKS.md`): served only by hosts with
/// the task store role enabled (which also advertise `rmux/<host>/serves/tasks`).
pub const OP_TASKS: &str = "tasks";
/// Centralized practice store snapshot sync: served only by hosts with a
/// configured practice store source (which also advertise
/// `rmux/<host>/serves/practice`).
pub const OP_PRACTICE: &str = "practice";
/// Cleaning up an agent (`agent cleanup NAME@HOST`): the host runs its own
/// cleanup for that name, with its own refusals. It stops a session.
pub const OP_CLEANUP: &str = "cleanup";
/// Reviving an ended agent (`agent revive NAME@HOST`): continues its last
/// session (or takes over a CLI already running in its pane) and re-briefs it
/// from its handoff doc.
pub const OP_REVIVE: &str = "revive";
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
    OP_SCREEN,
    OP_INPUT,
    OP_INDEX,
    OP_TASKS,
    OP_PRACTICE,
    OP_CLEANUP,
    OP_REVIVE,
    OP_RESTART,
    OP_STREAM,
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

/// The liveliness token a remote viewer holds for its `screen`/`input` streams on `host`
/// (`"*"` for every host or every viewer id): `rmux/<host>/view/<id>`. Only `host` may hold
/// its own, as with [`subject_alive`]; serving hosts watch it and reap matching streams and
/// input sessions immediately on DELETE.
pub fn subject_view(host: &str, id: &str) -> String {
    format!("{SUBJECT_ROOT}/{host}/view/{id}")
}

/// Validates a viewer liveliness token `<id>` chunk (`1..=64` ASCII letters, digits, `-`, `_`).
pub fn validate_viewer_id(id: &str) -> anyhow::Result<()> {
    let ok = !id.is_empty()
        && id.len() <= 64
        && id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_');
    if !ok {
        anyhow::bail!(
            "invalid viewer id {}: must be 1 to 64 bytes of [A-Za-z0-9_-]",
            quote(id)
        );
    }
    Ok(())
}

/// Splits a viewer liveliness key `rmux/<host>/view/<id>` into `(host, id)`, or `None` if
/// `key` doesn't match that shape with a valid host and viewer id.
pub fn view_key_parts(key: &str) -> Option<(&str, &str)> {
    let mut parts = key.split('/');
    let (Some(SUBJECT_ROOT), Some(host), Some("view"), Some(id), None) = (
        parts.next(),
        parts.next(),
        parts.next(),
        parts.next(),
        parts.next(),
    ) else {
        return None;
    };
    (is_valid_name(host) && validate_viewer_id(id).is_ok()).then_some((host, id))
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
    if id.is_empty() || id.chars().any(|c| c.is_control()) {
        anyhow::bail!("invalid task id {id:?}: expected <host>-t<n>");
    }
    let Some((prefix, num_str)) = id.rsplit_once("-t") else {
        anyhow::bail!("invalid task id {id:?}: expected <host>-t<n>");
    };
    if prefix.is_empty() || num_str.is_empty() {
        anyhow::bail!("invalid task id {id:?}: expected <host>-t<n>");
    }
    validate_host(prefix)?;
    if num_str.starts_with('0') || !num_str.bytes().all(|b| b.is_ascii_digit()) {
        anyhow::bail!("invalid task id {id:?}: sequence must be a positive integer");
    }
    let seq: i64 = num_str
        .parse()
        .map_err(|_| anyhow::anyhow!("invalid task id {id:?}: sequence out of range"))?;
    if seq <= 0 {
        anyhow::bail!("invalid task id {id:?}: sequence must be positive");
    }
    Ok((prefix, seq))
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

/// `screen` actions: open a stream, pull its next frames, adjust its
/// scrollback view, request a fresh repaint, close it, or list live terminals
/// in a namespace.
pub const SCREEN_OPEN: &str = "open";
pub const SCREEN_NEXT: &str = "next";
pub const SCREEN_CLOSE: &str = "close";
pub const SCREEN_LIST: &str = "list";
pub const SCREEN_VIEW: &str = "view";
pub const SCREEN_REPAINT: &str = "repaint";
pub const SCREEN_ACTIONS: &[&str] = &[
    SCREEN_OPEN,
    SCREEN_NEXT,
    SCREEN_CLOSE,
    SCREEN_LIST,
    SCREEN_VIEW,
    SCREEN_REPAINT,
];

/// The most a `screen` `next` reply carries, and what it carries when the
/// request names no `max_bytes` (a single termd frame larger than this still
/// goes whole, alone).
pub const MAX_SCREEN_BYTES: usize = 256 << 10;
/// The most `screen` streams a host serves at once; it refuses one more.
pub const MAX_SCREEN_STREAMS: usize = 48;
/// How long a `next` waits for a frame before answering with none.
pub const SCREEN_POLL: std::time::Duration = std::time::Duration::from_secs(20);
/// A stream no `next` pulls for this long closes itself (for older callers
/// that name no viewer liveliness token).
pub const SCREEN_IDLE: std::time::Duration = std::time::Duration::from_secs(60);

/// Asks for a `screen` action.
/// - `open`: exclusively either legacy `agent` OR generic `ns` + `terminal`
///   (with `history_rows` scrollback rows in the first repaint, and optional
///   `viewer` token id under `rmux/<caller>/view/<id>`).
/// - `next`: names `stream` and `max_bytes` (0 for [`MAX_SCREEN_BYTES`]).
/// - `view`: names `stream`, plus `delta` and/or `live` (per-stream scrollback).
/// - `repaint`: names `stream` (and optional `history_rows`, 0 for none).
/// - `close`: names `stream`.
/// - `list`: names `ns` (one namespace, or `"*"` across live termd sockets).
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
    pub terminal: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub viewer: String,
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
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub delta: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub live: Option<bool>,
}

/// A `screen` `open` reply: the stream to pull, the fields of termd's own
/// `subscribe` reply (the terminal's handle, which every frame carries, its
/// size, and the output position its first repaint is drawn at), the
/// namespace's `instance` and `generation` from termd's `WELCOME`, and
/// `watched` (true when the serving host is watching the caller's viewer
/// liveliness token instead of using the 60s idle reaper).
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
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub instance: String,
    #[serde(default, skip_serializing_if = "is_zero_u64")]
    pub generation: u64,
    #[serde(default, skip_serializing_if = "is_false")]
    pub watched: bool,
}

/// One live terminal reported by `screen` `list`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ScreenTerminal {
    #[serde(default, deserialize_with = "null_default")]
    pub ns: String,
    #[serde(default, deserialize_with = "null_default")]
    pub id: String,
    #[serde(default, skip_serializing_if = "is_zero_u32")]
    pub handle: u32,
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
    pub cwd: String,
    #[serde(default)]
    pub cols: u16,
    #[serde(default)]
    pub rows: u16,
    #[serde(default, skip_serializing_if = "is_zero_u64")]
    pub created_at: u64,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub instance: String,
    #[serde(default, skip_serializing_if = "is_zero_u64")]
    pub generation: u64,
}

/// A `screen` `list` reply: live terminals found in the requested namespace
/// (or across every allowed live termd socket for `"*"`), sorted by `(ns, id)`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ScreenList {
    #[serde(default, deserialize_with = "null_default")]
    pub terminals: Vec<ScreenTerminal>,
}

/// A `screen` `view` reply: the stream's new scrollback offset (0 = live) and
/// deepest available offset.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ScreenView {
    #[serde(default)]
    pub offset: u64,
    #[serde(default)]
    pub max: u64,
}

/// A `screen` `next` reply's Zenoh attachment. The reply's payload is termd's
/// frames, whole and in order, as termd sent them (12-byte headers included);
/// this says what they hold: `seq`, where output continues after them;
/// `lagged`, termd resynced the stream (a `lagged` event and a fresh repaint
/// are among them); `closed`, the terminal is gone and so is the stream;
/// `generation`, termd's brain generation for these frames (absent from older
/// hosts: 0). A larger one than the stream opened with means termd's engine
/// restarted in the same namespace instance and the host's relay rode it:
/// these frames start with the new subscription's repaint. An `error` means
/// no frames: the stream failed (with `closed`, it is gone).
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
    #[serde(default, skip_serializing_if = "is_zero_u64")]
    pub generation: u64,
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
    pub generation: u64,
}

/// `input` actions: open a session, send a batch of input, take the terminal
/// (become its owner), resize it, release it, record advisory viewport, close
/// the session.
pub const INPUT_OPEN: &str = "open";
pub const INPUT_SEND: &str = "send";
pub const INPUT_TAKE: &str = "take";
pub const INPUT_RESIZE: &str = "resize";
pub const INPUT_RELEASE: &str = "release";
pub const INPUT_VIEWPORT: &str = "viewport";
pub const INPUT_CLOSE: &str = "close";
pub const INPUT_ACTIONS: &[&str] = &[
    INPUT_OPEN,
    INPUT_SEND,
    INPUT_TAKE,
    INPUT_RESIZE,
    INPUT_RELEASE,
    INPUT_VIEWPORT,
    INPUT_CLOSE,
];

/// Maximum UTF-8 byte length of a `lease` recall token or owner `client` name.
pub const MAX_INPUT_LEASE_BYTES: usize = 128;
/// Maximum valid terminal dimension (`cols` or `rows`) on `input` ops.
pub const MAX_INPUT_DIM: u16 = 4096;

/// The most `input` sessions a host serves at once; it refuses one more.
pub const MAX_INPUT_SESSIONS: usize = 48;
/// A session nothing sends, takes or resizes on for this long closes itself
/// (letting go of a take, its size put back; for older callers that name no
/// viewer liveliness token).
pub const INPUT_IDLE: std::time::Duration = std::time::Duration::from_secs(60);
/// The most bytes one `send` carries: its bytes (decoded), key text, paste
/// text, and mouse events together.
pub const MAX_INPUT_BATCH: usize = 64 << 10;

/// Explicit terminal dimensions (`cols` x `rows`, each `1..=4096`) for
/// `input` `open`'s advisory `viewport` and `release`'s `restore`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct InputDims {
    #[serde(default)]
    pub cols: u16,
    #[serde(default)]
    pub rows: u16,
}

/// Who currently owns a terminal when a vacant-only `input` `take` is refused
/// (`owned`). Mirrors `g3d_wire::OwnerInfo`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct InputOwner {
    #[serde(default)]
    pub conn: u64,
    #[serde(default, deserialize_with = "null_default")]
    pub client: String,
    #[serde(default)]
    pub transient: bool,
}

/// Structured `owned` refusal carried on [`InputSize::owned`] when a caller
/// passes `if_vacant` explicitly on `input` `take`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct InputOwned {
    #[serde(default, deserialize_with = "null_default")]
    pub message: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owner: Option<InputOwner>,
}

/// Parameters for [`crate::RpcClient::input_take_with`].
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct InputTake {
    pub cols: Option<u16>,
    pub rows: Option<u16>,
    pub if_vacant: bool,
    pub transient: bool,
    pub lease: Option<String>,
    /// When true (1.9 feature `lease_recall`), re-grant only a matching
    /// same-generation `last_lease` and otherwise refuse with `no_lease`
    /// without resizing or changing ownership. Requires `transient: true`
    /// and `lease`.
    pub recall: bool,
}

/// Asks for an `input` action. `open` names exclusively either legacy `agent`
/// OR generic `ns` + `terminal`, plus `from` (`name@host`, `user@host` for a
/// person; recorded in the host's command log), optional `viewer` (token
/// `<id>` under `rmux/<caller>/view/<id>`), and optional advisory `viewport`;
/// every other action names the `session` `open` returned. `send` carries
/// `seq` (applied once per session) and `items`; `take` the size to set
/// (`cols`, `rows`; 0 keeps a side), `force` (legacy), and 1.9 `if_vacant`,
/// `transient`, `lease`, and `recall`; `resize` and `viewport` carry `cols`
/// and `rows`; `release` carries optional `restore`.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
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
    pub ns: String,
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
    pub viewer: String,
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
    /// 1.9 `take`: refuse with `owned` without resizing when another
    /// connection owns the terminal. When omitted, falls back to `!force`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub if_vacant: Option<bool>,
    /// 1.9 `take`: take a timerless transient lease (`true`) or durable
    /// ownership (`false`). When omitted, defaults to `true` for legacy callers.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub transient: Option<bool>,
    /// 1.9 `take`: same-generation recall token (requires `transient: true`).
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub lease: String,
    /// 1.9 `take` (feature `lease_recall`): re-grant only a matching
    /// same-generation `last_lease` and otherwise refuse with `no_lease`
    /// without touching PTY size, ownership, or events. Requires
    /// `transient: true` and `lease`.
    #[serde(default, skip_serializing_if = "is_false")]
    pub recall: bool,
    /// 1.9 `open`: initial advisory viewport dimensions.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub viewport: Option<InputDims>,
    /// 1.9 `release`: explicit restore dimensions instead of `pre_lease_size`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub restore: Option<InputDims>,
}

/// One item of a `send`: exactly one of `bytes` (base64, standard alphabet
/// with padding: what a terminal sends, written as termd's `INPUT`), `key`
/// (a key event termd encodes in the program's modes), `paste` (text termd
/// frames as a paste; `allow_unsafe` answers its paste protection), or `mouse`
/// (a pointer event termd encodes in the program's mouse modes).
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct InputItem {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bytes: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub key: Option<InputKey>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub paste: Option<String>,
    #[serde(default, skip_serializing_if = "is_false")]
    pub allow_unsafe: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mouse: Option<InputMouse>,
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

    /// `bytes`, decoded; `None` for a key, paste or mouse event.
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
            self.mouse.is_some(),
        ];
        if set.iter().filter(|s| **s).count() != 1 {
            anyhow::bail!("an input item must have exactly one of bytes, key, paste and mouse");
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
        if let Some(m) = &self.mouse {
            if !m.col.is_finite() || !m.row.is_finite() {
                anyhow::bail!("an input item's mouse coordinates must be finite numbers");
            }
            return Ok(16 + m.mods.iter().map(String::len).sum::<usize>());
        }
        Ok(self.paste.as_deref().map_or(0, str::len))
    }
}

/// A pointer event, as termd's `mouse` takes it (PROTOCOL.md 1.4), for the
/// session's terminal.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct InputMouse {
    #[serde(default)]
    pub action: g3d_wire::MouseAction,
    pub button: g3d_wire::MouseButton,
    pub col: f64,
    pub row: f64,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "Vec::is_empty"
    )]
    pub mods: Vec<String>,
}

impl InputMouse {
    /// The mouse event as termd's `mouse` request, for terminal `handle`.
    pub fn to_wire(&self, handle: u32) -> g3d_wire::Mouse {
        g3d_wire::Mouse {
            handle,
            action: self.action,
            button: self.button,
            col: self.col,
            row: self.row,
            mods: self.mods.clone(),
        }
    }

    /// The mouse event termd's `mouse` request (from a view) describes.
    pub fn from_wire(m: &g3d_wire::Mouse) -> Self {
        Self {
            action: m.action,
            button: m.button,
            col: m.col,
            row: m.row,
            mods: m.mods.clone(),
        }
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

/// An `input` `open` reply: the session, the terminal's handle and size,
/// the namespace's `instance` and `generation` from termd's `WELCOME`, and
/// `watched` (true when the serving host is watching the caller's viewer
/// liveliness token instead of using the 60s idle reaper).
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
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub instance: String,
    #[serde(default, skip_serializing_if = "is_zero_u64")]
    pub generation: u64,
    #[serde(default, skip_serializing_if = "is_false")]
    pub watched: bool,
    /// True when both the serving host and its termd daemon support 1.9
    /// recall-only `take {transient: true, lease, recall: true}` (feature
    /// `lease_recall`). Older serving hosts omit this (`false`).
    #[serde(default, skip_serializing_if = "is_false")]
    pub lease_recall: bool,
    /// Termd connection id (`WELCOME.conn`) of this input session (`0` when
    /// absent on 1.8 / older 1.9 daemons or older serving hosts).
    #[serde(default, skip_serializing_if = "is_zero_u64")]
    pub conn: u64,
    /// Per-brain monotonic ownership sequence from termd (`SubscribeReply.owner_seq`,
    /// `0` when absent).
    #[serde(default, skip_serializing_if = "is_zero_u64")]
    pub owner_seq: u64,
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
    /// Termd's brain generation after the batch (0 when absent / older host).
    #[serde(default, skip_serializing_if = "is_zero_u64")]
    pub generation: u64,
    /// Additive `reason` from the latest `EVENT role` transition seen on this
    /// session (`"upgrade"`, `"take"`, `"release"`, etc.).
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub role_reason: String,
    /// Termd connection id (`WELCOME.conn`) of this input session after the
    /// batch (refreshed across silent `resubscribe()`; `0` when absent).
    #[serde(default, skip_serializing_if = "is_zero_u64")]
    pub conn: u64,
    /// Highest per-brain `owner_seq` observed on this input session (`0` when absent).
    #[serde(default, skip_serializing_if = "is_zero_u64")]
    pub owner_seq: u64,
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

/// An `input` `take`, `resize` or `release` reply: the terminal's size after,
/// plus optional 1.9 lease metadata (`transient`, `generation`, `lease`) and
/// structured `owned` refusal when `if_vacant` was requested explicitly.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct InputSize {
    #[serde(default)]
    pub cols: u16,
    #[serde(default)]
    pub rows: u16,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub transient: Option<bool>,
    #[serde(default, skip_serializing_if = "is_zero_u64")]
    pub generation: u64,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub lease: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owned: Option<InputOwned>,
    /// Termd connection id (`WELCOME.conn`) of this input session (refreshed
    /// across silent `resubscribe()`; `0` when absent).
    #[serde(default, skip_serializing_if = "is_zero_u64")]
    pub conn: u64,
    /// Per-brain monotonic ownership sequence from termd (`0` when absent).
    #[serde(default, skip_serializing_if = "is_zero_u64")]
    pub owner_seq: u64,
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
    /// CLI session id when the report carried one (e.g. `SessionStart`).
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub session_id: String,
    /// CLI transcript path when the report carried one (e.g. `SessionStart`).
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub transcript: String,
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

/// An [`AgentChangeEvent`]'s `reason` for [`AGENT_CHANGE_REMOVED`]: explicit `agent cleanup`.
pub const AGENT_CHANGE_REASON_CLEANUP: &str = "cleanup";
/// An [`AgentChangeEvent`]'s `reason` for [`AGENT_CHANGE_REMOVED`]: rollback after a failed spawn.
pub const AGENT_CHANGE_REASON_FAILED_SPAWN: &str = "failed_spawn";
/// An [`AgentChangeEvent`]'s `reason` for [`AGENT_CHANGE_REMOVED`]: run closed during resume or revive.
pub const AGENT_CHANGE_REASON_REPLACED: &str = "replaced";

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
    /// Optional reason for [`AGENT_CHANGE_REMOVED`]: [`AGENT_CHANGE_REASON_CLEANUP`],
    /// [`AGENT_CHANGE_REASON_FAILED_SPAWN`] or [`AGENT_CHANGE_REASON_REPLACED`].
    /// Omitted when empty (and by older hosts).
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub reason: String,
    /// Termd namespace running this agent's terminal (omitted when empty or by older hosts).
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub namespace: String,
    /// Termd terminal / session name for this agent (omitted when empty or by older hosts).
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub session: String,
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
/// A [`ChangedEvent`]'s `what`: task items, refs, deps, notes, installs or artifacts.
pub const CHANGED_TASKS: &str = "tasks";
/// A [`ChangedEvent`]'s `what`: decisions or decision notes.
pub const CHANGED_DECISIONS: &str = "decisions";
/// A [`ChangedEvent`]'s `what`: the host's LLM plan limits (`llm_usage`: the snapshot
/// llm-exp's usage widget caches), published by `agent bus announce usage`
/// after the widget rewrites it.
pub const CHANGED_USAGE: &str = "usage";
/// A [`ChangedEvent`]'s `what`: a new practice snapshot revision was published
/// or synced locally (leaves pull the bundle over `OP_PRACTICE`; fleet views
/// re-evaluate stale agents).
pub const CHANGED_PRACTICE: &str = "practice";
/// A [`ChangedEvent`]'s `what`: an agent's turn-boundary restart phase changed
/// (`id` carries `"<agent>:<phase>"`).
pub const CHANGED_RESTART: &str = "restart";

/// Published on [`subject_changed`] when a part of a host's store (or, for
/// [`CHANGED_USAGE`], what it reads beside it) changed: re-read it.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ChangedEvent {
    #[serde(default, deserialize_with = "null_default")]
    pub host: String,
    /// [`CHANGED_FRICTION`], [`CHANGED_ROSTER`], [`CHANGED_HISTORY`],
    /// [`CHANGED_TASKS`], [`CHANGED_DECISIONS`] or [`CHANGED_USAGE`].
    #[serde(default, deserialize_with = "null_default")]
    pub what: String,
    /// Optional mutated record id (e.g. a task or decision id); omitted when empty
    /// so older decoders keep working.
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub id: String,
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
    /// Full canonical build revision (40-hex for git); empty from older peers
    /// or builds without VCS info.
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub build_revision: String,
    /// True when the running binary was built with local changes (such a build
    /// never satisfies `installed`).
    #[serde(default, skip_serializing_if = "is_false")]
    pub local_changes: bool,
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
    /// Active published/cached practice revision on this host (0 when none).
    #[serde(default, skip_serializing_if = "is_zero_u64")]
    pub practice_ver: u64,
    /// Revision last materialized into harness files via `agent practice apply`.
    #[serde(default, skip_serializing_if = "is_zero_u64")]
    pub practice_applied_ver: u64,
    /// True when `practice_ver > 0` and `practice_applied_ver != practice_ver`.
    #[serde(default, skip_serializing_if = "is_false")]
    pub practice_drift: bool,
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
    /// Practice revision the agent started on (0 if unset).
    #[serde(default, skip_serializing_if = "is_zero_u64")]
    pub practice_ver: u64,
    /// True when the host's active practice revision is newer than the agent's.
    #[serde(default, skip_serializing_if = "is_false")]
    pub practice_stale: bool,
    /// Installed CLI version recorded when the agent started.
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub cli_version: String,
    /// True when the installed harness binary differs from `cli_version`.
    #[serde(default, skip_serializing_if = "is_false")]
    pub cli_stale: bool,
    /// True when this agent was adopted from a person's existing terminal session.
    #[serde(default, skip_serializing_if = "is_false")]
    pub adopted: bool,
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

/// A handoff document older than its repo's latest revision — or whose
/// staleness could not be checked (`error` non-empty) — in [`FleetHost`].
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
    /// Non-empty when staleness could not be determined (e.g. git failed or
    /// timed out); rendered as `unknown (<error>)` in `agent fleet`.
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub error: String,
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

// ---------------------------------------------------------------------------
// Fleet task & decision layer wire types (docs/TASKS.md)
// ---------------------------------------------------------------------------

/// Current task-store schema major version (`task_meta.schema_version`).
pub const TASK_SCHEMA_VERSION: u32 = 2;

/// Default priority for newly created task items (`0=urgent, 1=high, 2=normal, 3=low`).
pub const TASK_DEFAULT_PRIORITY: i32 = 2;

fn default_task_priority() -> i32 {
    TASK_DEFAULT_PRIORITY
}

fn default_task_version() -> i64 {
    1
}

/// Lifecycle state of a [`TaskItem`] (`task_items.state`).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TaskState {
    #[default]
    Open,
    InProgress,
    Review,
    Green,
    Landed,
    Installed,
    Blocked,
    Done,
    Cancelled,
}

impl TaskState {
    pub const ALL: &[TaskState] = &[
        TaskState::Open,
        TaskState::InProgress,
        TaskState::Review,
        TaskState::Green,
        TaskState::Landed,
        TaskState::Installed,
        TaskState::Blocked,
        TaskState::Done,
        TaskState::Cancelled,
    ];

    pub const fn as_str(self) -> &'static str {
        match self {
            TaskState::Open => "open",
            TaskState::InProgress => "in_progress",
            TaskState::Review => "review",
            TaskState::Green => "green",
            TaskState::Landed => "landed",
            TaskState::Installed => "installed",
            TaskState::Blocked => "blocked",
            TaskState::Done => "done",
            TaskState::Cancelled => "cancelled",
        }
    }

    pub const fn is_terminal(self) -> bool {
        matches!(self, TaskState::Done | TaskState::Cancelled)
    }

    pub const fn is_active(self) -> bool {
        matches!(
            self,
            TaskState::Open
                | TaskState::InProgress
                | TaskState::Review
                | TaskState::Green
                | TaskState::Landed
                | TaskState::Installed
        )
    }
}

impl fmt::Display for TaskState {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl std::str::FromStr for TaskState {
    type Err = anyhow::Error;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "open" => Ok(TaskState::Open),
            "in_progress" => Ok(TaskState::InProgress),
            "review" => Ok(TaskState::Review),
            "green" => Ok(TaskState::Green),
            "landed" => Ok(TaskState::Landed),
            "installed" => Ok(TaskState::Installed),
            "blocked" => Ok(TaskState::Blocked),
            "done" => Ok(TaskState::Done),
            "cancelled" => Ok(TaskState::Cancelled),
            _ => anyhow::bail!(
                "invalid task state {}: expected open, in_progress, review, green, landed, installed, blocked, done or cancelled",
                quote(s)
            ),
        }
    }
}

/// Kind of a [`TaskNote`] entry (`task_notes.kind`).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TaskNoteKind {
    #[default]
    Note,
    Transition,
    Claim,
    Release,
    Ref,
    Check,
    Decision,
}

impl TaskNoteKind {
    pub const fn as_str(self) -> &'static str {
        match self {
            TaskNoteKind::Note => "note",
            TaskNoteKind::Transition => "transition",
            TaskNoteKind::Claim => "claim",
            TaskNoteKind::Release => "release",
            TaskNoteKind::Ref => "ref",
            TaskNoteKind::Check => "check",
            TaskNoteKind::Decision => "decision",
        }
    }
}

impl fmt::Display for TaskNoteKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl std::str::FromStr for TaskNoteKind {
    type Err = anyhow::Error;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "note" => Ok(TaskNoteKind::Note),
            "transition" => Ok(TaskNoteKind::Transition),
            "claim" => Ok(TaskNoteKind::Claim),
            "release" => Ok(TaskNoteKind::Release),
            "ref" => Ok(TaskNoteKind::Ref),
            "check" => Ok(TaskNoteKind::Check),
            "decision" => Ok(TaskNoteKind::Decision),
            _ => anyhow::bail!(
                "invalid task note kind {}: expected note, transition, claim, release, ref, check or decision",
                quote(s)
            ),
        }
    }
}

/// Kind of a [`TaskArtifact`] (`task_artifacts.kind`).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TaskArtifactKind {
    // TODO(task-source): remove "worktree" and "branch" aliases one release after task-source.
    #[default]
    #[serde(alias = "worktree")]
    Checkout,
    #[serde(alias = "branch")]
    Line,
    Agent,
    Job,
    Friction,
}

impl TaskArtifactKind {
    pub const fn as_str(self) -> &'static str {
        match self {
            TaskArtifactKind::Checkout => "checkout",
            TaskArtifactKind::Line => "line",
            TaskArtifactKind::Agent => "agent",
            TaskArtifactKind::Job => "job",
            TaskArtifactKind::Friction => "friction",
        }
    }
}

impl fmt::Display for TaskArtifactKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl std::str::FromStr for TaskArtifactKind {
    type Err = anyhow::Error;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            // TODO(task-source): remove "worktree" and "branch" aliases one release after task-source.
            "checkout" | "worktree" => Ok(TaskArtifactKind::Checkout),
            "line" | "branch" => Ok(TaskArtifactKind::Line),
            "agent" => Ok(TaskArtifactKind::Agent),
            "job" => Ok(TaskArtifactKind::Job),
            "friction" => Ok(TaskArtifactKind::Friction),
            _ => anyhow::bail!(
                "invalid task artifact kind {}: expected checkout, line, agent, job or friction",
                quote(s)
            ),
        }
    }
}

/// Source that verified a [`TaskInstall`] row (`task_installs.source`).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TaskInstallSource {
    FleetBuild,
    VersionCheck,
    #[default]
    Manual,
}

impl TaskInstallSource {
    pub const fn as_str(self) -> &'static str {
        match self {
            TaskInstallSource::FleetBuild => "fleet_build",
            TaskInstallSource::VersionCheck => "version_check",
            TaskInstallSource::Manual => "manual",
        }
    }
}

impl fmt::Display for TaskInstallSource {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl std::str::FromStr for TaskInstallSource {
    type Err = anyhow::Error;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "fleet_build" => Ok(TaskInstallSource::FleetBuild),
            "version_check" => Ok(TaskInstallSource::VersionCheck),
            "manual" => Ok(TaskInstallSource::Manual),
            _ => anyhow::bail!(
                "invalid install source {}: expected fleet_build, version_check or manual",
                quote(s)
            ),
        }
    }
}

/// Action kind of a [`Decision`] (`decisions.kind`), mapped to store-configured
/// minimum [`DecisionNeeds`] floors.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DecisionKind {
    #[default]
    Design,
    Install,
    Push,
    Delete,
}

impl DecisionKind {
    pub const ALL: &[DecisionKind] = &[
        DecisionKind::Design,
        DecisionKind::Install,
        DecisionKind::Push,
        DecisionKind::Delete,
    ];

    pub const fn as_str(self) -> &'static str {
        match self {
            DecisionKind::Design => "design",
            DecisionKind::Install => "install",
            DecisionKind::Push => "push",
            DecisionKind::Delete => "delete",
        }
    }
}

impl fmt::Display for DecisionKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl std::str::FromStr for DecisionKind {
    type Err = anyhow::Error;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "design" => Ok(DecisionKind::Design),
            "install" => Ok(DecisionKind::Install),
            "push" => Ok(DecisionKind::Push),
            "delete" => Ok(DecisionKind::Delete),
            _ => anyhow::bail!(
                "invalid decision kind {}: expected design, install, push or delete",
                quote(s)
            ),
        }
    }
}

/// Minimum trust tier required to close a [`Decision`] (`decisions.needs`).
///
/// Ordered strictly: `Relay < Person < Signed`.
#[derive(
    Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize,
)]
#[serde(rename_all = "snake_case")]
pub enum DecisionNeeds {
    #[default]
    Relay,
    Person,
    /// Reserved for future possession-key signing; refused until signing is configured.
    Signed,
}

impl DecisionNeeds {
    pub const fn as_str(self) -> &'static str {
        match self {
            DecisionNeeds::Relay => "relay",
            DecisionNeeds::Person => "person",
            DecisionNeeds::Signed => "signed",
        }
    }
}

impl fmt::Display for DecisionNeeds {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl std::str::FromStr for DecisionNeeds {
    type Err = anyhow::Error;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "relay" => Ok(DecisionNeeds::Relay),
            "person" => Ok(DecisionNeeds::Person),
            "signed" => Ok(DecisionNeeds::Signed),
            _ => anyhow::bail!(
                "invalid decision needs level {}: expected relay, person or signed",
                quote(s)
            ),
        }
    }
}

/// Lifecycle status of a [`Decision`] (`decisions.status`).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DecisionStatus {
    #[default]
    Open,
    Answered,
    Withdrawn,
}

impl DecisionStatus {
    pub const fn as_str(self) -> &'static str {
        match self {
            DecisionStatus::Open => "open",
            DecisionStatus::Answered => "answered",
            DecisionStatus::Withdrawn => "withdrawn",
        }
    }
}

impl fmt::Display for DecisionStatus {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl std::str::FromStr for DecisionStatus {
    type Err = anyhow::Error;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "open" => Ok(DecisionStatus::Open),
            "answered" => Ok(DecisionStatus::Answered),
            "withdrawn" => Ok(DecisionStatus::Withdrawn),
            _ => anyhow::bail!(
                "invalid decision status {}: expected open, answered or withdrawn",
                quote(s)
            ),
        }
    }
}

/// Provenance class recorded when a [`Decision`] is answered (`decisions.proof_kind`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ProofKind {
    Relayed,
    CliUnverifiedPerson,
    UiDirect,
    /// Reserved for future possession-key signing.
    SignedPresence,
}

impl ProofKind {
    pub const fn as_str(self) -> &'static str {
        match self {
            ProofKind::Relayed => "relayed",
            ProofKind::CliUnverifiedPerson => "cli_unverified_person",
            ProofKind::UiDirect => "ui_direct",
            ProofKind::SignedPresence => "signed_presence",
        }
    }

    /// Reports whether this proof tier satisfies `needs`.
    pub const fn satisfies(self, needs: DecisionNeeds) -> bool {
        match self {
            ProofKind::Relayed => matches!(needs, DecisionNeeds::Relay),
            ProofKind::CliUnverifiedPerson | ProofKind::UiDirect => {
                matches!(needs, DecisionNeeds::Relay | DecisionNeeds::Person)
            }
            ProofKind::SignedPresence => true,
        }
    }
}

impl fmt::Display for ProofKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl std::str::FromStr for ProofKind {
    type Err = anyhow::Error;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "relayed" => Ok(ProofKind::Relayed),
            "cli_unverified_person" => Ok(ProofKind::CliUnverifiedPerson),
            "ui_direct" => Ok(ProofKind::UiDirect),
            "signed_presence" => Ok(ProofKind::SignedPresence),
            _ => anyhow::bail!(
                "invalid proof kind {}: expected relayed, cli_unverified_person, ui_direct or signed_presence",
                quote(s)
            ),
        }
    }
}

/// Whether a [`Decision`]'s answer text is exact operator wording or a historical
/// summary (`decisions.answer_kind`).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AnswerKind {
    #[default]
    Verbatim,
    Summary,
}

impl AnswerKind {
    pub const fn as_str(self) -> &'static str {
        match self {
            AnswerKind::Verbatim => "verbatim",
            AnswerKind::Summary => "summary",
        }
    }
}

impl fmt::Display for AnswerKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl std::str::FromStr for AnswerKind {
    type Err = anyhow::Error;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "verbatim" => Ok(AnswerKind::Verbatim),
            "summary" => Ok(AnswerKind::Summary),
            _ => anyhow::bail!(
                "invalid answer kind {}: expected verbatim or summary",
                quote(s)
            ),
        }
    }
}

/// Proof supplied when answering a decision or lowering its `needs` level.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum AnswerProof {
    /// Operator answer relayed through an agent (e.g. voice/text from a phone).
    Relayed {
        #[serde(
            default,
            deserialize_with = "null_default",
            skip_serializing_if = "String::is_empty"
        )]
        from_host: String,
        #[serde(
            default,
            deserialize_with = "null_default",
            skip_serializing_if = "String::is_empty"
        )]
        msg_ref: String,
        /// Timestamp when the cited person message was recorded on the relaying
        /// host; checked against `decision.asked_at` so older messages cannot
        /// close newer decisions.
        #[serde(default, skip_serializing_if = "Time::is_zero")]
        msg_created_at: Time,
    },
    /// Claimed by an interactive CLI running in a human terminal (no agent env).
    Person,
    /// Submitted through a dedicated wall/phone UI action rather than a CLI command.
    UiDirect,
    /// Reserved for future possession-key signing; refused while no signing is configured.
    Signed {
        #[serde(default, deserialize_with = "null_default")]
        key_id: String,
        #[serde(default, deserialize_with = "null_default")]
        sig: String,
        #[serde(default, deserialize_with = "null_default")]
        nonce: String,
        #[serde(default, skip_serializing_if = "Time::is_zero")]
        answered_at: Time,
    },
}

impl AnswerProof {
    pub const fn kind(&self) -> ProofKind {
        match self {
            AnswerProof::Relayed { .. } => ProofKind::Relayed,
            AnswerProof::Person => ProofKind::CliUnverifiedPerson,
            AnswerProof::UiDirect => ProofKind::UiDirect,
            AnswerProof::Signed { .. } => ProofKind::SignedPresence,
        }
    }
}

/// Store-configured minimum [`DecisionNeeds`] floor for each [`DecisionKind`].
/// Defaults to [`DecisionNeeds::Relay`] for every kind.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TaskDecisionFloors {
    #[serde(default)]
    pub design: DecisionNeeds,
    #[serde(default)]
    pub install: DecisionNeeds,
    #[serde(default)]
    pub push: DecisionNeeds,
    #[serde(default)]
    pub delete: DecisionNeeds,
}

impl TaskDecisionFloors {
    pub const fn floor_for(&self, kind: DecisionKind) -> DecisionNeeds {
        match kind {
            DecisionKind::Design => self.design,
            DecisionKind::Install => self.install,
            DecisionKind::Push => self.push,
            DecisionKind::Delete => self.delete,
        }
    }
}

/// One fleet work item (`task_items`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TaskItem {
    #[serde(default, deserialize_with = "null_default")]
    pub id: String,
    #[serde(default, deserialize_with = "null_default")]
    pub title: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub body: String,
    #[serde(default)]
    pub state: TaskState,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub prev_state: Option<TaskState>,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub blocked_reason: String,
    /// True when the item was moved to `blocked` via a blocking decision
    /// (`task block --decision` / `--ask`); only such items auto-unblock when
    /// their last open blocking decision closes.
    #[serde(default, skip_serializing_if = "is_false")]
    pub blocked_by_decision: bool,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub parent_id: String,
    // TODO(task-source): remove "repo" alias one release after task-source.
    #[serde(
        default,
        alias = "repo",
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub source: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "Vec::is_empty"
    )]
    pub target_hosts: Vec<String>,
    /// Target hosts that already have a recorded install row in `task_installs`.
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "Vec::is_empty"
    )]
    pub installed_hosts: Vec<String>,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub owner: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub claim_host: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub claim_agent: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub assigned_by: String,
    #[serde(default, skip_serializing_if = "Time::is_zero")]
    pub claimed_at: Time,
    /// True iff the claiming agent itself claimed this item (no `--as`/`--owner`).
    #[serde(default, skip_serializing_if = "is_false")]
    pub self_claimed: bool,
    /// Store-host open run id at claim/assignment time (0 if remote or none).
    #[serde(default, skip_serializing_if = "is_zero_i64")]
    pub claim_run_id: i64,
    /// Canonical revision ID verified when moving `review -> green` (empty until green).
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub green_revision: String,
    #[serde(default = "default_task_priority")]
    pub priority: i32,
    #[serde(default, deserialize_with = "null_default")]
    pub created_by: String,
    #[serde(default)]
    pub created_at: Time,
    #[serde(default)]
    pub updated_at: Time,
    #[serde(default, skip_serializing_if = "Time::is_zero")]
    pub closed_at: Time,
    #[serde(default = "default_task_version")]
    pub version: i64,
}

impl Default for TaskItem {
    fn default() -> Self {
        Self {
            id: String::new(),
            title: String::new(),
            body: String::new(),
            state: TaskState::Open,
            prev_state: None,
            blocked_reason: String::new(),
            blocked_by_decision: false,
            parent_id: String::new(),
            source: String::new(),
            target_hosts: Vec::new(),
            installed_hosts: Vec::new(),
            owner: String::new(),
            claim_host: String::new(),
            claim_agent: String::new(),
            assigned_by: String::new(),
            claimed_at: Time::zero(),
            self_claimed: false,
            claim_run_id: 0,
            green_revision: String::new(),
            priority: TASK_DEFAULT_PRIORITY,
            created_by: String::new(),
            created_at: Time::zero(),
            updated_at: Time::zero(),
            closed_at: Time::zero(),
            version: 1,
        }
    }
}

/// One dependency edge (`task_deps`): `item_id` depends on `depends_on`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TaskDep {
    #[serde(default, deserialize_with = "null_default")]
    pub item_id: String,
    #[serde(default, deserialize_with = "null_default")]
    pub depends_on: String,
    #[serde(default)]
    pub created_at: Time,
}

/// One verified revision reference attached to a task (`task_refs`).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TaskRef {
    #[serde(default)]
    pub id: i64,
    #[serde(default, deserialize_with = "null_default")]
    pub item_id: String,
    // TODO(task-source): remove v1 aliases one release after task-source.
    #[serde(default, alias = "repo", deserialize_with = "null_default")]
    pub source: String,
    #[serde(
        default,
        alias = "branch",
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub line: String,
    #[serde(default, alias = "commit_sha", deserialize_with = "null_default")]
    pub revision: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub subject: String,
    #[serde(default, deserialize_with = "null_default")]
    pub verified_on: String,
    #[serde(default)]
    pub verified_at: Time,
    #[serde(default, alias = "pushed_origin")]
    pub published: bool,
    #[serde(
        default,
        alias = "origin_url",
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub source_url: String,
    #[serde(default)]
    pub is_head: bool,
}

/// One containment-verified host install record (`task_installs`).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TaskInstall {
    #[serde(default, deserialize_with = "null_default")]
    pub item_id: String,
    #[serde(default, deserialize_with = "null_default")]
    pub host: String,
    // TODO(task-source): remove "build_commit" alias one release after task-source.
    #[serde(default, alias = "build_commit", deserialize_with = "null_default")]
    pub build_revision: String,
    #[serde(default)]
    pub installed_at: Time,
    #[serde(default)]
    pub source: TaskInstallSource,
}

/// One timeline note on a task (`task_notes`).
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct TaskNote {
    #[serde(default)]
    pub id: i64,
    #[serde(default, deserialize_with = "null_default")]
    pub item_id: String,
    #[serde(default)]
    pub kind: TaskNoteKind,
    #[serde(default, deserialize_with = "null_default")]
    pub author: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub body: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "BTreeMap::is_empty"
    )]
    pub meta: BTreeMap<String, serde_json::Value>,
    #[serde(default)]
    pub created_at: Time,
}

/// One cleanup-tracked artifact attached to a task (`task_artifacts`).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TaskArtifact {
    #[serde(default)]
    pub id: i64,
    #[serde(default, deserialize_with = "null_default")]
    pub item_id: String,
    #[serde(default)]
    pub kind: TaskArtifactKind,
    #[serde(default, deserialize_with = "null_default")]
    pub host: String,
    #[serde(default, deserialize_with = "null_default")]
    pub ref_value: String,
    #[serde(default, deserialize_with = "null_default")]
    pub created_by: String,
    #[serde(default)]
    pub created_at: Time,
    #[serde(default, skip_serializing_if = "Time::is_zero")]
    pub cleaned_at: Time,
}

/// One selectable option presented in a [`Decision`].
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct DecisionOption {
    #[serde(default, deserialize_with = "null_default")]
    pub key: String,
    #[serde(default, deserialize_with = "null_default")]
    pub label: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub detail: String,
}

/// One operator decision record (`decisions`).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Decision {
    #[serde(default, deserialize_with = "null_default")]
    pub id: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub item_id: String,
    #[serde(default)]
    pub kind: DecisionKind,
    #[serde(default, skip_serializing_if = "is_false")]
    pub blocking: bool,
    #[serde(default, deserialize_with = "null_default")]
    pub question: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub question_sha256: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "Vec::is_empty"
    )]
    pub options: Vec<DecisionOption>,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub recommendation: String,
    #[serde(default)]
    pub needs: DecisionNeeds,
    #[serde(default, deserialize_with = "null_default")]
    pub asked_by: String,
    #[serde(default)]
    pub asked_at: Time,
    #[serde(default)]
    pub status: DecisionStatus,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub answer_verbatim: String,
    #[serde(default)]
    pub answer_kind: AnswerKind,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub chosen_option: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub answered_by: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub answered_host: String,
    #[serde(default, skip_serializing_if = "Time::is_zero")]
    pub answered_at: Time,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub proof_kind: Option<ProofKind>,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub relayed_from_host: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub relayed_msg_ref: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub proof_key_id: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub proof_sig: String,
    /// True when opened and answered after the fact in one step (`decide record`),
    /// citing an operator statement made before the question existed.
    #[serde(default, skip_serializing_if = "is_false")]
    pub recorded_after_fact: bool,
    /// Creation timestamp of the cited relayed person message (`messages.created_at`),
    /// recorded alongside `relayed_msg_ref` (shown wherever `recorded_after_fact` is shown).
    #[serde(default, skip_serializing_if = "Time::is_zero")]
    pub relayed_msg_at: Time,
    /// Number of non-closing notes attached to this decision (`decision_notes`).
    #[serde(default)]
    pub note_count: i64,
}

/// One non-closing note appended to a decision (`decision_notes`).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct DecisionNote {
    #[serde(default)]
    pub id: i64,
    #[serde(default, deserialize_with = "null_default")]
    pub decision_id: String,
    #[serde(default, deserialize_with = "null_default")]
    pub author: String,
    #[serde(default, deserialize_with = "null_default")]
    pub host: String,
    #[serde(default, deserialize_with = "null_default")]
    pub body: String,
    #[serde(default)]
    pub created_at: Time,
}

/// Verified revision ref input sent by a caller host in [`TaskUpdateRequest`].
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TaskRefInput {
    // TODO(task-source): remove v1 aliases one release after task-source.
    #[serde(default, alias = "repo", deserialize_with = "null_default")]
    pub source: String,
    #[serde(
        default,
        alias = "branch",
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub line: String,
    #[serde(default, alias = "commit_sha", deserialize_with = "null_default")]
    pub revision: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub subject: String,
    #[serde(default, alias = "pushed_origin", skip_serializing_if = "is_false")]
    pub published: bool,
    #[serde(
        default,
        alias = "origin_url",
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub source_url: String,
}

/// Artifact input sent in [`TaskUpdateRequest`].
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TaskArtifactInput {
    #[serde(default)]
    pub kind: TaskArtifactKind,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub host: String,
    #[serde(default, deserialize_with = "null_default")]
    pub ref_value: String,
    /// Optional vouched requester identity (`<actor>@<host>`) recorded as
    /// `created_by` on the artifact (e.g. remote spawn's vouched `spawned_by`).
    /// Accepted only from a verified bus caller; defaults to the caller actor.
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub created_by: String,
}

/// Published-line containment metadata attached on `green -> landed`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TaskLandCheck {
    // TODO(task-source): remove v1 aliases one release after task-source.
    #[serde(
        default,
        alias = "default_ref",
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub published_line: String,
    #[serde(
        default,
        alias = "default_tip_sha",
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub published_tip: String,
    /// Normalized remote source URL of the checkout that ran the land check;
    /// the store verifies it matches the head revision ref's `source_url`.
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub source_url: String,
}

/// Request payload for `task create`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TaskCreateRequest {
    #[serde(default, deserialize_with = "null_default")]
    pub title: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub body: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub parent_id: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "Vec::is_empty"
    )]
    pub depends_on: Vec<String>,
    // TODO(task-source): remove "repo" alias one release after task-source.
    #[serde(
        default,
        alias = "repo",
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub source: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub owner: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "Vec::is_empty"
    )]
    pub target_hosts: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub priority: Option<i32>,
}

/// Request payload for `task claim`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TaskClaimRequest {
    #[serde(default, deserialize_with = "null_default")]
    pub id: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub as_owner: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expected_version: Option<i64>,
}

/// Request payload for `task update`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TaskUpdateRequest {
    #[serde(default, deserialize_with = "null_default")]
    pub id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub body: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub state: Option<TaskState>,
    /// Explicitly unblock a `blocked` item, restoring `prev_state`.
    #[serde(default, skip_serializing_if = "is_false")]
    pub unblock: bool,
    // TODO(task-source): remove "repo" alias one release after task-source.
    #[serde(default, alias = "repo", skip_serializing_if = "Option::is_none")]
    pub source: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target_hosts: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub priority: Option<i32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owner: Option<String>,
    #[serde(default, skip_serializing_if = "is_false")]
    pub release: bool,
    // TODO(task-source): remove "git_ref" alias one release after task-source.
    #[serde(default, alias = "git_ref", skip_serializing_if = "Option::is_none")]
    pub source_ref: Option<TaskRefInput>,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "Vec::is_empty"
    )]
    pub add_deps: Vec<String>,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "Vec::is_empty"
    )]
    pub rm_deps: Vec<String>,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "Vec::is_empty"
    )]
    pub add_artifacts: Vec<TaskArtifactInput>,
    /// Exit-0 `agent run` job id backing `review -> green`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub job_id: Option<i64>,
    /// Explicit `--no-job` escape hatch for `review -> green` (requires `note`).
    #[serde(default, skip_serializing_if = "is_false")]
    pub no_job: bool,
    /// Optional git ancestry metadata recorded on `green -> landed`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub land_check: Option<TaskLandCheck>,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub note: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expected_version: Option<i64>,
}

/// Request payload for `task block`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TaskBlockRequest {
    #[serde(default, deserialize_with = "null_default")]
    pub id: String,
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
    pub decision_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ask: Option<DecisionAskRequest>,
}

/// Request payload for `task done`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TaskDoneRequest {
    #[serde(default, deserialize_with = "null_default")]
    pub id: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub note: String,
    /// Explicit override reason if open blocking decisions or unlanded refs exist.
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub force_reason: String,
}

/// Request payload for `task list`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TaskListRequest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub state: Option<TaskState>,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub owner: String,
    // TODO(task-source): remove "repo" alias one release after task-source.
    #[serde(
        default,
        alias = "repo",
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub source: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub parent_id: String,
    #[serde(default, skip_serializing_if = "is_false")]
    pub all: bool,
}

/// Request payload for `task ready`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TaskReadyRequest {
    // TODO(task-source): remove "repo" alias one release after task-source.
    #[serde(
        default,
        alias = "repo",
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub source: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub parent_id: String,
}

/// Request payload for `task artifacts` (query).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TaskArtifactsRequest {
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub item_id: String,
    #[serde(default, skip_serializing_if = "is_false")]
    pub landed: bool,
    #[serde(default, skip_serializing_if = "is_false")]
    pub uncleaned: bool,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub host: String,
    // TODO(task-source): remove "repo" alias one release after task-source.
    #[serde(
        default,
        alias = "repo",
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub source: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kind: Option<TaskArtifactKind>,
}

/// Request payload for marking matching uncleaned artifacts cleaned in one call.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TaskMarkArtifactsCleanedRequest {
    #[serde(default)]
    pub kind: TaskArtifactKind,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub host: String,
    #[serde(default, deserialize_with = "null_default")]
    pub ref_value: String,
}

fn default_local_changes() -> i32 {
    -1
}

/// Request payload for `TaskAction::RecordCheck` (`agent run --task` / `agent task check`).
///
/// The job's host is never carried in this request — the store always takes
/// `job_host` from the caller's verified host (`caller.verified_host`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TaskRecordCheckRequest {
    #[serde(default, deserialize_with = "null_default")]
    pub item_id: String,
    #[serde(default)]
    pub job_id: i64,
    #[serde(default, deserialize_with = "null_default")]
    pub script: String,
    /// Promoted script name when the job ran a promoted script by name (from
    /// `<data dir>/scripts/<name>`, verified by `check_promoted`); empty when
    /// run from a plain path.
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub promoted_script: String,
    #[serde(default, deserialize_with = "null_default")]
    pub sha256: String,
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
    pub source_dir: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub source: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub revision: String,
    /// Local changes state: -1 unknown, 0 none, 1 some (or revision changed).
    #[serde(default = "default_local_changes")]
    pub local_changes: i32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub exit_code: Option<i32>,
    #[serde(default, skip_serializing_if = "is_false")]
    pub not_run: bool,
}

impl Default for TaskRecordCheckRequest {
    fn default() -> Self {
        Self {
            item_id: String::new(),
            job_id: 0,
            script: String::new(),
            promoted_script: String::new(),
            sha256: String::new(),
            cwd: String::new(),
            source_dir: String::new(),
            source: String::new(),
            revision: String::new(),
            local_changes: -1,
            exit_code: None,
            not_run: false,
        }
    }
}

/// Request payload for recording a containment-verified host install (`task_installs`).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TaskRecordInstallRequest {
    #[serde(default, deserialize_with = "null_default")]
    pub item_id: String,
    #[serde(default, deserialize_with = "null_default")]
    pub host: String,
    // TODO(task-source): remove "build_commit" alias one release after task-source.
    #[serde(default, alias = "build_commit", deserialize_with = "null_default")]
    pub build_revision: String,
    #[serde(default)]
    pub source: TaskInstallSource,
}

/// Request payload for `task import`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TaskImportRequest {
    #[serde(default, deserialize_with = "null_default")]
    pub jsonl: String,
}

/// Request payload for `decide ask` (and inline `task block --ask`).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct DecisionAskRequest {
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub item_id: String,
    #[serde(default)]
    pub kind: DecisionKind,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub needs: Option<DecisionNeeds>,
    #[serde(default, skip_serializing_if = "is_false")]
    pub blocking: bool,
    #[serde(default, deserialize_with = "null_default")]
    pub question: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "Vec::is_empty"
    )]
    pub options: Vec<DecisionOption>,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub recommendation: String,
}

/// Request payload for `decide set-needs`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct DecisionSetNeedsRequest {
    #[serde(default, deserialize_with = "null_default")]
    pub id: String,
    #[serde(default)]
    pub needs: DecisionNeeds,
}

/// Request payload for `decide answer`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct DecisionAnswerRequest {
    #[serde(default, deserialize_with = "null_default")]
    pub id: String,
    #[serde(default, deserialize_with = "null_default")]
    pub answer_verbatim: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub chosen_option: String,
}

/// Request payload for `decide record` (friction #81): opens and answers a
/// decision after the fact in a single transaction, citing an operator
/// statement made before the question existed.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct DecisionRecordRequest {
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub item_id: String,
    #[serde(default)]
    pub kind: DecisionKind,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub needs: Option<DecisionNeeds>,
    #[serde(default, deserialize_with = "null_default")]
    pub question: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "Vec::is_empty"
    )]
    pub options: Vec<DecisionOption>,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub recommendation: String,
    #[serde(default, deserialize_with = "null_default")]
    pub answer_verbatim: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub chosen_option: String,
    /// Optional relayer commentary stored as a `"relayer's reading"` note in
    /// the same transaction (never replaces `answer_verbatim`).
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub relayer_note: String,
}

/// Request payload for `decide note`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct DecisionNoteRequest {
    #[serde(default, deserialize_with = "null_default")]
    pub id: String,
    #[serde(default, deserialize_with = "null_default")]
    pub body: String,
}

/// Request payload for `decide list`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct DecisionListRequest {
    #[serde(default, skip_serializing_if = "is_false")]
    pub all: bool,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub item_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub needs: Option<DecisionNeeds>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kind: Option<DecisionKind>,
    /// Filter by asker identity (`<agent>@<host>`, host matched via canonicalization).
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub asked_by: String,
    /// When non-zero, return only answered decisions whose `answered_at` is
    /// strictly after this timestamp.
    #[serde(default, skip_serializing_if = "Time::is_zero")]
    pub answered_after: Time,
}

/// One registered promoted check script (`source -> check`), returned by
/// `TaskAction::ConfigShow` and attached to `TaskDetail.registered_check`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TaskRegisteredCheck {
    #[serde(default, deserialize_with = "null_default")]
    pub name: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub sha256: String,
}

/// Maximum byte size of a pinned registered check script transferred over
/// `OP_TASKS` (`TaskAction::ConfigCheckScript`). Well below the 16 MiB Zenoh
/// message limit even after base64 expansion.
pub const MAX_CHECK_SCRIPT_BYTES: usize = 1024 * 1024;

/// Reply payload for [`TaskAction::ConfigCheckScript`]: a source's registered,
/// pinned check script fetched from the task store over `OP_TASKS`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TaskCheckScriptReply {
    #[serde(default, deserialize_with = "null_default")]
    pub store_host: String,
    #[serde(default, deserialize_with = "null_default")]
    pub source: String,
    #[serde(default, deserialize_with = "null_default")]
    pub name: String,
    #[serde(default, deserialize_with = "null_default")]
    pub sha256: String,
    /// Exact script bytes encoded with standard base64 so bus JSON sanitization
    /// never alters script bytes or breaks SHA-256 verification.
    #[serde(default, deserialize_with = "null_default")]
    pub content_base64: String,
}

impl TaskCheckScriptReply {
    /// Encodes raw check script bytes for transport.
    pub fn encode_content(bytes: &[u8]) -> String {
        use base64::Engine as _;
        base64::engine::general_purpose::STANDARD.encode(bytes)
    }

    /// Decodes `content_base64`, enforcing [`MAX_CHECK_SCRIPT_BYTES`] before
    /// and after decoding.
    pub fn decode_content(&self) -> anyhow::Result<Vec<u8>> {
        use base64::Engine as _;
        let max_b64 = MAX_CHECK_SCRIPT_BYTES.div_ceil(3) * 4;
        if self.content_base64.len() > max_b64 {
            anyhow::bail!(
                "check script payload exceeds maximum size of {} bytes",
                MAX_CHECK_SCRIPT_BYTES
            );
        }
        let bytes = base64::engine::general_purpose::STANDARD
            .decode(&self.content_base64)
            .map_err(|e| anyhow::anyhow!("check script content is not valid base64: {e}"))?;
        if bytes.len() > MAX_CHECK_SCRIPT_BYTES {
            anyhow::bail!(
                "check script payload ({} bytes) exceeds maximum size of {} bytes",
                bytes.len(),
                MAX_CHECK_SCRIPT_BYTES
            );
        }
        Ok(bytes)
    }
}

/// Request payload for `agent task config checks set <source> <script> [--pin]`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TaskConfigSetCheckRequest {
    #[serde(default, deserialize_with = "null_default")]
    pub source: String,
    #[serde(default, deserialize_with = "null_default")]
    pub script: String,
    #[serde(default, skip_serializing_if = "is_false")]
    pub pin: bool,
}

/// Request payload for `agent task config sources set <source> <dir>`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TaskConfigSetSourceRequest {
    #[serde(default, deserialize_with = "null_default")]
    pub source: String,
    #[serde(default, deserialize_with = "null_default")]
    pub dir: String,
}

/// Request payload for `agent task config floors set <kind> <relay|person>`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TaskConfigSetFloorRequest {
    #[serde(default)]
    pub kind: DecisionKind,
    #[serde(default)]
    pub floor: DecisionNeeds,
}

/// Reply payload for `agent task config show|checks|sources|floors`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TaskConfigReply {
    #[serde(default, deserialize_with = "null_default")]
    pub store_host: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "BTreeMap::is_empty"
    )]
    pub checks: BTreeMap<String, TaskRegisteredCheck>,
    /// Store host local checkout directories registered per source (`source -> dir`).
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "BTreeMap::is_empty"
    )]
    pub sources: BTreeMap<String, String>,
    #[serde(default)]
    pub floors: TaskDecisionFloors,
    /// Store-host install watcher health (`""` / `"running"` / `"stopped: <reason>"`).
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub install_watcher_status: String,
}

/// One action dispatched through `AgentService::tasks` and (in Phase 1b) `OP_TASKS`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "action", rename_all = "snake_case")]
pub enum TaskAction {
    /// Store metadata (`store_host`, `schema_version`, `prefixes`, and floors).
    Info,
    /// Locate whether this store holds a specific task or decision id.
    Where {
        #[serde(default, deserialize_with = "null_default")]
        id: String,
    },
    Create(TaskCreateRequest),
    Claim(TaskClaimRequest),
    Update(Box<TaskUpdateRequest>),
    Block(TaskBlockRequest),
    Done(TaskDoneRequest),
    List(TaskListRequest),
    Ready(TaskReadyRequest),
    Show {
        #[serde(default, deserialize_with = "null_default")]
        id: String,
    },
    Artifacts(TaskArtifactsRequest),
    MarkArtifactCleaned {
        #[serde(default)]
        artifact_id: i64,
    },
    /// Marks all uncleaned artifacts matching `(kind, host, ref_value)` cleaned
    /// in one store call (idempotent; returns the artifacts marked cleaned).
    MarkArtifactsCleaned(TaskMarkArtifactsCleanedRequest),
    RecordCheck(TaskRecordCheckRequest),
    RecordInstall(TaskRecordInstallRequest),
    Export,
    Import(TaskImportRequest),
    ConfigShow,
    /// Fetch the pinned registered check script content for `source` (read-only).
    ConfigCheckScript {
        #[serde(default, deserialize_with = "null_default")]
        source: String,
    },
    ConfigSetCheck(TaskConfigSetCheckRequest),
    ConfigRmCheck {
        #[serde(default, deserialize_with = "null_default")]
        source: String,
    },
    ConfigSetSource(TaskConfigSetSourceRequest),
    ConfigRmSource {
        #[serde(default, deserialize_with = "null_default")]
        source: String,
    },
    ConfigSetFloor(TaskConfigSetFloorRequest),
    DecideAsk(DecisionAskRequest),
    DecideSetNeeds(DecisionSetNeedsRequest),
    DecideAnswer(DecisionAnswerRequest),
    DecideRecord(DecisionRecordRequest),
    DecideNote(DecisionNoteRequest),
    DecideList(DecisionListRequest),
    DecideShow {
        #[serde(default, deserialize_with = "null_default")]
        id: String,
    },
}

impl TaskAction {
    /// Reports whether this action only reads store state (mutates nothing).
    pub fn is_read_only(&self) -> bool {
        matches!(
            self,
            Self::Info
                | Self::Where { .. }
                | Self::List(_)
                | Self::Ready(_)
                | Self::Show { .. }
                | Self::Artifacts(_)
                | Self::Export
                | Self::ConfigShow
                | Self::ConfigCheckScript { .. }
                | Self::DecideList(_)
                | Self::DecideShow { .. }
        )
    }
}

/// Wire request for the fleet task & decision layer.
///
/// Serializes with `"action": "..."` at top level alongside optional wire-level
/// `from` (claimed agent name) and `proof` (for `decide_answer` / `decide_set_needs`).
/// On the bus, `run_tasks` pairs `from` and `proof` with the bus-verified caller
/// host to construct `TaskCaller`; `AgentService::tasks` reads caller identity and
/// proof exclusively from its `&TaskCaller` argument.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TaskRequest {
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub from: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub proof: Option<AnswerProof>,
    #[serde(flatten)]
    pub action: TaskAction,
}

impl TaskRequest {
    pub fn new(action: TaskAction) -> Self {
        Self {
            from: String::new(),
            proof: None,
            action,
        }
    }

    pub fn with_from(mut self, from: impl Into<String>) -> Self {
        self.from = from.into();
        self
    }

    pub fn with_proof(mut self, proof: AnswerProof) -> Self {
        self.proof = Some(proof);
        self
    }

    /// Reports whether this request's action only reads store state.
    pub fn is_read_only(&self) -> bool {
        self.action.is_read_only()
    }
}

impl From<TaskAction> for TaskRequest {
    fn from(action: TaskAction) -> Self {
        Self::new(action)
    }
}

/// Reply payload for [`TaskAction::Info`].
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TaskStoreInfo {
    #[serde(default, deserialize_with = "null_default")]
    pub store_host: String,
    #[serde(default)]
    pub schema_version: u32,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "Vec::is_empty"
    )]
    pub prefixes: Vec<String>,
    #[serde(default)]
    pub floors: TaskDecisionFloors,
}

/// Reply payload for [`TaskAction::Where`].
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TaskWhereReply {
    #[serde(default, deserialize_with = "null_default")]
    pub id: String,
    #[serde(default)]
    pub found: bool,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub store_host: String,
    /// `"task"`, `"decision"`, or `""` when not found.
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub kind: String,
}

/// Reply payload for [`TaskAction::Show`] (`agent task show --json`).
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct TaskDetail {
    #[serde(flatten)]
    pub item: TaskItem,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "Vec::is_empty"
    )]
    pub refs: Vec<TaskRef>,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "Vec::is_empty"
    )]
    pub deps: Vec<TaskDep>,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "Vec::is_empty"
    )]
    pub children: Vec<TaskItem>,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "Vec::is_empty"
    )]
    pub decisions: Vec<Decision>,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "Vec::is_empty"
    )]
    pub notes: Vec<TaskNote>,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "Vec::is_empty"
    )]
    pub installs: Vec<TaskInstall>,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "Vec::is_empty"
    )]
    pub artifacts: Vec<TaskArtifact>,
    /// Effective registered promoted check for `item.source`, if configured on the
    /// store host (surfaced by `agent task show` on `review` tasks).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub registered_check: Option<TaskRegisteredCheck>,
    /// Registered local checkout directory on the store host for `item.source`
    /// (`agent task config sources set <source> <dir>`), empty when unregistered.
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub registered_source_dir: String,
    /// Latest install-check skip reason per still-waiting target host (omits
    /// hosts that already have a row in `installs`).
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "BTreeMap::is_empty"
    )]
    pub install_skips: BTreeMap<String, String>,
}

/// Reply payload for [`TaskAction::Block`] (`agent task block --json`).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TaskBlockReply {
    #[serde(default, deserialize_with = "null_default")]
    pub item_id: String,
    #[serde(default)]
    pub state: TaskState,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub decision_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub needs: Option<DecisionNeeds>,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub blocked_reason: String,
    /// True when the item was moved to `blocked` via a blocking decision
    /// (`task block --decision` / `--ask`); only such items auto-unblock when
    /// their last open blocking decision closes.
    #[serde(default, skip_serializing_if = "is_false")]
    pub blocked_by_decision: bool,
}

/// Reply payload for [`TaskAction::DecideShow`] (`agent decide show --json`).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct DecisionDetail {
    #[serde(flatten)]
    pub decision: Decision,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "Vec::is_empty"
    )]
    pub notes: Vec<DecisionNote>,
    /// Other decision IDs backed by the same `relayed_msg_ref` (empty when unique
    /// or non-relayed).
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "Vec::is_empty"
    )]
    pub shared_msg_decisions: Vec<String>,
}

/// Reply payload for [`TaskAction::DecideAnswer`] (`agent decide answer --json`).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct DecisionAnswerReply {
    #[serde(flatten)]
    pub decision: Decision,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "Vec::is_empty"
    )]
    pub unblocked: Vec<String>,
}

/// Reply payload for [`TaskAction::DecideRecord`] (`agent decide record --json`).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct DecisionRecordReply {
    #[serde(flatten)]
    pub decision: Decision,
    /// Other decision IDs already backed by the same `relayed_msg_ref`.
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "Vec::is_empty"
    )]
    pub shared_msg_decisions: Vec<String>,
}

/// Store metadata line in JSONL exports (`TaskExportRecord::Meta`).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TaskExportMeta {
    #[serde(default)]
    pub schema_version: u32,
    #[serde(default, deserialize_with = "null_default")]
    pub store_host: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "Vec::is_empty"
    )]
    pub prefixes: Vec<String>,
    #[serde(default)]
    pub next_task_seq: i64,
    #[serde(default)]
    pub next_decision_seq: i64,
}

/// One JSONL record written by `task export` and read by `task import`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "record", rename_all = "snake_case")]
pub enum TaskExportRecord {
    Meta(TaskExportMeta),
    Item(TaskItem),
    Dep(TaskDep),
    Ref(TaskRef),
    Install(TaskInstall),
    Note(TaskNote),
    Artifact(TaskArtifact),
    Decision(Decision),
    DecisionNote(DecisionNote),
}

/// Reply payload for [`TaskAction::Export`].
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TaskExportReply {
    #[serde(default, deserialize_with = "null_default")]
    pub jsonl: String,
}

/// Reply payload for [`TaskAction::Import`].
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TaskImportReply {
    #[serde(default)]
    pub items: usize,
    #[serde(default)]
    pub deps: usize,
    #[serde(default)]
    pub refs: usize,
    #[serde(default)]
    pub installs: usize,
    #[serde(default)]
    pub notes: usize,
    #[serde(default)]
    pub artifacts: usize,
    #[serde(default)]
    pub decisions: usize,
    #[serde(default)]
    pub decision_notes: usize,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "Vec::is_empty"
    )]
    pub prefixes_added: Vec<String>,
}

/// Reply payload for [`TaskAction::RecordCheck`].
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TaskCheckReply {
    pub item: TaskItem,
    #[serde(default, skip_serializing_if = "is_false")]
    pub moved_to_green: bool,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub reason: String,
}

/// Wire reply returned by `AgentService::tasks` and (in Phase 1b) `OP_TASKS`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "reply", content = "data", rename_all = "snake_case")]
#[allow(clippy::large_enum_variant)]
pub enum TaskReply {
    Info(TaskStoreInfo),
    Where(TaskWhereReply),
    Item(TaskItem),
    Items(Vec<TaskItem>),
    Detail(TaskDetail),
    Blocked(TaskBlockReply),
    CheckRecorded(TaskCheckReply),
    Artifacts(Vec<TaskArtifact>),
    Artifact(TaskArtifact),
    Export(TaskExportReply),
    Import(TaskImportReply),
    Config(TaskConfigReply),
    CheckScript(TaskCheckScriptReply),
    Decision(Decision),
    Decisions(Vec<Decision>),
    DecisionDetail(DecisionDetail),
    DecisionAnswered(DecisionAnswerReply),
    DecisionRecorded(DecisionRecordReply),
    DecisionNote(DecisionNote),
}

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
}

/// Wire reply returned by `OP_PRACTICE`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "reply", content = "data", rename_all = "snake_case")]
#[allow(clippy::large_enum_variant)]
pub enum PracticeReply {
    Meta(Option<PracticeMeta>),
    Bundle(PracticeBundle),
}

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
    /// `"waiting_turn_end"`, `"handoff"`, `"stopping"`, `"restarting"`,
    /// `"restarted"`, `"skipped"`, or `"failed"`.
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
}
