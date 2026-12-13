//! Following the bus: what `agent events --all-hosts --json --all-kinds` prints, what each
//! line means for the view, and the bookkeeping that keeps reads from overlapping.
//!
//! The model reads no host on a timer. The host starts and stops following; the model reads
//! the active slices of the view when following starts, when a person refreshes or acts,
//! when a new slice becomes wanted, and whenever its bus connection is made again (nothing
//! is replayed). It reads only the affected slices of one host when a line says that host
//! changed, or the `sessions` slice when that host's tokens are still being counted and the
//! last read counted more of them. Routine status and turn-boundary lines (`PreToolUse`,
//! `Stop`, `UserPromptSubmit`, `SessionStart`, …) update the row in place.

use std::collections::{BTreeMap, BTreeSet};

use agent_manage::{DecisionDetail, MessageLine, Slice, TaskDetail};
pub use agent_wire::{KindedEvent, TaskReply};
use serde::Deserialize;

/// One status event: what an agent reported (not the resolved status; a host read corrects it).
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
pub struct StatusEvent {
    #[serde(default)]
    pub host: String,
    #[serde(default)]
    pub agent: String,
    #[serde(default)]
    pub status: String,
    #[serde(default)]
    pub end_reason: String,
    /// The hook (or report) that published it: `SessionStart`, `Stop`, `PreToolUse`, …
    #[serde(default)]
    pub event: String,
    #[serde(default)]
    pub detail: String,
    #[serde(default)]
    pub tool: String,
    /// Active harness session id when known (omitted by older hosts).
    #[serde(default)]
    pub session_id: String,
    /// Transcript file path when known (omitted by older hosts).
    #[serde(default)]
    pub transcript: String,
    /// RFC 3339.
    #[serde(default)]
    pub at: String,
}

impl StatusEvent {
    /// Whether this event only moves its agent's status in place: tool-level hooks and
    /// `UserPromptSubmit`. `waiting` (whose `tool_input` is read over `OP_MANAGE` rather
    /// than pushed on the event bus), `Stop`, `SessionStart`, `ended`, and unknown events
    /// read the host.
    pub fn in_place(&self) -> bool {
        self.status != "ended"
            && self.status != "waiting"
            && matches!(
                self.event.as_str(),
                "PreToolUse"
                    | "PostToolUse"
                    | "PostToolUseFailure"
                    | "PostToolBatch"
                    | "Notification"
                    | "PreCompact"
                    | "PreInvocation"
                    | "UserPromptSubmit"
            )
    }
}

/// One line of the stream.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BusLine {
    /// The stream's bus connection was made (again): whatever happened meanwhile is lost.
    Connected,
    /// This host's own bus isn't up yet (or just went down); `Connected` follows when it is.
    Waiting,
    Status(StatusEvent),
    /// An agent was spawned or removed (`change` on the wire).
    Agent {
        host: String,
        agent: String,
        change: String,
        reason: String,
    },
    /// A session reported `event`; `agent` names its agent, whose own status line follows.
    Session {
        host: String,
        agent: Option<String>,
        harness: String,
        session_id: String,
        event: String,
        status: String,
    },
    /// A peer's link came up or dropped; on connecting, one `up` per host already alive.
    Alive {
        host: String,
        up: bool,
    },
    /// A part of a host's store changed (`what`: `friction`, `history`, `roster`, `tasks`,
    /// `decisions`, or `""` from an older host).
    Changed {
        host: String,
        what: String,
        id: String,
    },
    /// One message step recorded on its destination host (`MessageLine`).
    Message(MessageLine),
}

#[derive(Deserialize)]
struct KindOnly {
    #[serde(default)]
    kind: String,
}

#[derive(Deserialize)]
struct Raw {
    #[serde(default)]
    host: String,
    #[serde(default)]
    agent: Option<String>,
    #[serde(default)]
    change: Option<String>,
    #[serde(default)]
    reason: Option<String>,
    #[serde(default)]
    harness: Option<String>,
    #[serde(default)]
    session_id: Option<String>,
    #[serde(default)]
    event: Option<String>,
    #[serde(default)]
    status: Option<String>,
    #[serde(default)]
    up: Option<bool>,
    #[serde(default)]
    what: Option<String>,
    #[serde(default)]
    id: Option<String>,
}

impl BusLine {
    /// One line of `agent events --json`; `None` for anything else (blank, not JSON, a kind
    /// this manager doesn't know, a line missing what its kind needs).
    pub fn parse(line: &str) -> Option<BusLine> {
        let line = line.trim();
        if !line.starts_with('{') {
            return None;
        }
        let kind: KindOnly = serde_json::from_str(line).ok()?;
        match kind.kind.as_str() {
            "connected" => return Some(BusLine::Connected),
            "waiting" => return Some(BusLine::Waiting),
            "message" => {
                let m: MessageLine = serde_json::from_str(line).ok()?;
                if m.msg.is_empty() || m.host().is_empty() {
                    return None;
                }
                return Some(BusLine::Message(m));
            }
            // A status line from an `agent` that prints no kind is a status event.
            "" | "status" => {
                let e: StatusEvent = serde_json::from_str(line).ok()?;
                if e.host.is_empty() || e.agent.is_empty() {
                    return None;
                }
                return Some(BusLine::Status(e));
            }
            _ => {}
        }
        let raw: Raw = serde_json::from_str(line).ok()?;
        if raw.host.is_empty() {
            return None;
        }
        let host = raw.host;
        let agent = raw.agent.filter(|a| !a.is_empty());
        Some(match kind.kind.as_str() {
            "agent" => BusLine::Agent {
                host,
                agent: agent?,
                change: raw.change.unwrap_or_default(),
                reason: raw.reason.unwrap_or_default(),
            },
            "session" => BusLine::Session {
                host,
                agent,
                harness: raw.harness.unwrap_or_default(),
                session_id: raw.session_id.unwrap_or_default(),
                event: raw.event.unwrap_or_default(),
                status: raw.status.unwrap_or_default(),
            },
            "alive" => BusLine::Alive { host, up: raw.up? },
            "changed" => BusLine::Changed {
                host,
                what: raw.what.unwrap_or_default(),
                id: raw.id.unwrap_or_default(),
            },
            _ => return None,
        })
    }

    /// Converts a typed [`KindedEvent`] (for example from a `control.sock`
    /// `ControlEvent`) into a [`BusLine`], returning `None` for kinds the
    /// manager model does not consume (`Focus`, `ClientFocus`) or events
    /// missing required fields.
    pub fn from_kinded(ev: &KindedEvent) -> Option<BusLine> {
        match ev {
            KindedEvent::Waiting { .. } => Some(BusLine::Waiting),
            KindedEvent::Connected { .. } => Some(BusLine::Connected),
            KindedEvent::Status(e) => {
                if e.host.is_empty() || e.agent.is_empty() {
                    return None;
                }
                Some(BusLine::Status(StatusEvent {
                    host: e.host.clone(),
                    agent: e.agent.clone(),
                    status: e.status.clone(),
                    end_reason: e.end_reason.clone(),
                    event: e.event.clone(),
                    detail: e.detail.clone(),
                    tool: e.tool.clone(),
                    session_id: e.session_id.clone(),
                    transcript: e.transcript.clone(),
                    at: e.at.format_or_empty(),
                }))
            }
            KindedEvent::Agent(e) => {
                if e.host.is_empty() || e.agent.is_empty() {
                    return None;
                }
                Some(BusLine::Agent {
                    host: e.host.clone(),
                    agent: e.agent.clone(),
                    change: e.change.clone(),
                    reason: e.reason.clone(),
                })
            }
            KindedEvent::Session(e) => {
                if e.host.is_empty() {
                    return None;
                }
                Some(BusLine::Session {
                    host: e.host.clone(),
                    agent: (!e.agent.is_empty()).then(|| e.agent.clone()),
                    harness: e.harness.clone(),
                    session_id: e.session_id.clone(),
                    event: e.event.clone(),
                    status: e.status.clone(),
                })
            }
            KindedEvent::Changed(e) => {
                if e.host.is_empty() {
                    return None;
                }
                Some(BusLine::Changed {
                    host: e.host.clone(),
                    what: e.what.clone(),
                    id: e.id.clone(),
                })
            }
            KindedEvent::Message(m) => {
                if m.msg.is_empty() || m.host().is_empty() {
                    return None;
                }
                Some(BusLine::Message(m.clone()))
            }
            KindedEvent::Alive { host, up, .. } => {
                if host.is_empty() {
                    return None;
                }
                Some(BusLine::Alive {
                    host: host.clone(),
                    up: *up,
                })
            }
            KindedEvent::Focus(_) | KindedEvent::ClientFocus(_) => None,
        }
    }
}

/// Whether the model follows the bus, and if not, why.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub enum Follow {
    /// Not following: switched off, or a fixture with no `agent` to run.
    #[default]
    Off,
    On,
    /// The stream runs, but this host's own bus isn't up: it connects when the bus does.
    Waiting,
    /// The stream ended (`agent` failed or exited); a person's refresh starts it again.
    Ended(String),
}

/// How a bus stream ended.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Ended {
    pub why: String,
    /// It had connected: its subscription closed, so starting it again is worth it. One
    /// that never connected (an `agent` without `--all-kinds`, no bus) would only fail again.
    pub connected: bool,
}

/// Splits comma-separated host entries, trims whitespace, drops empty entries,
/// and deduplicates while preserving order.
pub(crate) fn normalize_hosts<I, S>(hosts: I) -> Vec<String>
where
    I: IntoIterator<Item = S>,
    S: AsRef<str>,
{
    let mut out = Vec::new();
    for h in hosts {
        for part in h.as_ref().split(',') {
            let name = part.trim();
            if !name.is_empty() && !out.iter().any(|x| x == name) {
                out.push(name.to_string());
            }
        }
    }
    out
}

/// A whole-view read to start, numbered so its answer is applied only where nothing newer
/// about the same `(host, slice)` was applied first.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ViewRead {
    pub seq: u64,
    /// Slices requested (empty means all slices).
    pub slices: Vec<Slice>,
    /// Bypass peers' reply cache (true for event-triggered reads, false for plain refreshes).
    pub fresh: bool,
}

/// A host read to start, numbered so its answer is applied only where nothing newer about
/// the same `(host, slice)` was applied first.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HostRead {
    pub host: String,
    pub seq: u64,
    /// Slices requested (empty means all slices).
    pub slices: Vec<Slice>,
    /// Bypass the host's reply cache (true for event-triggered reads).
    pub fresh: bool,
    /// Include departed agents (`--departed`) when reading `Slice::Agents`: `true` only
    /// when the departed set may have changed (`agent removed` or a host coming up), so
    /// `Status`/`Stop`/`SessionStart`/`spawned` reads stay cheap and keep existing departed rows.
    pub departed: bool,
}

/// Which fleet item kind a single-item refresh reads (`agent task show` or `agent decide show`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum ItemKind {
    Task,
    Decision,
}

impl ItemKind {
    pub fn slice(self) -> Slice {
        match self {
            ItemKind::Task => Slice::Tasks,
            ItemKind::Decision => Slice::Decisions,
        }
    }
}

/// Maximum concurrent single-item reads (`agent task/decide show --json`) in flight at
/// once. Exceeding this cap falls back to a single fleet slice refresh.
pub const MAX_IN_FLIGHT_ITEM_READS: usize = 4;

/// Validates that `id` has the exact `<host>-t<n>` (Task) or `<host>-d<n>` (Decision) shape
/// produced by the task store, rejecting empty strings, flags (`--...`), whitespace, control
/// chars, oversized ids, or cross-kind ids.
pub fn is_valid_item_id(kind: ItemKind, id: &str) -> bool {
    if id.is_empty() || id.len() > 84 {
        return false;
    }
    let sep = match kind {
        ItemKind::Task => "-t",
        ItemKind::Decision => "-d",
    };
    let Some((host, num)) = id.rsplit_once(sep) else {
        return false;
    };
    if host.is_empty() || host.len() > 64 {
        return false;
    }
    let mut hb = host.bytes();
    let Some(first) = hb.next() else {
        return false;
    };
    if !first.is_ascii_alphanumeric() {
        return false;
    }
    if !hb.all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-')) {
        return false;
    }
    if num.is_empty() || num.len() > 18 {
        return false;
    }
    let mut nb = num.bytes();
    let Some(first_digit) = nb.next() else {
        return false;
    };
    if !matches!(first_digit, b'1'..=b'9') {
        return false;
    }
    nb.all(|b| b.is_ascii_digit())
}

/// A single-item read to start after `Changed { what: "tasks" | "decisions", id }` (or when
/// selecting a task/decision to load its full detail).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ItemRead {
    pub seq: u64,
    pub kind: ItemKind,
    pub id: String,
}

impl ItemRead {
    /// Maps this item detail read (`task show` / `decide show`) to its typed
    /// `OP_TASKS` RPC call targeting the fleet task store (`"tasks"`).
    pub fn to_rpc(&self) -> crate::commands::ActionRpc {
        let action = match self.kind {
            ItemKind::Task => agent_wire::TaskAction::Show {
                id: self.id.clone(),
            },
            ItemKind::Decision => agent_wire::TaskAction::DecideShow {
                id: self.id.clone(),
            },
        };
        let req = agent_wire::TaskRequest::new(action);
        crate::commands::ActionRpc {
            op: agent_wire::OP_TASKS,
            target: crate::commands::RpcTarget::Tasks,
            payload: serde_json::to_value(&req)
                .expect("TaskRequest Show/DecideShow serialization cannot fail"),
        }
    }

    /// Converts a typed `OP_TASKS` [`TaskReply`] returned for [`Self::to_rpc`]
    /// into the [`ItemAnswer`] expected by [`crate::Model::item_read_done`].
    pub fn answer(&self, reply: TaskReply) -> Result<ItemAnswer, String> {
        match (self.kind, reply) {
            (ItemKind::Task, TaskReply::Detail(detail)) => {
                Ok(ItemAnswer::Task(Box::new(detail.into())))
            }
            (ItemKind::Decision, TaskReply::DecisionDetail(detail)) => {
                Ok(ItemAnswer::Decision(Box::new(detail.into())))
            }
            (ItemKind::Task, other) => Err(format!(
                "unexpected task show reply for {}: expected detail, got {}",
                self.id,
                task_reply_kind(&other)
            )),
            (ItemKind::Decision, other) => Err(format!(
                "unexpected decide show reply for {}: expected decision_detail, got {}",
                self.id,
                task_reply_kind(&other)
            )),
        }
    }
}

fn task_reply_kind(reply: &TaskReply) -> &'static str {
    match reply {
        TaskReply::Info(_) => "info",
        TaskReply::Where(_) => "where",
        TaskReply::Item(_) => "item",
        TaskReply::Items(_) => "items",
        TaskReply::Detail(_) => "detail",
        TaskReply::Blocked(_) => "blocked",
        TaskReply::CheckRecorded(_) => "check_recorded",
        TaskReply::Artifacts(_) => "artifacts",
        TaskReply::Artifact(_) => "artifact",
        TaskReply::Export(_) => "export",
        TaskReply::Import(_) => "import",
        TaskReply::Config(_) => "config",
        TaskReply::CheckScript(_) => "check_script",
        TaskReply::Decision(_) => "decision",
        TaskReply::Decisions(_) => "decisions",
        TaskReply::DecisionDetail(_) => "decision_detail",
        TaskReply::DecisionAnswered(_) => "decision_answered",
        TaskReply::DecisionRecorded(_) => "decision_recorded",
        TaskReply::DecisionNote(_) => "decision_note",
        TaskReply::PracticeProposal(_) => "practice_proposal",
        TaskReply::PracticeProposals(_) => "practice_proposals",
        TaskReply::OutboxApplied(_) => "outbox_applied",
    }
}

/// What a single-item read (`agent task show <id> --json` or `agent decide show <id> --json`)
/// returns to [`crate::Model::item_read_done`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ItemAnswer {
    Task(Box<TaskDetail>),
    Decision(Box<DecisionDetail>),
}

/// Which reads run, and which answer each `(host, slice)` or fleet item shows.
#[derive(Debug, Clone, Default)]
pub struct Reads {
    /// The last number given to a read (or to a link drop, which outranks older reads).
    pub(crate) last: u64,
    /// The whole-view read running, by its number and slices.
    pub(crate) full: Option<ViewRead>,
    /// Slices asked for a whole-view read while one was already running (a new connection
    /// or a newly wanted slice).
    pub(crate) full_again: BTreeSet<Slice>,
    /// Whether the queued `full_again` read was triggered by an event (`fresh: true`).
    pub(crate) full_again_fresh: bool,
    /// Each host's own read running, by its number.
    pub(crate) hosts: BTreeMap<String, u64>,
    /// The number of what each `(host, slice)` shows now: an older answer is dropped.
    pub(crate) shown: BTreeMap<(String, Slice), u64>,
    /// Per-host slices that changed while a read covering them ran: read again when it's in.
    pub(crate) stale: BTreeMap<String, BTreeSet<Slice>>,
    /// Hosts whose queued `stale` agents read must ask for `--departed` (e.g. a `removed`
    /// event arrived while another read for that host was in flight).
    pub(crate) stale_departed: BTreeSet<String>,
    /// Task store hosts outside `Model::hosts` whose `Alive { up: false }` arrived, so a
    /// later `Alive { up: true }` knows to refresh fleet slices.
    pub(crate) fleet_host_down: BTreeSet<String>,
    /// The number of what each fleet slice (`Tasks`, `Decisions`) shows now.
    pub(crate) fleet_shown: BTreeMap<Slice, u64>,
    /// Single-item reads (`task show` / `decide show`) currently running, by `(kind, id)`.
    pub(crate) items_in_flight: BTreeMap<(ItemKind, String), u64>,
    /// The newest sequence number applied for each single `(kind, id)`.
    pub(crate) items_shown: BTreeMap<(ItemKind, String), u64>,
    /// Single items that changed while their own item read ran: read again once it finishes
    /// (a whole-view read running meanwhile doesn't hold them).
    pub(crate) items_stale: BTreeSet<(ItemKind, String)>,
    /// Hosts whose link came up while the whole view was read: read again only if that
    /// read found them unreachable (connecting names every live host once).
    pub(crate) came_up: BTreeSet<String>,
    /// Hosts whose own read failed: bus lines don't read them again (a peer that won't
    /// answer `manage` would be read on every tool call) until their link comes up, the
    /// whole view is read, or a person refreshes.
    pub(crate) failed: BTreeSet<String>,
    /// Each host's uncounted tokens at its last read: while a read counts more, read again.
    pub(crate) pending: BTreeMap<String, i64>,
    /// Highest `(bus_instance, host_ver)` already reflected in `view` per
    /// `(host, slice)` (host slices and fleet slices on `tasks_host`).
    /// Tracking per slice ensures a read of one slice never suppresses a
    /// pending or incoming backstop refresh for another slice.
    pub(crate) slice_vers: BTreeMap<(String, Slice), (String, u64)>,
    /// Coalesced `(bus_instance, host_ver)` per `(host, slice)` from a
    /// `host_ver`-stamped `Changed` event received while a read covering that
    /// host or fleet was already in flight; dropped with zero follow-up read
    /// when the in-flight answer lands at `>= host_ver` for that slice.
    pub(crate) pending_slice_vers: BTreeMap<(String, Slice), (String, u64)>,
}

impl Reads {
    pub(crate) fn next(&mut self) -> u64 {
        self.last += 1;
        self.last
    }

    /// Whether any read runs.
    pub fn busy(&self) -> bool {
        self.full.is_some() || !self.hosts.is_empty() || !self.items_in_flight.is_empty()
    }

    /// Whether an answer numbered `seq` about `(host, slice)` is newer than what it shows.
    pub(crate) fn fresh_slice(&self, host: &str, slice: Slice, seq: u64) -> bool {
        self.shown
            .get(&(host.to_string(), slice))
            .is_none_or(|&s| s < seq)
    }

    /// Whether an answer numbered `seq` is newer for at least one host slice in `slices`.
    pub(crate) fn fresh_any(&self, host: &str, slices: &[Slice], seq: u64) -> bool {
        let slices = if slices.is_empty() {
            &Slice::HOST_ALL[..]
        } else {
            slices
        };
        slices
            .iter()
            .filter(|s| s.is_host())
            .any(|&s| self.fresh_slice(host, s, seq))
    }

    /// Whether an answer numbered `seq` is newer than every host slice currently shown for `host`.
    pub(crate) fn fresh_all(&self, host: &str, seq: u64) -> bool {
        Slice::HOST_ALL
            .iter()
            .all(|&s| self.fresh_slice(host, s, seq))
    }

    pub(crate) fn mark_shown(&mut self, host: &str, slice: Slice, seq: u64) {
        if slice.is_host() {
            self.shown.insert((host.to_string(), slice), seq);
        }
    }

    pub(crate) fn mark_slices_shown(&mut self, host: &str, slices: &[Slice], seq: u64) {
        let slices = if slices.is_empty() {
            &Slice::HOST_ALL[..]
        } else {
            slices
        };
        for &s in slices {
            self.mark_shown(host, s, seq);
        }
    }

    pub(crate) fn mark_stale(&mut self, host: &str, slices: &[Slice]) {
        let slices = if slices.is_empty() {
            &Slice::HOST_ALL[..]
        } else {
            slices
        };
        let entry = self.stale.entry(host.to_string()).or_default();
        entry.extend(slices.iter().copied().filter(|s| s.is_host()));
    }

    /// Whether a full-slice answer numbered `seq` is newer than what `slice` (`Tasks` or
    /// `Decisions`) currently shows.
    pub(crate) fn fresh_fleet(&self, slice: Slice, seq: u64) -> bool {
        self.fleet_shown.get(&slice).is_none_or(|&s| s < seq)
    }

    /// Whether a single-item read numbered `seq` is newer than both the last full read of
    /// its slice and the last single-item read of `(kind, id)`.
    pub(crate) fn fresh_item(&self, kind: ItemKind, id: &str, seq: u64) -> bool {
        self.fresh_fleet(kind.slice(), seq)
            && self
                .items_shown
                .get(&(kind, id.to_string()))
                .is_none_or(|&s| s < seq)
    }

    /// Whether `(kind, id)` already shows a single-item answer newer than `seq`.
    pub(crate) fn item_newer_than(&self, kind: ItemKind, id: &str, seq: u64) -> bool {
        self.items_shown
            .get(&(kind, id.to_string()))
            .is_some_and(|&s| s > seq)
    }

    /// Whether a host's tokens are still being counted and this read counted more: worth
    /// reading again, with no timer (it stops when a read counts nothing new).
    pub(crate) fn counting(&mut self, host: &str, pending: i64) -> bool {
        if pending <= 0 {
            self.pending.remove(host);
            return false;
        }
        let before = self.pending.insert(host.to_string(), pending);
        before.is_none_or(|b| pending < b)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_each_kind_and_skips_the_rest() {
        let status = r#"{"host":"hub","agent":"api","status":"processing","event":"PreToolUse","detail":"Bash: ls","tool":"Bash","session_id":"s1","transcript":"/tmp/s1.jsonl","at":"2026-12-03T15:39:54-06:00"}"#;
        match BusLine::parse(status) {
            Some(BusLine::Status(e)) => {
                assert_eq!((e.host.as_str(), e.agent.as_str()), ("hub", "api"));
                assert_eq!(e.session_id, "s1");
                assert_eq!(e.transcript, "/tmp/s1.jsonl");
                assert!(e.in_place());
            }
            other => panic!("{other:?}"),
        }
        let ended = r#"{"kind":"status","host":"hub","agent":"api","status":"ended","end_reason":"quit","event":"report"}"#;
        assert!(
            matches!(BusLine::parse(ended), Some(BusLine::Status(e)) if e.end_reason == "quit" && !e.in_place())
        );
        assert_eq!(
            BusLine::parse(r#"{"kind":"connected","reason":"start","at":"t"}"#),
            Some(BusLine::Connected)
        );
        assert_eq!(
            BusLine::parse(r#"{"kind":"waiting","for":"bus","host":"hub","at":"t"}"#),
            Some(BusLine::Waiting)
        );
        assert_eq!(
            BusLine::parse(
                r#"{"kind":"agent","host":"hub","agent":"web","change":"removed","reason":"cleanup","at":"t"}"#
            ),
            Some(BusLine::Agent {
                host: "hub".into(),
                agent: "web".into(),
                change: "removed".into(),
                reason: "cleanup".into(),
            })
        );
        assert_eq!(
            BusLine::parse(
                r#"{"kind":"session","host":"phone","harness":"claude","session_id":"s1","event":"Stop","status":"idle","agent":null}"#
            ),
            Some(BusLine::Session {
                host: "phone".into(),
                agent: None,
                harness: "claude".into(),
                session_id: "s1".into(),
                event: "Stop".into(),
                status: "idle".into(),
            })
        );
        assert_eq!(
            BusLine::parse(r#"{"kind":"session","host":"hub","event":"Stop","agent":"api"}"#),
            Some(BusLine::Session {
                host: "hub".into(),
                agent: Some("api".into()),
                harness: String::new(),
                session_id: String::new(),
                event: "Stop".into(),
                status: String::new(),
            })
        );
        assert_eq!(
            BusLine::parse(r#"{"kind":"alive","host":"phone","up":false}"#),
            Some(BusLine::Alive {
                host: "phone".into(),
                up: false
            })
        );
        assert_eq!(
            BusLine::parse(r#"{"kind":"changed","host":"hub","what":"friction","id":"34"}"#),
            Some(BusLine::Changed {
                host: "hub".into(),
                what: "friction".into(),
                id: "34".into(),
            })
        );
        let msg = r#"{"kind":"message","type":"message","id":42,"msg":"hub:7","origin":"phone","from":"lead@phone","to":"api@hub","at":"2026-12-04T12:00:00Z","state":"delivered","via":"bus","preview":"run checks"}"#;
        assert_eq!(
            BusLine::parse(msg),
            Some(BusLine::Message(MessageLine {
                r#type: "message".into(),
                id: 42,
                msg: "hub:7".into(),
                origin: "phone".into(),
                from: "lead@phone".into(),
                to: "api@hub".into(),
                at: agent_manage::Time::parse_rfc3339("2026-12-04T12:00:00Z").unwrap(),
                state: "delivered".into(),
                via: "bus".into(),
                preview: "run checks".into(),
            }))
        );
        for skip in [
            "",
            "Watching status events of every agent",
            "{not json",
            r#"{"status":"idle"}"#,
            r#"{"host":"hub","status":"idle"}"#,
            r#"{"kind":"agent","host":"hub"}"#,
            r#"{"kind":"agent","host":"hub","agent":null}"#,
            r#"{"kind":"alive","host":"hub"}"#,
            r#"{"kind":"message","id":1}"#,
            r#"{"kind":"message","msg":"nohost"}"#,
            r#"{"kind":"weather","host":"hub"}"#,
        ] {
            assert_eq!(BusLine::parse(skip), None, "{skip}");
        }
    }

    #[test]
    fn tool_hooks_and_user_prompt_submit_stay_in_place() {
        for (event, status, yes) in [
            ("PreToolUse", "processing", true),
            ("PostToolUse", "processing", true),
            ("PostToolUseFailure", "processing", true),
            ("PostToolBatch", "processing", true),
            ("Notification", "idle", true),
            ("Notification", "waiting", false),
            ("PermissionRequest", "waiting", false),
            ("PreCompact", "processing", true),
            ("PreInvocation", "processing", true),
            ("UserPromptSubmit", "processing", true),
            ("SessionStart", "idle", false),
            ("Stop", "idle", false),
            ("StopFailure", "idle", false),
            ("SessionEnd", "ended", false),
            ("TerminalClosed", "ended", false),
            ("report", "ended", false),
            ("trust-declined", "ended", false),
            ("interrupted", "idle", false),
            ("SessionMoved", "idle", false),
            ("adopted", "idle", false),
            ("revived", "processing", false),
            ("something new", "processing", false),
            ("PreToolUse", "ended", false),
            ("UserPromptSubmit", "ended", false),
        ] {
            let e = StatusEvent {
                event: event.into(),
                status: status.into(),
                ..Default::default()
            };
            assert_eq!(e.in_place(), yes, "{event} {status}");
        }
    }

    #[test]
    fn counting_reads_again_only_while_a_read_counts_more() {
        let mut r = Reads::default();
        assert!(r.counting("hub", 9));
        assert!(r.counting("hub", 4));
        assert!(!r.counting("hub", 4));
        assert!(!r.counting("hub", 0));
        assert!(r.counting("hub", 3), "a new batch after it finished");
        assert!(!r.counting("laptop", 0));
    }

    #[test]
    fn validates_task_and_decision_item_ids() {
        assert!(is_valid_item_id(ItemKind::Task, "hub-t1"));
        assert!(is_valid_item_id(ItemKind::Task, "my-host.2_a-t42"));
        assert!(is_valid_item_id(ItemKind::Decision, "hub-d17"));

        assert!(!is_valid_item_id(ItemKind::Task, "hub-d1"));
        assert!(!is_valid_item_id(ItemKind::Decision, "hub-t1"));
        assert!(!is_valid_item_id(ItemKind::Task, "--help"));
        assert!(!is_valid_item_id(ItemKind::Task, "-host-t1"));
        assert!(!is_valid_item_id(ItemKind::Task, "hub-t0"));
        assert!(!is_valid_item_id(ItemKind::Task, "hub-t01"));
        assert!(!is_valid_item_id(ItemKind::Task, "hub-t1 "));
        assert!(!is_valid_item_id(ItemKind::Task, "../hub-t1"));
        assert!(!is_valid_item_id(ItemKind::Task, ""));
        assert!(!is_valid_item_id(
            ItemKind::Task,
            &format!("{}-t1", "a".repeat(65))
        ));
    }

    #[test]
    fn normalize_hosts_splits_trims_and_deduplicates() {
        assert_eq!(
            normalize_hosts([" hub , laptop ", "", "phone,hub", "  "]),
            vec!["hub", "laptop", "phone"]
        );
        assert!(normalize_hosts::<_, &str>([]).is_empty());
    }

    #[test]
    fn bus_line_from_kinded_matches_parse_across_all_variants() {
        use agent_wire::{
            AgentChangeEvent, ChangedEvent, ClientFocus, FocusEvent, SessionEvent,
            StatusEvent as WireStatusEvent, Time,
        };

        let at = Time::date_utc(2026, 12, 9, 10, 20, 30, 500_000_000);
        let cases = vec![
            KindedEvent::Waiting {
                for_: "bus".into(),
                host: "hub".into(),
                at,
            },
            KindedEvent::Connected {
                reason: "start".into(),
                at,
            },
            KindedEvent::Status(WireStatusEvent {
                host: "hub".into(),
                agent: "lead".into(),
                status: "processing".into(),
                end_reason: String::new(),
                event: "PreToolUse".into(),
                detail: "cargo test".into(),
                tool: "Bash".into(),
                session_id: "sess-1".into(),
                transcript: "/tmp/t.jsonl".into(),
                at,
                ..Default::default()
            }),
            KindedEvent::Agent(AgentChangeEvent {
                host: "hub".into(),
                agent: "helper".into(),
                change: "removed".into(),
                reason: "cleanup".into(),
                ..Default::default()
            }),
            KindedEvent::Session(SessionEvent {
                host: "hub".into(),
                harness: "claude".into(),
                session_id: "s1".into(),
                event: "Stop".into(),
                status: "idle".into(),
                agent: "lead".into(),
                at,
            }),
            KindedEvent::Session(SessionEvent {
                host: "hub".into(),
                harness: "claude".into(),
                session_id: "s2".into(),
                event: "Stop".into(),
                status: "idle".into(),
                agent: String::new(),
                at,
            }),
            KindedEvent::Changed(ChangedEvent {
                host: "hub".into(),
                what: "tasks".into(),
                id: "hub-t42".into(),
                at,
            }),
            KindedEvent::Message(MessageLine {
                r#type: "message".into(),
                id: 7,
                msg: "hub:7".into(),
                origin: "laptop".into(),
                from: "lead@laptop".into(),
                to: "worker@hub".into(),
                at,
                state: "delivered".into(),
                via: "bus".into(),
                preview: "go".into(),
            }),
            KindedEvent::Alive {
                host: "laptop".into(),
                up: true,
                at,
            },
            KindedEvent::Focus(FocusEvent {
                host: "hub".into(),
                agent: "lead".into(),
                at,
                ..Default::default()
            }),
            KindedEvent::ClientFocus(ClientFocus {
                client: "wall".into(),
                target_host: "hub".into(),
                ns: "agents".into(),
                terminal: "agent-lead".into(),
                session: "agent-lead".into(),
                agent: Some("lead".into()),
                for_bot: None,
                at,
                ..Default::default()
            }),
        ];

        for ev in &cases {
            let wire = serde_json::to_string(ev).unwrap();
            assert_eq!(
                BusLine::from_kinded(ev),
                BusLine::parse(&wire),
                "from_kinded diverged from parse for {wire}"
            );
        }

        // Focus and ClientFocus map to None.
        assert!(BusLine::from_kinded(&cases[9]).is_none());
        assert!(BusLine::from_kinded(&cases[10]).is_none());

        // Zero timestamp on StatusEvent becomes "" instead of Go's zero date.
        let zero_status = KindedEvent::Status(WireStatusEvent {
            host: "hub".into(),
            agent: "lead".into(),
            status: "idle".into(),
            at: Time::zero(),
            ..Default::default()
        });
        assert_eq!(
            BusLine::from_kinded(&zero_status),
            Some(BusLine::Status(StatusEvent {
                host: "hub".into(),
                agent: "lead".into(),
                status: "idle".into(),
                at: String::new(),
                ..Default::default()
            }))
        );

        // Missing required fields map to None.
        assert!(
            BusLine::from_kinded(&KindedEvent::Status(WireStatusEvent {
                host: "hub".into(),
                agent: String::new(),
                ..Default::default()
            }))
            .is_none()
        );
        assert!(
            BusLine::from_kinded(&KindedEvent::Agent(AgentChangeEvent {
                host: String::new(),
                agent: "lead".into(),
                ..Default::default()
            }))
            .is_none()
        );
        assert!(
            BusLine::from_kinded(&KindedEvent::Session(SessionEvent {
                host: String::new(),
                ..Default::default()
            }))
            .is_none()
        );
        assert!(
            BusLine::from_kinded(&KindedEvent::Changed(ChangedEvent {
                host: String::new(),
                what: "tasks".into(),
                ..Default::default()
            }))
            .is_none()
        );
        assert!(
            BusLine::from_kinded(&KindedEvent::Message(MessageLine {
                msg: "no-colon".into(),
                ..Default::default()
            }))
            .is_none()
        );
        assert!(
            BusLine::from_kinded(&KindedEvent::Alive {
                host: String::new(),
                up: true,
                at,
            })
            .is_none()
        );
    }

    #[test]
    fn item_read_answer_converts_task_and_decision_replies_and_rejects_mismatches() {
        use agent_wire::{
            Decision, DecisionKind, DecisionNeeds, DecisionStatus, ProofKind, TaskItem, TaskState,
            TaskStoreInfo, Time, tasks as wire_tasks,
        };

        let now = Time::date_utc(2026, 12, 9, 11, 0, 0, 0);
        let task_read = ItemRead {
            seq: 1,
            kind: ItemKind::Task,
            id: "hub-t9".into(),
        };
        let dec_read = ItemRead {
            seq: 2,
            kind: ItemKind::Decision,
            id: "hub-d3".into(),
        };

        let wire_td = wire_tasks::TaskDetail {
            item: TaskItem {
                id: "hub-t9".into(),
                title: "wire events".into(),
                state: TaskState::InProgress,
                created_at: now,
                updated_at: now,
                version: 2,
                ..Default::default()
            },
            registered_source_dir: "/srv/rmuxai".into(),
            ..Default::default()
        };
        let wire_dd = wire_tasks::DecisionDetail {
            decision: Decision {
                id: "hub-d3".into(),
                item_id: "hub-t9".into(),
                kind: DecisionKind::Design,
                question: "Ship it?".into(),
                needs: DecisionNeeds::Relay,
                status: DecisionStatus::Answered,
                proof_kind: Some(ProofKind::UiDirect),
                asked_at: now,
                answered_at: now,
                ..Default::default()
            },
            shared_msg_decisions: vec!["hub-d4".into()],
            ..Default::default()
        };

        let task_ans = task_read
            .answer(TaskReply::Detail(wire_td.clone()))
            .expect("task detail converts");
        assert_eq!(
            task_ans,
            ItemAnswer::Task(Box::new(TaskDetail::from(wire_td.clone())))
        );

        let dec_ans = dec_read
            .answer(TaskReply::DecisionDetail(wire_dd.clone()))
            .expect("decision detail converts");
        assert_eq!(
            dec_ans,
            ItemAnswer::Decision(Box::new(DecisionDetail::from(wire_dd.clone())))
        );

        // Cross-kind and non-detail replies return clear errors.
        let cross_task = task_read
            .answer(TaskReply::DecisionDetail(wire_dd))
            .unwrap_err();
        assert!(
            cross_task.contains("expected detail, got decision_detail"),
            "{cross_task}"
        );

        let cross_dec = dec_read.answer(TaskReply::Detail(wire_td)).unwrap_err();
        assert!(
            cross_dec.contains("expected decision_detail, got detail"),
            "{cross_dec}"
        );

        let other = task_read
            .answer(TaskReply::Info(TaskStoreInfo::default()))
            .unwrap_err();
        assert!(other.contains("expected detail, got info"), "{other}");
    }
}
