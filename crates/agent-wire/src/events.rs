//! Bus events, message lines, and display-client focus records on the wire.

use serde::{Deserialize, Serialize};

use crate::serde_helpers::{is_zero_i64, lenient_time, null_default};
use crate::time::Time;
use crate::validate::{
    WireError, validate_agent, validate_bot, validate_client, validate_host, validate_terminal,
};

/// Published on `rmux/<host>/agent/<name>/status` whenever an agent's reported
/// status is recorded.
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
/// An [`AgentChangeEvent`]'s `change`: cleanup (or a failed spawn) deleted the
/// record, or a resume or revive closed its run before opening the next.
pub const AGENT_CHANGE_REMOVED: &str = "removed";

/// An [`AgentChangeEvent`]'s `reason` for [`AGENT_CHANGE_REMOVED`]: explicit `agent cleanup`.
pub const AGENT_CHANGE_REASON_CLEANUP: &str = "cleanup";
/// An [`AgentChangeEvent`]'s `reason` for [`AGENT_CHANGE_REMOVED`]: rollback after a failed spawn.
pub const AGENT_CHANGE_REASON_FAILED_SPAWN: &str = "failed_spawn";
/// An [`AgentChangeEvent`]'s `reason` for [`AGENT_CHANGE_REMOVED`]: run closed during resume or revive.
pub const AGENT_CHANGE_REASON_REPLACED: &str = "replaced";

/// Published on `rmux/<host>/agent/<name>/lifecycle` when the store records an
/// agent's spawned or removed event, after it commits.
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

/// Published on `rmux/<host>/session` when the global Claude hook records a
/// session's report for SessionStart, UserPromptSubmit, Stop, SessionEnd or
/// Notification.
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
/// A [`ChangedEvent`]'s `what`: a new practice snapshot revision was published,
/// synced locally, or materialized into harness files.
pub const CHANGED_PRACTICE: &str = "practice";
/// A [`ChangedEvent`]'s `what`: an agent's turn-boundary restart phase changed
/// (`id` carries `"<agent>:<phase>"`).
pub const CHANGED_RESTART: &str = "restart";
/// A [`ChangedEvent`]'s `what`: session tracking state changed (`untrack`/`track`).
pub const CHANGED_SESSIONS: &str = "sessions";
/// A [`ChangedEvent`]'s `what`: host data/backups/pruned tables/scripts/briefs changed.
pub const CHANGED_DATA: &str = "data";
/// A [`ChangedEvent`]'s `what`: `agent run` jobs changed (`create_job`, end, or gone).
pub const CHANGED_JOBS: &str = "jobs";
/// A [`ChangedEvent`]'s `what`: findings or finding routing owners changed.
pub const CHANGED_FINDINGS: &str = "findings";
/// A [`ChangedEvent`]'s `what`: agent state or host-level agent metadata changed.
pub const CHANGED_STATE: &str = "state";
/// A [`ChangedEvent`]'s `what`: agents slice tables (`agents`, `runs`,
/// `agent_events`, `state`, `messages`) changed — emitted locally on the
/// version-funnel fan-out by the store-level backstop when the `"agents"`
/// per-slice write counter moves without a preceding bus event.
pub const CHANGED_AGENTS: &str = "agents";
/// A [`ChangedEvent`]'s `what`: host-level fleet metadata (`host_state`: focus
/// and client focus) changed — emitted locally on the version-funnel fan-out
/// by the store-level backstop when the `"fleet"` per-slice write counter
/// moves without a preceding bus event.
pub const CHANGED_FLEET: &str = "fleet";
/// A [`ChangedEvent`]'s `what`: fallback emitted locally on the version-funnel
/// fan-out when the store-level backstop observes a store change without
/// per-slice attribution (a pre-v2 store lacking `store_slice_seq`, an atomic
/// DB replacement without a slice diff, or the first `read_seq` error in a
/// streak).
pub const CHANGED_STORE: &str = "store";

/// Published on `rmux/<host>/changed` when a part of a host's store (or, for
/// [`CHANGED_USAGE`], what it reads beside it) changed: re-read it.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ChangedEvent {
    #[serde(default, deserialize_with = "null_default")]
    pub host: String,
    /// One of the `CHANGED_*` constants.
    #[serde(default, deserialize_with = "null_default")]
    pub what: String,
    /// Optional mutated record id (e.g. a task, decision, friction, job, finding,
    /// or agent id); omitted when empty so older decoders keep working.
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub id: String,
    #[serde(default)]
    pub at: Time,
}

/// Published on `rmux/<host>/focus` whenever a host's focused agent changes.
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

/// One display client's focus on a host (`rmux/<host>/focus/<client>`). `agent`
/// names an agent on `target_host`; with no agent, the target is the raw termd
/// terminal `terminal` in namespace `ns` there. `for_bot` names the one bot the
/// record is meant for (`None`: any). A cleared record has no target.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClientFocus {
    pub host: String,
    #[serde(default)]
    pub target_host: String,
    pub client: String,
    #[serde(default)]
    pub ns: String,
    #[serde(default)]
    pub terminal: String,
    #[serde(default)]
    pub session: String,
    #[serde(default)]
    pub agent: Option<String>,
    #[serde(default)]
    pub for_bot: Option<String>,
    #[serde(default, skip_serializing_if = "Time::is_zero")]
    pub at: Time,
    #[serde(default)]
    pub cleared: bool,
}

impl ClientFocus {
    /// A cleared record: `client` on `host` has nothing in focus (at `at`; zero
    /// when it never had).
    pub fn cleared(host: &str, client: &str, at: Time) -> Self {
        Self {
            host: host.to_string(),
            target_host: host.to_string(),
            client: client.to_string(),
            at,
            cleared: true,
            ..Default::default()
        }
    }

    /// Checks every field a host may send: names, and a target that matches `cleared`.
    pub fn validate(&self) -> Result<(), WireError> {
        validate_host(&self.host)?;
        validate_client(&self.client)?;
        if !self.target_host.is_empty() {
            validate_host(&self.target_host)?;
        }
        if let Some(bot) = &self.for_bot {
            validate_bot(bot)?;
        }
        if self.cleared {
            return Ok(());
        }
        match &self.agent {
            Some(a) => validate_agent(a)?,
            None => validate_terminal(&self.terminal, "terminal")?,
        }
        if !self.ns.is_empty() {
            validate_terminal(&self.ns, "namespace")?;
        }
        Ok(())
    }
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

/// How many of its newest message lines a host carries in its replies and views.
pub const MESSAGE_LINES_KEPT: usize = 50;

/// Bounds a message line's `preview`, in characters.
pub const MESSAGE_PREVIEW_CHARS: usize = 120;

/// One step of a message to one of a host's agents, as the receiving host
/// records it: published on `rmux/<host>/message` and carried in `list`,
/// `manage`, and `fleet` snapshots. `msg` is `"<recording host>:<n>"`, the same
/// for every line of one message (a held line, then a delivered one). `id` is
/// the recording host's agent event id.
///
/// On the wire `at` serializes as an RFC 3339 string (omitted when zero) so
/// older `String`-based `MessageLine` decoders continue to read it unchanged.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct MessageLine {
    /// `"message"` (omitted when empty).
    #[serde(
        rename = "type",
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub r#type: String,
    #[serde(default, skip_serializing_if = "is_zero_i64")]
    pub id: i64,
    /// `<recording-host>:<n>`, shared by every step of one message.
    #[serde(default, deserialize_with = "null_default")]
    pub msg: String,
    /// The host it was sent from.
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub origin: String,
    /// As its `[from ...]` tag says: `name@host`, `person@host` or
    /// `claude-session@host`.
    #[serde(default, deserialize_with = "null_default")]
    pub from: String,
    /// `name@host`: the agent it was for, on the recording host.
    #[serde(default, deserialize_with = "null_default")]
    pub to: String,
    /// RFC 3339 timestamp when this step was recorded (omitted when zero).
    /// Malformed strings from a peer decode leniently to [`Time::zero()`].
    #[serde(
        default,
        deserialize_with = "lenient_time",
        skip_serializing_if = "Time::is_zero"
    )]
    pub at: Time,
    /// [`MESSAGE_TYPED`], [`MESSAGE_HELD`], [`MESSAGE_DELIVERED`] or
    /// [`MESSAGE_UNSENT`].
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub state: String,
    /// [`VIA_LOCAL`] or [`VIA_BUS`].
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub via: String,
    /// The message's first [`MESSAGE_PREVIEW_CHARS`] characters, after its
    /// `[from ...]` tag, stripped of terminal control sequences.
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub preview: String,
}

impl MessageLine {
    /// The host that recorded it: `msg`'s part before its `:`.
    pub fn host(&self) -> &str {
        self.msg.split_once(':').map_or("", |(h, _)| h)
    }
}

/// [`BusEvent::Connected`]'s reason: the stream is up: this host's alive token
/// came over it for the first time.
pub const CONNECTED_START: &str = "start";
/// [`BusEvent::Connected`]'s reason: the link to this host's bus came back.
pub const CONNECTED_RECONNECTED: &str = "reconnected";
/// [`BusEvent::Connected`]'s reason: the reader's queue was full, and events
/// were dropped.
pub const CONNECTED_DROPPED: &str = "dropped";

/// One event of any kind on the bus, as `agent events --all-kinds` reads them.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BusEvent {
    /// Re-read: the subscription is up end to end and this host's `agent bus run`
    /// with it ([`CONNECTED_START`]), this process's link to its bus came back
    /// ([`CONNECTED_RECONNECTED`]), or events were dropped because this reader
    /// fell behind ([`CONNECTED_DROPPED`]). `at`: when this reader saw it.
    Connected {
        reason: String,
        at: Time,
    },
    Status(StatusEvent),
    Agent(AgentChangeEvent),
    Session(SessionEvent),
    Changed(ChangedEvent),
    Message(MessageLine),
    /// A host's `agent bus run` came up (or was up when the stream started), or went.
    /// `at`: when this reader saw it (a token carries no time).
    Alive {
        host: String,
        up: bool,
        at: Time,
    },
    /// Subscribed, but this host's (`host`) `agent bus run` isn't up: the stream
    /// waits for it, and says so once at the start, and again each time its token
    /// goes. Connected follows when it comes up.
    Waiting {
        host: String,
        at: Time,
    },
}

/// Wire JSON representation of a bus event (`{"kind": "...", ...}`), matching
/// `agent events --all-kinds --json` and pushed `control.sock` event frames.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum KindedEvent {
    Waiting {
        #[serde(rename = "for", default, deserialize_with = "null_default")]
        for_: String,
        #[serde(default, deserialize_with = "null_default")]
        host: String,
        #[serde(default)]
        at: Time,
    },
    Connected {
        #[serde(default, deserialize_with = "null_default")]
        reason: String,
        #[serde(default)]
        at: Time,
    },
    Status(StatusEvent),
    Agent(AgentChangeEvent),
    Session(SessionEvent),
    Changed(ChangedEvent),
    Message(MessageLine),
    Alive {
        #[serde(default, deserialize_with = "null_default")]
        host: String,
        #[serde(default)]
        up: bool,
        #[serde(default)]
        at: Time,
    },
    Focus(FocusEvent),
    ClientFocus(ClientFocus),
}

impl From<BusEvent> for KindedEvent {
    fn from(ev: BusEvent) -> Self {
        match ev {
            BusEvent::Waiting { host, at } => KindedEvent::Waiting {
                for_: "bus".to_string(),
                host,
                at,
            },
            BusEvent::Connected { reason, at } => KindedEvent::Connected { reason, at },
            BusEvent::Status(e) => KindedEvent::Status(e),
            BusEvent::Agent(e) => KindedEvent::Agent(e),
            BusEvent::Session(e) => KindedEvent::Session(e),
            BusEvent::Changed(e) => KindedEvent::Changed(e),
            BusEvent::Message(e) => KindedEvent::Message(e),
            BusEvent::Alive { host, up, at } => KindedEvent::Alive { host, up, at },
        }
    }
}

impl From<&BusEvent> for KindedEvent {
    fn from(ev: &BusEvent) -> Self {
        ev.clone().into()
    }
}
