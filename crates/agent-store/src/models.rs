//! SQLite-based persistence for the agent tool: the records it stores.

use std::borrow::Cow;

use serde::{Deserialize, Deserializer, Serialize};

use crate::gotime::{self, Time};
use crate::tree::AgentEvent;

fn is_false(b: &bool) -> bool {
    !*b
}

pub(crate) fn is_zero_i64(n: &i64) -> bool {
    *n == 0
}

/// A JSON `null` (Go's nil slice) reads as an empty list.
fn null_as_empty<'de, D: Deserializer<'de>>(d: D) -> Result<Vec<String>, D::Error> {
    Ok(Option::<Vec<String>>::deserialize(d)?.unwrap_or_default())
}

/// Agent represents a managed agent in the database.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct Agent {
    pub name: String,
    pub session_name: String,
    pub backend: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub task_file: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub log_file: String,
    /// agent that spawned it; "" for a person
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub spawned_by: String,
    /// where it was spawned; "" if spawned before this was recorded
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub cwd: String,
    /// pre-existing session; cleanup leaves the session running
    #[serde(default, skip_serializing_if = "is_false")]
    pub adopted: bool,
    /// g3d-termd namespace the agent's session runs in; "" for legacy rows (default "agents")
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub namespace: String,
    pub created_at: Time,
}

/// MessageStatus represents the delivery status of a message. A string, like
/// the Go type, so a status a newer binary writes still reads.
#[derive(Clone, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct MessageStatus(pub Cow<'static, str>);

impl MessageStatus {
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl std::fmt::Display for MessageStatus {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl From<String> for MessageStatus {
    fn from(s: String) -> Self {
        MessageStatus(Cow::Owned(s))
    }
}

impl From<&'static str> for MessageStatus {
    fn from(s: &'static str) -> Self {
        MessageStatus(Cow::Borrowed(s))
    }
}

impl rusqlite::ToSql for MessageStatus {
    fn to_sql(&self) -> rusqlite::Result<rusqlite::types::ToSqlOutput<'_>> {
        Ok(rusqlite::types::ToSqlOutput::from(self.as_str()))
    }
}

pub const MESSAGE_STATUS_PENDING: MessageStatus = MessageStatus(Cow::Borrowed("pending"));
pub const MESSAGE_STATUS_SUPERSEDED: MessageStatus = MessageStatus(Cow::Borrowed("superseded"));
pub const MESSAGE_STATUS_DELIVERED: MessageStatus = MessageStatus(Cow::Borrowed("delivered"));
pub const MESSAGE_STATUS_FAILED: MessageStatus = MessageStatus(Cow::Borrowed("failed"));
/// MESSAGE_STATUS_HANDOVER is a message typed into the agent as one short
/// line, whose whole text the hook of the prompt that line starts hands
/// over (see service/handover.go). Nothing else delivers it.
pub const MESSAGE_STATUS_HANDOVER: MessageStatus = MessageStatus(Cow::Borrowed("handover"));
/// HANDOVER_SENDER is the sender_id of the copy a long message is stored as
/// for its hook to hand over (Message::handover_of names what it carries).
pub const HANDOVER_SENDER: &str = "send";

/// Delivery urgency levels stored in `messages.urgency`.
pub const URGENCY_LATER: &str = "later";
pub const URGENCY_SOON: &str = "soon";
pub const URGENCY_NOW: &str = "now";
pub const URGENCY_INTERRUPT: &str = "interrupt";

/// Selects which pending messages a delivery point may claim.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum ClaimFilter {
    /// Claim every pending message (`Stop`, idle typing, `deliver`, `--now`, `--interrupt`).
    #[default]
    All,
    /// Skip `later` messages so mid-turn hooks (`PostToolBatch`, `PostInvocation`)
    /// leave `--later` / `agent queue` messages for the end of the turn.
    NonLater,
}

/// Message represents a queued message between agents.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct Message {
    pub id: i64,
    pub sender_id: String,
    pub receiver_id: String,
    pub content: String,
    pub status: MessageStatus,
    pub created_at: Time,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub urgency: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub topic: String,
    #[serde(default, skip_serializing_if = "is_zero_i64")]
    pub superseded_by: i64,
    #[serde(default, skip_serializing_if = "gotime::is_zero")]
    pub delivered_at: Time,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub delivery_via: String,
    #[serde(default, skip_serializing_if = "is_zero_i64")]
    pub delivery_batch: i64,
    /// The host that sent it, for a message that came over the bus; "" for
    /// one sent on this host.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub origin: String,
    /// For the copy a long message is handed over in by hook (sender
    /// "send", see the service's handover.rs): the message it carries, when
    /// it carries one message; 0 for any other message, for a copy of
    /// several held together, and for a copy stored before this was kept.
    #[serde(default, skip_serializing_if = "is_zero_i64")]
    pub handover_of: i64,
}

/// Task represents a reusable task definition.
/// Tasks are standalone entities that can be referenced by multiple agents.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct Task {
    pub name: String,
    pub content: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub source_file: String,
    pub created_at: Time,
}

/// CommandRecord is one run of the agent command, for agent history.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct CommandRecord {
    pub id: i64,
    pub started_at: Time,
    pub duration_ms: i64,
    pub host: String,
    /// AGENT_NAME; "" for a person
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub agent: String,
    /// the agent's spawned_by, filled in by log_command
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub parent: String,
    pub cwd: String,
    /// without the program name
    #[serde(deserialize_with = "null_as_empty")]
    pub args: Vec<String>,
    pub exit_code: i64,
    /// first line of the error
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub error: String,
    pub build: String,
}

/// CommandFilter selects command records. The default selects all.
#[derive(Clone, Debug, Default)]
pub struct CommandFilter {
    /// only Agent's commands
    pub by_agent: bool,
    /// with by_agent; "" for a person's
    pub agent: String,
    /// only commands run in this directory, if set
    pub cwd: String,
    /// only commands that exited non-zero
    pub failed: bool,
    pub since: Time,
    /// the newest Limit records, if set
    pub limit: i64,
}

/// AttachedCommand is a failed agent command, copied from the command log
/// into a friction report's error_signature or vote (the log is pruned).
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct AttachedCommand {
    #[serde(default, deserialize_with = "null_as_empty")]
    pub args: Vec<String>,
    #[serde(default)]
    pub exit_code: i64,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub error: String,
    #[serde(default)]
    pub at: Time,
}

/// StateUpdate is a change to an agent's state: entries to set, and
/// agent_name's keys in delete to remove.
#[derive(Clone, Debug, Default)]
pub struct StateUpdate {
    pub entries: Vec<StateEntry>,
    pub agent_name: String,
    pub delete: Vec<String>,
    /// Event, if set, is appended to the agent events in the same
    /// transaction.
    pub event: Option<AgentEvent>,
}

/// StateEntry represents a key-value state entry.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct StateEntry {
    pub agent_name: String,
    pub key: String,
    pub value: String,
    pub updated_at: Time,
}
