//! The manager's view of the fleet: what `agent manage --json` prints, what a
//! host's bus answers op `manage` with, and what the wall (`glyph3d-rs`) draws
//! through `agent-manager-core` (scripts can read the same JSON).
//!
//! It is one document, [`View`], with a [`HostView`] per host: its agents,
//! every harness session with a [`SessionState`] and its token [`Usage`], its
//! friction box, its recent command history, and what its data takes on disk.
//! Everything in it is read from the `agent` store and the harnesses'
//! transcripts when asked; nothing here is stored anywhere.
//!
//! Times are RFC 3339 strings, "" when unknown. A field a host on an older
//! `agent` doesn't send reads as its default.

use std::collections::BTreeMap;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

pub use agent_base::config::{MAX_STAGE_TEXT_CHARS, validate_stage_text};
pub use agent_base::util::{
    is_disallowed_identity_char, sanitize_terminal, strip_terminal_escapes,
};
pub use agent_transcript::usage::{Tokens, Usage};

pub mod llm_usage;
pub use llm_usage::LlmUsage;

fn default_true() -> bool {
    true
}

fn is_false(b: &bool) -> bool {
    !*b
}

fn is_zero_i64(n: &i64) -> bool {
    *n == 0
}

fn default_task_priority() -> i32 {
    2
}

fn default_task_version() -> i64 {
    1
}

fn null_default<'de, D, T>(d: D) -> Result<T, D::Error>
where
    D: serde::Deserializer<'de>,
    T: Default + Deserialize<'de>,
{
    Ok(Option::<T>::deserialize(d)?.unwrap_or_default())
}

/// One slice of a [`View`] that a caller can ask for via `--only` / [`Request::only`].
///
/// Host slices (`agents`..`usage`) live on each [`HostView`] and are served by `OP_MANAGE`.
/// Fleet slices (`tasks`, `decisions`) live at the top level of [`View`] and are served by
/// the task store host through `OP_TASKS`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Slice {
    Agents,
    Sessions,
    Friction,
    History,
    Data,
    Usage,
    Tasks,
    Decisions,
}

impl Slice {
    pub const ALL: [Slice; 8] = [
        Slice::Agents,
        Slice::Sessions,
        Slice::Friction,
        Slice::History,
        Slice::Data,
        Slice::Usage,
        Slice::Tasks,
        Slice::Decisions,
    ];

    /// Slices that belong to each host's [`HostView`] (`OP_MANAGE`).
    pub const HOST_ALL: [Slice; 6] = [
        Slice::Agents,
        Slice::Sessions,
        Slice::Friction,
        Slice::History,
        Slice::Data,
        Slice::Usage,
    ];

    /// Fleet-wide slices served by the task store (`OP_TASKS`) on [`View`].
    pub const FLEET_ALL: [Slice; 2] = [Slice::Tasks, Slice::Decisions];

    pub fn is_host(self) -> bool {
        !matches!(self, Slice::Tasks | Slice::Decisions)
    }

    pub fn is_fleet(self) -> bool {
        matches!(self, Slice::Tasks | Slice::Decisions)
    }

    pub fn as_str(&self) -> &'static str {
        match self {
            Slice::Agents => "agents",
            Slice::Sessions => "sessions",
            Slice::Friction => "friction",
            Slice::History => "history",
            Slice::Data => "data",
            Slice::Usage => "usage",
            Slice::Tasks => "tasks",
            Slice::Decisions => "decisions",
        }
    }

    pub fn parse(s: &str) -> Option<Slice> {
        Some(match s.trim() {
            "agents" => Slice::Agents,
            "sessions" => Slice::Sessions,
            "friction" => Slice::Friction,
            "history" => Slice::History,
            "data" => Slice::Data,
            "usage" => Slice::Usage,
            "tasks" => Slice::Tasks,
            "decisions" => Slice::Decisions,
            _ => return None,
        })
    }
}

/// Deduplicates and sorts `slices` in canonical [`Slice::ALL`] order.
pub fn canonical_slices(slices: impl IntoIterator<Item = Slice>) -> Vec<Slice> {
    let mut out: Vec<Slice> = slices.into_iter().collect();
    out.sort();
    out.dedup();
    out
}

/// Whether `slices` covers every slice (empty means all slices).
pub fn is_all_slices(slices: &[Slice]) -> bool {
    slices.is_empty() || Slice::ALL.iter().all(|s| slices.contains(s))
}

/// Whether `slices` covers every host-level slice (`Slice::HOST_ALL`, or empty).
pub fn is_all_host_slices(slices: &[Slice]) -> bool {
    slices.is_empty() || Slice::HOST_ALL.iter().all(|s| slices.contains(s))
}

/// Filters `slices` down to host-level slices in canonical order.
pub fn host_slices(slices: &[Slice]) -> Vec<Slice> {
    canonical_slices(slices.iter().copied().filter(|s| s.is_host()))
}

/// Parses a comma-separated list of slice names (`agents,sessions,tasks,...`) into
/// canonical order, rejecting empty input or unknown names.
pub fn parse_slices(s: &str) -> Result<Vec<Slice>, String> {
    let mut out = Vec::new();
    for part in s.split(',') {
        let p = part.trim();
        if p.is_empty() {
            continue;
        }
        let Some(slice) = Slice::parse(p) else {
            return Err(format!(
                "unknown slice {p:?} (want agents, sessions, friction, history, data, usage, tasks, decisions)"
            ));
        };
        out.push(slice);
    }
    if out.is_empty() {
        return Err(
            "expected at least one slice (agents, sessions, friction, history, data, usage, tasks, decisions)"
                .to_string(),
        );
    }
    Ok(canonical_slices(out))
}

/// How many of its newest message lines a host carries in its view (matching
/// `agent export`'s snapshot backlog).
pub const MESSAGE_LINES_KEPT: usize = 50;

/// Maximum number of departed (cleaned up) agents included per host when
/// `Request::departed` is true (newest by `ended_at`). Additional departed
/// names are counted in [`HostView::departed_omitted`].
pub const DEPARTED_LIMIT: usize = 200;

/// One step of a message to one of a host's agents, matching `agent export`'s
/// `message` line and `agent events --all-kinds --json` `kind: "message"`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct MessageLine {
    #[serde(default, skip_serializing_if = "is_zero_i64")]
    pub id: i64,
    /// `<recording-host>:<n>`, shared by every step of one message.
    #[serde(default)]
    pub msg: String,
    /// The host it was sent from.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub origin: String,
    /// `name@host`, `person@host`, or `claude-session@host`.
    #[serde(default)]
    pub from: String,
    /// `name@host` on the recording host.
    #[serde(default)]
    pub to: String,
    /// RFC 3339 timestamp when this step was recorded.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub at: String,
    /// `typed`, `held`, `delivered`, or `unsent`.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub state: String,
    /// `local` or `bus`.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub via: String,
    /// First 120 characters after the `[from ...]` tag, secrets redacted.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub preview: String,
}

impl MessageLine {
    /// The host that recorded it: `msg`'s part before its `:`.
    pub fn host(&self) -> &str {
        self.msg.split_once(':').map_or("", |(h, _)| h)
    }
}

/// What a host is asked for.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Request {
    /// Only the newest N sessions (each with its subagents); 0 means all.
    #[serde(default)]
    pub sessions: i64,
    /// Only the newest N commands of the history; 0 means none.
    #[serde(default)]
    pub history: i64,
    /// Include the sessions a person stopped tracking.
    #[serde(default)]
    pub untracked: bool,
    /// A session untouched for this many days is flagged stale.
    #[serde(default)]
    pub stale_days: i64,
    /// How long the host may spend counting tokens in transcripts it hasn't
    /// counted yet, in milliseconds; 0 means as long as it takes. Sessions it
    /// didn't get to have no usage, and `HostView::usage_pending` counts them.
    #[serde(default)]
    pub usage_budget_ms: i64,
    /// Which slices to populate (`agents`, `sessions`, `friction`, `history`,
    /// `data`, `usage`). Empty means every slice (also what an older peer
    /// always returns).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub only: Vec<Slice>,
    /// Bypass the serving host's reply cache (used for event-triggered reads so
    /// a cached reply from before the event isn't returned). An older peer
    /// ignores this field.
    #[serde(default, skip_serializing_if = "is_false")]
    pub fresh: bool,
    /// Also include departed (cleaned up) agents in the `agents` slice (`live: false`,
    /// `ended_at` set, `resumable: false`). An older peer ignores this field.
    #[serde(default, skip_serializing_if = "is_false")]
    pub departed: bool,
    /// Cap on departed agents returned per host when `departed` is true; 0 means
    /// [`DEPARTED_LIMIT`] (200), and values above [`DEPARTED_LIMIT`] are clamped to it.
    /// An older peer ignores this field.
    #[serde(default, skip_serializing_if = "is_zero_i64")]
    pub departed_limit: i64,
}

impl Request {
    /// Whether this request asks for `slice`.
    pub fn wants(&self, slice: Slice) -> bool {
        self.only.is_empty() || self.only.contains(&slice)
    }
}

impl Default for Request {
    fn default() -> Self {
        Request {
            sessions: 0,
            history: 200,
            untracked: false,
            stale_days: DEFAULT_STALE_DAYS,
            usage_budget_ms: 0,
            only: Vec::new(),
            fresh: false,
            departed: false,
            departed_limit: 0,
        }
    }
}

pub const DEFAULT_STALE_DAYS: i64 = 14;

/// The fleet as the manager sees it.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct View {
    #[serde(default)]
    pub at: String,
    /// The host that made the view: the one whose data the `agent manage`
    /// commands act on.
    #[serde(default)]
    pub host: String,
    #[serde(default)]
    pub hosts: Vec<HostView>,
    /// The task store host(s) that answered for [`Self::tasks`] / [`Self::decisions`]
    /// (comma-separated when multiple stores exist; empty if none or not requested).
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub tasks_host: String,
    /// Error reaching the task store for [`Self::tasks`].
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub tasks_error: String,
    /// Error reaching the task store for [`Self::decisions`].
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub decisions_error: String,
    /// Whether this host has an active display namespace that `agent stage` can target
    /// (`Some(true)` = active display, `Some(false)` = `no_display`, `None` = not probed).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stage_display: Option<bool>,
    /// Fleet work items from the task store (`Slice::Tasks`).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub tasks: Vec<TaskRow>,
    /// Fleet operator decisions from the task store (`Slice::Decisions`).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub decisions: Vec<DecisionRow>,
}

/// One fleet work item, matching `agent task list --json` / `TaskItem`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TaskRow {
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
    /// `open`, `in_progress`, `review`, `green`, `landed`, `installed`, `blocked`, `done`,
    /// or `cancelled`.
    #[serde(default, deserialize_with = "null_default")]
    pub state: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub prev_state: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub blocked_reason: String,
    #[serde(default, skip_serializing_if = "is_false")]
    pub blocked_by_decision: bool,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub parent_id: String,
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
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub claimed_at: String,
    #[serde(default, skip_serializing_if = "is_false")]
    pub self_claimed: bool,
    #[serde(default, skip_serializing_if = "is_zero_i64")]
    pub claim_run_id: i64,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub green_revision: String,
    #[serde(default = "default_task_priority")]
    pub priority: i32,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub created_by: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub created_at: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub updated_at: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub closed_at: String,
    #[serde(default = "default_task_version")]
    pub version: i64,
}

impl Default for TaskRow {
    fn default() -> Self {
        Self {
            id: String::new(),
            title: String::new(),
            body: String::new(),
            state: "open".to_string(),
            prev_state: String::new(),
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
            claimed_at: String::new(),
            self_claimed: false,
            claim_run_id: 0,
            green_revision: String::new(),
            priority: default_task_priority(),
            created_by: String::new(),
            created_at: String::new(),
            updated_at: String::new(),
            closed_at: String::new(),
            version: default_task_version(),
        }
    }
}

/// One verified revision ref attached to a task (`TaskDetail::refs`).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TaskRefRow {
    #[serde(default)]
    pub id: i64,
    #[serde(default, deserialize_with = "null_default")]
    pub item_id: String,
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
    #[serde(default, deserialize_with = "null_default")]
    pub verified_at: String,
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

/// One dependency edge (`TaskDetail::deps`).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TaskDepRow {
    #[serde(default, deserialize_with = "null_default")]
    pub item_id: String,
    #[serde(default, deserialize_with = "null_default")]
    pub depends_on: String,
    #[serde(default, deserialize_with = "null_default")]
    pub created_at: String,
}

/// One containment-verified host install record (`TaskDetail::installs`).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TaskInstallRow {
    #[serde(default, deserialize_with = "null_default")]
    pub item_id: String,
    #[serde(default, deserialize_with = "null_default")]
    pub host: String,
    #[serde(default, alias = "build_commit", deserialize_with = "null_default")]
    pub build_revision: String,
    #[serde(default, deserialize_with = "null_default")]
    pub installed_at: String,
    #[serde(default, deserialize_with = "null_default")]
    pub source: String,
}

/// One timeline note on a task (`TaskDetail::notes`).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TaskNoteRow {
    #[serde(default)]
    pub id: i64,
    #[serde(default, deserialize_with = "null_default")]
    pub item_id: String,
    #[serde(default, deserialize_with = "null_default")]
    pub kind: String,
    #[serde(default, deserialize_with = "null_default")]
    pub author: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub body: String,
    #[serde(default, deserialize_with = "null_default")]
    pub created_at: String,
}

/// One cleanup-tracked artifact on a task (`TaskDetail::artifacts`).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TaskArtifactRow {
    #[serde(default)]
    pub id: i64,
    #[serde(default, deserialize_with = "null_default")]
    pub item_id: String,
    #[serde(default, deserialize_with = "null_default")]
    pub kind: String,
    #[serde(default, deserialize_with = "null_default")]
    pub host: String,
    #[serde(default, deserialize_with = "null_default")]
    pub ref_value: String,
    #[serde(default, deserialize_with = "null_default")]
    pub created_by: String,
    #[serde(default, deserialize_with = "null_default")]
    pub created_at: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub cleaned_at: String,
}

/// Effective registered check script surfaced on `agent task show --json`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TaskRegisteredCheckRow {
    #[serde(default, deserialize_with = "null_default")]
    pub name: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub sha256: String,
}

/// Full detail for one task, matching `agent task show <id> --json`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TaskDetail {
    #[serde(flatten)]
    pub item: TaskRow,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "Vec::is_empty"
    )]
    pub refs: Vec<TaskRefRow>,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "Vec::is_empty"
    )]
    pub deps: Vec<TaskDepRow>,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "Vec::is_empty"
    )]
    pub children: Vec<TaskRow>,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "Vec::is_empty"
    )]
    pub decisions: Vec<DecisionRow>,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "Vec::is_empty"
    )]
    pub notes: Vec<TaskNoteRow>,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "Vec::is_empty"
    )]
    pub installs: Vec<TaskInstallRow>,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "Vec::is_empty"
    )]
    pub artifacts: Vec<TaskArtifactRow>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub registered_check: Option<TaskRegisteredCheckRow>,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub registered_source_dir: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "BTreeMap::is_empty"
    )]
    pub install_skips: BTreeMap<String, String>,
}

impl TaskDetail {
    pub fn from_row(item: TaskRow) -> Self {
        Self {
            item,
            ..Self::default()
        }
    }
}

/// One selectable option in a [`DecisionRow`].
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct DecisionOptionRow {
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

/// One operator decision, matching `agent decide list --json` / `Decision`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct DecisionRow {
    #[serde(default, deserialize_with = "null_default")]
    pub id: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub item_id: String,
    /// `design`, `install`, `push`, or `delete`.
    #[serde(default, deserialize_with = "null_default")]
    pub kind: String,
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
    pub options: Vec<DecisionOptionRow>,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub recommendation: String,
    /// Required trust level: `relay`, `person`, or `signed`.
    #[serde(default, deserialize_with = "null_default")]
    pub needs: String,
    #[serde(default, deserialize_with = "null_default")]
    pub asked_by: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub asked_at: String,
    /// `open` or `answered`.
    #[serde(default, deserialize_with = "null_default")]
    pub status: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub answer_verbatim: String,
    /// `verbatim` or `summary` (meaningful when `status == "answered"`).
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub answer_kind: String,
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
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub answered_at: String,
    /// `cli_unverified_person`, `ui_direct`, `relayed`, `signed_presence`, or `""` when none.
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub proof_kind: String,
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
    #[serde(default, skip_serializing_if = "is_false")]
    pub recorded_after_fact: bool,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub relayed_msg_at: String,
    #[serde(default, skip_serializing_if = "is_zero_i64")]
    pub note_count: i64,
}

/// One non-closing note on a decision (`DecisionDetail::notes`).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct DecisionNoteRow {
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
    #[serde(default, deserialize_with = "null_default")]
    pub created_at: String,
}

/// Full detail for one decision, matching `agent decide show <id> --json`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct DecisionDetail {
    #[serde(flatten)]
    pub decision: DecisionRow,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "Vec::is_empty"
    )]
    pub notes: Vec<DecisionNoteRow>,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "Vec::is_empty"
    )]
    pub shared_msg_decisions: Vec<String>,
}

impl DecisionDetail {
    pub fn from_row(decision: DecisionRow) -> Self {
        Self {
            decision,
            ..Self::default()
        }
    }
}

/// One host.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct HostView {
    #[serde(default)]
    pub host: String,
    #[serde(default)]
    pub build: String,
    /// False for a host that didn't answer; `error` says why.
    #[serde(default)]
    pub reachable: bool,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub error: String,
    /// The slices this host populated (`empty` means the whole view, as every
    /// host before slice support sends).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub slices: Vec<Slice>,
    /// Every recorded agent, flat; `parent` makes the tree. With `--departed`,
    /// also carries up to [`DEPARTED_LIMIT`] departed (cleaned up) agents
    /// (`live: false`), one row per name (newest ended run), excluding live names.
    #[serde(default)]
    pub agents: Vec<AgentRow>,
    /// Departed agent names left out by the cap (`DEPARTED_LIMIT` / `Request::departed_limit`).
    #[serde(default, skip_serializing_if = "is_zero_i64")]
    pub departed_omitted: i64,
    /// The host's newest message lines (up to [`MESSAGE_LINES_KEPT`], oldest
    /// first), populated as part of the `agents` slice.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub messages: Vec<MessageLine>,
    /// Sessions, newest first by last write. A subagent's is wherever its own
    /// last write puts it: group them by `parent_session`.
    #[serde(default)]
    pub sessions: Vec<SessionRow>,
    /// Sessions left out by `Request::sessions`.
    #[serde(default)]
    pub sessions_omitted: i64,
    /// Sessions whose tokens weren't counted within the budget.
    #[serde(default)]
    pub usage_pending: i64,
    #[serde(default)]
    pub friction: Vec<FrictionRow>,
    #[serde(default)]
    pub history: Vec<HistoryRow>,
    #[serde(default)]
    pub data: DataReport,
    /// Its LLM plan limits as llm-exp's usage widget shows them, from the snapshot llm-exp
    /// caches; `None` where there is no such file (or the host's `agent` is older).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub llm_usage: Option<LlmUsage>,
}

impl HostView {
    /// Recorded (live) agents on this host (`live == true`).
    pub fn live_agents(&self) -> impl Iterator<Item = &AgentRow> {
        self.agents.iter().filter(|a| a.live)
    }

    /// Departed (cleaned up) agents on this host (`live == false`).
    pub fn departed_agents(&self) -> impl Iterator<Item = &AgentRow> {
        self.agents.iter().filter(|a| !a.live)
    }

    /// Whether this host view includes `slice` (empty [`Self::slices`] means a full view).
    pub fn has_slice(&self, slice: Slice) -> bool {
        self.slices.is_empty() || self.slices.contains(&slice)
    }

    /// Drops every host slice not listed in `only` and records the kept host slices in
    /// [`Self::slices`]. Fleet-level slices (`tasks`, `decisions`) are ignored on `HostView`.
    /// Used to trim a reply from an older peer that ignored [`Request::only`].
    pub fn retain_slices(&mut self, only: &[Slice]) {
        if only.is_empty() {
            return;
        }
        let kept = host_slices(only);
        if !kept.contains(&Slice::Agents) {
            self.agents.clear();
            self.departed_omitted = 0;
            self.messages.clear();
        }
        if !kept.contains(&Slice::Sessions) {
            self.sessions.clear();
            self.sessions_omitted = 0;
            self.usage_pending = 0;
        }
        if !kept.contains(&Slice::Friction) {
            self.friction.clear();
        }
        if !kept.contains(&Slice::History) {
            self.history.clear();
        }
        if !kept.contains(&Slice::Data) {
            self.data = DataReport::default();
        }
        if !kept.contains(&Slice::Usage) {
            self.llm_usage = None;
        }
        self.slices = if is_all_host_slices(&kept) && !kept.is_empty() {
            Vec::new()
        } else {
            kept
        };
    }
}

/// A recorded (or, with `--departed`, departed) agent.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AgentRow {
    #[serde(default)]
    pub name: String,
    /// The agent that spawned it (`name` or `name@host`), "" for a person.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub parent: String,
    #[serde(default)]
    pub backend: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub model: String,
    /// Terminal session id on this host (`agent-<name>` or adopted session).
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub session: String,
    /// `g3d-termd` namespace on this host (e.g. `"agents"`).
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub namespace: String,
    #[serde(default)]
    pub status: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub end_reason: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub detail: String,
    /// Hook or report event name (`PreToolUse`, `Stop`, `PermissionRequest`, …).
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub event: String,
    /// Tool of the last status report (or pending permission prompt).
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub tool: String,
    /// Full JSON input of a pending permission prompt while `status == "waiting"`.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub tool_input: String,
    /// When it reached this status.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub since: String,
    /// RFC 3339 timestamp of the last status report.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub status_at: String,
    /// RFC 3339 timestamp when the agent record was created.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub created_at: String,
    /// RFC 3339 timestamp when cleanup removed it (empty while live).
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub ended_at: String,
    /// Messages held for it.
    #[serde(default)]
    pub held: i64,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub session_id: String,
    /// Path to the CLI's transcript file on this host, "" when unknown.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub transcript: String,
    /// Transcript harness/dialect (`claude`, `agy`, `kimi`), "" when unknown.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub harness: String,
    /// Byte size of `transcript` on disk, 0 when missing/unknown.
    #[serde(default, skip_serializing_if = "is_zero_i64")]
    pub transcript_size: i64,
    /// RFC 3339 modification time of `transcript`, "" when missing/unknown.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub transcript_mtime: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub cwd: String,
    /// What needs a look, as `agent fleet` flags it.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub flags: Vec<String>,
    /// It has a live record (not cleaned up). Defaults to `true` when omitted
    /// on the wire because older hosts only emit recorded agents.
    #[serde(default = "default_true")]
    pub live: bool,
    /// Whether its terminal session exists; `None` when unknown (older host).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub attached: Option<bool>,
    /// Whether `agent resume` would continue it.
    #[serde(default)]
    pub resumable: bool,
    #[serde(default)]
    pub adopted: bool,
}

impl Default for AgentRow {
    fn default() -> Self {
        AgentRow {
            name: String::new(),
            parent: String::new(),
            backend: String::new(),
            model: String::new(),
            session: String::new(),
            namespace: String::new(),
            status: String::new(),
            end_reason: String::new(),
            detail: String::new(),
            event: String::new(),
            tool: String::new(),
            tool_input: String::new(),
            since: String::new(),
            status_at: String::new(),
            created_at: String::new(),
            ended_at: String::new(),
            held: 0,
            session_id: String::new(),
            transcript: String::new(),
            harness: String::new(),
            transcript_size: 0,
            transcript_mtime: String::new(),
            cwd: String::new(),
            flags: Vec::new(),
            live: default_true(),
            attached: None,
            resumable: false,
            adopted: false,
        }
    }
}

impl AgentRow {
    /// Whether this agent is currently running (recorded/live and not `ended`),
    /// consistent with `cleanup_confirm`: active statuses (`idle`, `processing`,
    /// `waiting`, `error`), `unknown`, and empty status count as running while
    /// `live`, whereas `ended` and departed rows (`live == false`) never do.
    pub fn is_running(&self) -> bool {
        self.live && self.status != "ended"
    }
}

/// Where a session stands, for deciding what to do with it.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SessionState {
    /// A CLI holds it open now.
    Running,
    /// Not on right now, and nobody ended it: its CLI went away (a reboot, a
    /// closed terminal). `agent resume` or the CLI's own resume continues it.
    Dormant,
    /// Ended on purpose: quit, finished, closed, replaced, or its parent
    /// ended.
    Ended,
    /// An agent's record names it, but its transcript can't be found.
    Missing,
    /// Its status can't be told.
    #[default]
    Unknown,
}

impl SessionState {
    pub fn as_str(&self) -> &'static str {
        match self {
            SessionState::Running => "running",
            SessionState::Dormant => "dormant",
            SessionState::Ended => "ended",
            SessionState::Missing => "missing",
            SessionState::Unknown => "unknown",
        }
    }

    pub fn parse(s: &str) -> Option<SessionState> {
        Some(match s {
            "running" => SessionState::Running,
            "dormant" => SessionState::Dormant,
            "ended" => SessionState::Ended,
            "missing" => SessionState::Missing,
            "unknown" => SessionState::Unknown,
            _ => return None,
        })
    }

    pub const ALL: [SessionState; 5] = [
        SessionState::Running,
        SessionState::Dormant,
        SessionState::Ended,
        SessionState::Missing,
        SessionState::Unknown,
    ];
}

/// What [`classify`] decides from.
#[derive(Debug, Clone, Copy, Default)]
pub struct Facts<'a> {
    /// The session's resolved status, as `agent sessions` prints it.
    pub status: &'a str,
    pub end_reason: &'a str,
    /// Whether its transcript is on disk.
    pub transcript: bool,
    /// Whether the harness holds it open while its status reads `unknown`
    /// (agy says only that much).
    pub held_open: bool,
}

/// Decides a session's [`SessionState`]. The rules, in order:
///
/// 1. `idle`, `processing`, `waiting`, `error`: `running` (even before its
///    CLI has written a transcript).
/// 2. No transcript on disk: `missing`.
/// 3. `ended (gone)`: `dormant`. Any other `ended`: `ended`.
/// 4. `unknown`: `running` if the harness holds it open, else `unknown`.
pub fn classify(f: &Facts<'_>) -> SessionState {
    if matches!(f.status, "idle" | "processing" | "waiting" | "error") {
        return SessionState::Running;
    }
    if !f.transcript {
        return SessionState::Missing;
    }
    match f.status {
        "ended" if f.end_reason == "gone" || f.end_reason.is_empty() => SessionState::Dormant,
        "ended" => SessionState::Ended,
        _ if f.held_open => SessionState::Running,
        _ => SessionState::Unknown,
    }
}

/// Whether a session last written at `mtime` is stale at `now`: not running,
/// and untouched for `stale_days` days or more (0 days: never).
pub fn is_stale(
    state: SessionState,
    mtime: Option<DateTime<Utc>>,
    now: DateTime<Utc>,
    stale_days: i64,
) -> bool {
    if stale_days <= 0 || state == SessionState::Running {
        return false;
    }
    mtime.is_some_and(|m| now.signed_duration_since(m).num_days() >= stale_days)
}

/// One harness session: a transcript, or an agent's session whose transcript
/// is missing.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct SessionRow {
    #[serde(default)]
    pub session_id: String,
    #[serde(default)]
    pub harness: String,
    /// The transcript; "" when there is none.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub path: String,
    #[serde(default)]
    pub size: i64,
    /// The transcript's last write.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub mtime: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub cwd: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub project: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub title: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub model: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub git_branch: String,
    /// The workgroup agent that owns it, "" for a session a person started.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub agent: String,
    /// The session that started this subagent's.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub parent_session: String,
    #[serde(default)]
    pub status: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub end_reason: String,
    #[serde(default)]
    pub state: SessionState,
    #[serde(default)]
    pub stale: bool,
    /// A person stopped tracking it (listed only when asked for).
    #[serde(default)]
    pub untracked: bool,
    /// Its own model calls; `None` if they weren't counted.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub usage: Option<Usage>,
    /// Its own and its subagents' tokens together, on a session that started
    /// subagents whose tokens were counted.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub usage_with_subagents: Option<Tokens>,
}

impl SessionRow {
    /// `harness` and `session_id` together name a session.
    pub fn key(&self) -> String {
        format!("{}:{}", self.harness, self.session_id)
    }
}

/// A friction entry.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct FrictionRow {
    #[serde(default)]
    pub id: i64,
    #[serde(default)]
    pub kind: String,
    #[serde(default)]
    pub status: String,
    #[serde(default)]
    pub summary: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub detail: String,
    #[serde(default)]
    pub filed_by: String,
    #[serde(default)]
    pub created_at: String,
    #[serde(default)]
    pub votes: i64,
    /// The entries on other hosts it is linked to, as `id@host`.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub links: Vec<String>,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub resolution: String,
}

/// One run of the `agent` command.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct HistoryRow {
    #[serde(default)]
    pub at: String,
    /// The agent that ran it, "" for a person.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub agent: String,
    #[serde(default)]
    pub args: Vec<String>,
    #[serde(default)]
    pub exit_code: i64,
    #[serde(default)]
    pub duration_ms: i64,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub error: String,
}

/// What a host's agent data takes on disk.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct DataReport {
    /// The store's directory (`.rmuxai`).
    #[serde(default)]
    pub dir: String,
    /// The database with its write-ahead log.
    #[serde(default)]
    pub db_bytes: i64,
    /// Terminal logs and transcript lists (`logs/`).
    #[serde(default)]
    pub logs_bytes: i64,
    /// Of those, the logs of agents no longer recorded.
    #[serde(default)]
    pub departed_logs_bytes: i64,
    #[serde(default)]
    pub departed_logs: i64,
    /// Rows per table.
    #[serde(default)]
    pub tables: BTreeMap<String, i64>,
    /// Transcripts per harness.
    #[serde(default)]
    pub transcripts: BTreeMap<String, Footprint>,
    #[serde(default)]
    pub backups: Vec<Backup>,
    #[serde(default)]
    pub untracked: i64,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Footprint {
    #[serde(default)]
    pub count: i64,
    #[serde(default)]
    pub bytes: i64,
}

/// A database backup `agent manage backup` made.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct Backup {
    #[serde(default)]
    pub path: String,
    #[serde(default)]
    pub bytes: i64,
    #[serde(default)]
    pub at: String,
}

/// A token count for a person: `812`, `45.2k`, `3.1M`, `2.4B`.
pub fn human_tokens(n: i64) -> String {
    human(n, 1000.0, &["", "k", "M", "B", "T"])
}

/// A size for a person: `812 B`, `45.2 KB`, `3.1 MB`.
pub fn human_bytes(n: i64) -> String {
    human(n, 1024.0, &[" B", " KB", " MB", " GB", " TB"])
}

fn human(n: i64, base: f64, units: &[&str]) -> String {
    let mut v = n as f64;
    let mut i = 0;
    while v.abs() >= base && i + 1 < units.len() {
        v /= base;
        i += 1;
    }
    if i == 0 {
        format!("{n}{}", units[0])
    } else {
        format!("{v:.1}{}", units[i])
    }
}

/// How long ago `then` was at `now`, for a person: `now`, `5m`, `3h`, `12d`.
pub fn human_age(then: &str, now: DateTime<Utc>) -> String {
    let Ok(t) = DateTime::parse_from_rfc3339(then) else {
        return String::new();
    };
    let secs = now.signed_duration_since(t).num_seconds().max(0);
    match secs {
        0..60 => "now".to_string(),
        60..3600 => format!("{}m", secs / 60),
        3600..86400 => format!("{}h", secs / 3600),
        _ => format!("{}d", secs / 86400),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn f<'a>(status: &'a str, end_reason: &'a str) -> Facts<'a> {
        Facts {
            status,
            end_reason,
            transcript: true,
            held_open: false,
        }
    }

    #[test]
    fn classify_rules() {
        use SessionState::*;
        for s in ["idle", "processing", "waiting", "error"] {
            assert_eq!(classify(&f(s, "")), Running, "{s}");
        }
        assert_eq!(classify(&f("ended", "gone")), Dormant);
        for r in ["quit", "finished", "closed", "replaced", "parent"] {
            assert_eq!(classify(&f("ended", r)), Ended, "{r}");
        }
        assert_eq!(classify(&f("unknown", "")), Unknown);
        assert_eq!(
            classify(&Facts {
                held_open: true,
                ..f("unknown", "")
            }),
            Running
        );
        assert_eq!(
            classify(&Facts {
                transcript: false,
                ..f("ended", "quit")
            }),
            Missing
        );
        assert_eq!(
            classify(&Facts {
                transcript: false,
                ..f("idle", "")
            }),
            Running
        );
    }

    #[test]
    fn stale_needs_age_and_not_running() {
        let now = DateTime::parse_from_rfc3339("2026-11-20T00:00:00Z")
            .unwrap()
            .to_utc();
        let old = Some(now - chrono::Duration::days(20));
        assert!(is_stale(SessionState::Dormant, old, now, 14));
        assert!(!is_stale(SessionState::Running, old, now, 14));
        assert!(!is_stale(SessionState::Dormant, old, now, 0));
        assert!(!is_stale(
            SessionState::Ended,
            Some(now - chrono::Duration::days(3)),
            now,
            14
        ));
        assert!(!is_stale(SessionState::Ended, None, now, 14));
    }

    #[test]
    fn states_round_trip_and_an_older_host_reads() {
        for s in SessionState::ALL {
            assert_eq!(SessionState::parse(s.as_str()), Some(s));
            assert_eq!(
                serde_json::to_string(&s).unwrap(),
                format!("\"{}\"", s.as_str())
            );
        }
        let h: HostView = serde_json::from_str(r#"{"host":"old","reachable":true}"#).unwrap();
        assert!(h.sessions.is_empty() && h.data.tables.is_empty() && h.slices.is_empty());
        assert!(h.messages.is_empty());
        let r: Request = serde_json::from_str("{}").unwrap();
        assert_eq!(r.history, 0);
        assert!(r.only.is_empty() && r.wants(Slice::Agents) && r.wants(Slice::Usage));

        // Older host AgentRow omits the wall fields: defaults keep it live and attachable-unknown.
        let old_agent: AgentRow =
            serde_json::from_str(r#"{"name":"lead","backend":"claude","status":"idle"}"#).unwrap();
        assert!(old_agent.live);
        assert_eq!(old_agent.attached, None);
        assert_eq!(old_agent.session, "");
        assert_eq!(old_agent.transcript_size, 0);

        // Full AgentRow round-trips every wall field faithfully, including live: false.
        let full = AgentRow {
            name: "worker".into(),
            parent: "lead".into(),
            backend: "claude".into(),
            model: "claude-opus-5-5".into(),
            session: "agent-worker".into(),
            namespace: "agents".into(),
            status: "waiting".into(),
            end_reason: String::new(),
            detail: "permission: Bash: cargo test".into(),
            event: "PermissionRequest".into(),
            tool: "Bash".into(),
            tool_input: r#"{"command":"cargo test"}"#.into(),
            since: "2026-12-04T10:00:00Z".into(),
            status_at: "2026-12-04T10:01:00Z".into(),
            created_at: "2026-12-04T09:00:00Z".into(),
            ended_at: String::new(),
            held: 2,
            session_id: "sess-123".into(),
            transcript: "/home/user/.claude/projects/p/sess-123.jsonl".into(),
            harness: "claude".into(),
            transcript_size: 4096,
            transcript_mtime: "2026-12-04T10:01:02.5Z".into(),
            cwd: "/home/user/dev/app".into(),
            flags: vec!["stuck: waiting 12m".into()],
            live: true,
            attached: Some(true),
            resumable: false,
            adopted: false,
        };
        let back: AgentRow = serde_json::from_str(&serde_json::to_string(&full).unwrap()).unwrap();
        assert_eq!(back, full);
        assert!(full.is_running());
        assert!(AgentRow::default().live);
        let departed = AgentRow {
            live: false,
            attached: Some(false),
            ended_at: "2026-12-04T10:30:00Z".into(),
            resumable: false,
            ..full.clone()
        };
        assert!(
            !departed.is_running(),
            "departed row never counts as running even if status is non-ended"
        );
        let back_dep: AgentRow =
            serde_json::from_str(&serde_json::to_string(&departed).unwrap()).unwrap();
        assert_eq!(back_dep, departed);

        // is_running matches cleanup_confirm: live && status != "ended" (so unknown and ""
        // count as running while live, whereas ended and departed never do).
        for running_status in ["idle", "processing", "waiting", "error", "unknown", ""] {
            let row = AgentRow {
                live: true,
                status: running_status.into(),
                ..AgentRow::default()
            };
            assert!(
                row.is_running(),
                "live row with status {running_status:?} must count as running"
            );
            let dep = AgentRow {
                live: false,
                status: running_status.into(),
                ..AgentRow::default()
            };
            assert!(
                !dep.is_running(),
                "departed row with status {running_status:?} must never count as running"
            );
        }
        let ended_live = AgentRow {
            live: true,
            status: "ended".into(),
            ..AgentRow::default()
        };
        assert!(
            !ended_live.is_running(),
            "live ended row must not count as running"
        );

        // Request::departed and departed_limit default false/0 (omitted on wire) and round-trip.
        let def_wire = serde_json::to_string(&Request::default()).unwrap();
        assert!(!def_wire.contains("departed"), "{def_wire}");
        let dep_req = Request {
            departed: true,
            departed_limit: DEPARTED_LIMIT as i64,
            ..Request::default()
        };
        let dep_wire = serde_json::to_string(&dep_req).unwrap();
        assert!(dep_wire.contains(r#""departed":true"#), "{dep_wire}");
        assert!(dep_wire.contains(r#""departed_limit":200"#), "{dep_wire}");
        let dep_back: Request = serde_json::from_str(&dep_wire).unwrap();
        assert!(dep_back.departed);
        assert_eq!(dep_back.departed_limit, DEPARTED_LIMIT as i64);

        let mut hv = HostView {
            host: "hub".into(),
            reachable: true,
            agents: vec![full.clone(), departed.clone()],
            departed_omitted: 7,
            ..HostView::default()
        };
        assert_eq!(hv.live_agents().count(), 1);
        assert_eq!(hv.departed_agents().count(), 1);
        let hv_wire = serde_json::to_string(&hv).unwrap();
        assert!(hv_wire.contains(r#""departed_omitted":7"#), "{hv_wire}");
        let hv_back: HostView = serde_json::from_str(&hv_wire).unwrap();
        assert_eq!(hv_back.departed_omitted, 7);
        hv.retain_slices(&[Slice::Friction]);
        assert_eq!(hv.departed_omitted, 0);
    }

    #[test]
    fn slices_parse_and_retain() {
        for s in Slice::ALL {
            assert_eq!(Slice::parse(s.as_str()), Some(s));
            assert_eq!(
                serde_json::to_string(&s).unwrap(),
                format!("\"{}\"", s.as_str())
            );
        }
        assert_eq!(
            parse_slices("decisions, usage, agents, tasks, agents").unwrap(),
            vec![Slice::Agents, Slice::Usage, Slice::Tasks, Slice::Decisions]
        );
        assert!(Slice::Agents.is_host() && !Slice::Agents.is_fleet());
        assert!(Slice::Tasks.is_fleet() && !Slice::Tasks.is_host());
        assert!(Slice::Decisions.is_fleet() && !Slice::Decisions.is_host());
        assert_eq!(
            host_slices(&[Slice::Agents, Slice::Tasks, Slice::Decisions]),
            vec![Slice::Agents]
        );
        assert!(parse_slices("").is_err());
        assert!(parse_slices("agents,bogus").is_err());

        let mut h = HostView {
            host: "hub".into(),
            reachable: true,
            agents: vec![AgentRow {
                name: "lead".into(),
                live: true,
                ..AgentRow::default()
            }],
            messages: vec![MessageLine {
                id: 1,
                msg: "hub:1".into(),
                from: "person@hub".into(),
                to: "lead@hub".into(),
                ..MessageLine::default()
            }],
            sessions: vec![SessionRow {
                session_id: "s1".into(),
                harness: "claude".into(),
                ..SessionRow::default()
            }],
            sessions_omitted: 3,
            usage_pending: 2,
            friction: vec![FrictionRow {
                id: 7,
                ..FrictionRow::default()
            }],
            history: vec![HistoryRow {
                at: "2026-12-04T00:00:00Z".into(),
                ..HistoryRow::default()
            }],
            data: DataReport {
                db_bytes: 1234,
                ..DataReport::default()
            },
            llm_usage: Some(LlmUsage::default()),
            ..HostView::default()
        };
        h.retain_slices(&[Slice::Agents]);
        assert_eq!(h.slices, vec![Slice::Agents]);
        assert_eq!(h.agents.len(), 1);
        assert_eq!(h.messages.len(), 1);
        assert!(h.sessions.is_empty() && h.sessions_omitted == 0 && h.usage_pending == 0);
        assert!(h.friction.is_empty() && h.history.is_empty());
        assert_eq!(h.data.db_bytes, 0);
        assert!(h.llm_usage.is_none());
    }

    #[test]
    fn humans() {
        assert_eq!(human_tokens(812), "812");
        assert_eq!(human_tokens(45_200), "45.2k");
        assert_eq!(human_tokens(3_100_000), "3.1M");
        assert_eq!(human_bytes(512), "512 B");
        assert_eq!(human_bytes(1536), "1.5 KB");
        let now = DateTime::parse_from_rfc3339("2026-11-20T12:00:00Z")
            .unwrap()
            .to_utc();
        assert_eq!(human_age("2026-11-20T11:55:00Z", now), "5m");
        assert_eq!(human_age("2026-11-08T12:00:00Z", now), "12d");
        assert_eq!(human_age("", now), "");
    }

    #[test]
    fn task_and_decision_rows_and_details_round_trip() {
        let task = TaskRow {
            id: "hub-t17".into(),
            title: "Tasks and decisions in shared model".into(),
            body: "Wire View, Model, pages, offers".into(),
            state: "in_progress".into(),
            prev_state: String::new(),
            blocked_reason: String::new(),
            blocked_by_decision: false,
            parent_id: "hub-t1".into(),
            source: "rmuxai".into(),
            target_hosts: vec!["hub".into(), "laptop".into()],
            owner: "worker@hub".into(),
            assigned_by: "lead@hub".into(),
            priority: 1,
            created_by: "lead@hub".into(),
            created_at: "2026-12-04T10:00:00Z".into(),
            updated_at: "2026-12-04T11:00:00Z".into(),
            version: 3,
            ..TaskRow::default()
        };
        let dec = DecisionRow {
            id: "hub-d4".into(),
            item_id: "hub-t17".into(),
            kind: "design".into(),
            blocking: true,
            question: "Ship Tasks page first?".into(),
            options: vec![
                DecisionOptionRow {
                    key: "A".into(),
                    label: "Yes".into(),
                    detail: "Include both tabs".into(),
                },
                DecisionOptionRow {
                    key: "B".into(),
                    label: "No".into(),
                    detail: String::new(),
                },
            ],
            recommendation: "A".into(),
            needs: "relay".into(),
            asked_by: "worker@hub".into(),
            asked_at: "2026-12-04T10:30:00Z".into(),
            status: "open".into(),
            note_count: 1,
            ..DecisionRow::default()
        };
        let td = TaskDetail {
            item: task.clone(),
            refs: vec![TaskRefRow {
                id: 1,
                item_id: "hub-t17".into(),
                source: "rmuxai".into(),
                line: "task-model2".into(),
                revision: "abc1234".into(),
                published: true,
                is_head: true,
                ..TaskRefRow::default()
            }],
            deps: vec![TaskDepRow {
                item_id: "hub-t17".into(),
                depends_on: "hub-t6".into(),
                created_at: "2026-12-04T10:00:00Z".into(),
            }],
            decisions: vec![dec.clone()],
            notes: vec![TaskNoteRow {
                id: 5,
                item_id: "hub-t17".into(),
                kind: "note".into(),
                author: "worker@hub".into(),
                body: "started".into(),
                created_at: "2026-12-04T10:05:00Z".into(),
            }],
            ..TaskDetail::default()
        };
        let td_back: TaskDetail =
            serde_json::from_str(&serde_json::to_string(&td).unwrap()).unwrap();
        assert_eq!(td_back, td);

        let dd = DecisionDetail {
            decision: dec.clone(),
            notes: vec![DecisionNoteRow {
                id: 2,
                decision_id: "hub-d4".into(),
                author: "lead@hub".into(),
                host: "hub".into(),
                body: "checking with operator".into(),
                created_at: "2026-12-04T10:40:00Z".into(),
            }],
            shared_msg_decisions: vec![],
        };
        let dd_back: DecisionDetail =
            serde_json::from_str(&serde_json::to_string(&dd).unwrap()).unwrap();
        assert_eq!(dd_back, dd);

        let view = View {
            at: "2026-12-04T12:00:00Z".into(),
            host: "hub".into(),
            hosts: vec![],
            tasks_host: "hub".into(),
            tasks_error: String::new(),
            decisions_error: "decisions store timeout".into(),
            stage_display: Some(true),
            tasks: vec![task],
            decisions: vec![dec],
        };
        let v_back: View = serde_json::from_str(&serde_json::to_string(&view).unwrap()).unwrap();
        assert_eq!(v_back, view);

        // Older View JSON without tasks/decisions still deserializes cleanly.
        let old_view: View =
            serde_json::from_str(r#"{"at":"2026-12-04T12:00:00Z","host":"hub","hosts":[]}"#)
                .unwrap();
        assert!(old_view.tasks.is_empty() && old_view.decisions.is_empty());
        assert_eq!(old_view.tasks_host, "");
        assert_eq!(old_view.decisions_error, "");
        assert_eq!(old_view.stage_display, None);
    }
}
