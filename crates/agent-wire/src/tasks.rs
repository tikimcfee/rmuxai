//! Fleet task & decision layer RPC wire types (`OP_TASKS`, `docs/TASKS.md`).
//!
//! Shared between `agent-bus` (which re-exports every type and constant here
//! under its existing root paths), `agent-manager-core`, and display clients.
//! Note that the row-shaped manage-view detail types remain at
//! [`crate::fleet::TaskDetail`] / [`crate::fleet::DecisionDetail`] (re-exported
//! at the crate root); the typed RPC detail replies live here as
//! [`TaskDetail`] and [`DecisionDetail`].

use std::collections::BTreeMap;
use std::fmt;

use serde::{Deserialize, Serialize};

use crate::practice_view::{PracticeProposal, PracticeProposalsReply, PracticeProposeRequest};
use crate::serde_helpers::{
    default_task_priority, default_task_version, is_false, is_zero_i64, null_default,
};
use crate::time::Time;
use crate::validate::{WireError, quote_wire};

/// Current task-store schema major version (`task_meta.schema_version`).
/// Schema v3 (S0): four states plus badges, reports and links. Additive
/// capabilities (such as practice change proposals) are advertised via
/// [`TaskStoreInfo::features`] instead of a major bump.
pub const TASK_SCHEMA_VERSION: u32 = 3;

/// Feature name advertised in [`TaskStoreInfo::features`] when the task store
/// serves [`TaskAction::PracticeProposalCreate`] / `List` / `Show` / `Answer`.
pub const TASK_FEATURE_PRACTICE_PROPOSALS: &str = "practice_proposals";

/// Default priority for newly created task items (`0=urgent, 1=high, 2=normal, 3=low`).
pub const TASK_DEFAULT_PRIORITY: i32 = 2;

/// Task-store schema a client speaks, carried in [`TaskRequest::schema`].
/// A v3 store answers a request with a lower (or absent) schema only for the
/// actions whose shape did not change in v3, and refuses the rest with one
/// clear message (design S0 §3.1).
pub const TASK_CLIENT_SCHEMA: u32 = 3;

/// The refusal for a pre-v3 state (`in_progress` aside, which the CLI maps to
/// `active`): those states are badges now (design S0 §8).
pub const TASK_PRE_V3_STATE_HINT: &str = "states are open, active, blocked, done, cancelled; checks, landings and installs are badges now (agent run --task, land-check)";

/// The one refusal a v3 store gives a client that predates schema v3, for the
/// actions whose shape changed (design S0 §3.1); the manage view's
/// `tasks_error` carries the same text.
pub fn pre_v3_client_refusal(hub: &str) -> String {
    format!(
        "the task store on {hub} is at schema v3 and this client is older (v2): upgrade agent on this host (the wall and the phone bundle need a newer rmuxai pin)"
    )
}

/// The refusal a v3 client gives a store that predates schema v3 (design S0
/// §3.1).
pub fn pre_v3_store_refusal(hub: &str) -> String {
    format!("the task store on {hub} runs an older agent (schema v2): upgrade the hub first")
}

/// Lifecycle state of a [`TaskItem`] (`task_items.state`).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TaskState {
    #[default]
    Open,
    /// Claimed and being worked (schema v3).
    Active,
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
        TaskState::Active,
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
            TaskState::Active => "active",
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
                | TaskState::Active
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
    type Err = WireError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "open" => Ok(TaskState::Open),
            "active" => Ok(TaskState::Active),
            "in_progress" => Ok(TaskState::InProgress),
            "review" => Ok(TaskState::Review),
            "green" => Ok(TaskState::Green),
            "landed" => Ok(TaskState::Landed),
            "installed" => Ok(TaskState::Installed),
            "blocked" => Ok(TaskState::Blocked),
            "done" => Ok(TaskState::Done),
            "cancelled" => Ok(TaskState::Cancelled),
            _ => Err(WireError(format!(
                "invalid task state {}: expected open, active, in_progress, review, green, landed, installed, blocked, done or cancelled",
                quote_wire(s)
            ))),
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
    /// A `friction +1` on a report (schema v3).
    Vote,
    /// What a migration or a legacy import did to the item (schema v3).
    Import,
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
            TaskNoteKind::Vote => "vote",
            TaskNoteKind::Import => "import",
        }
    }
}

impl fmt::Display for TaskNoteKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl std::str::FromStr for TaskNoteKind {
    type Err = WireError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "note" => Ok(TaskNoteKind::Note),
            "transition" => Ok(TaskNoteKind::Transition),
            "claim" => Ok(TaskNoteKind::Claim),
            "release" => Ok(TaskNoteKind::Release),
            "ref" => Ok(TaskNoteKind::Ref),
            "check" => Ok(TaskNoteKind::Check),
            "decision" => Ok(TaskNoteKind::Decision),
            "vote" => Ok(TaskNoteKind::Vote),
            "import" => Ok(TaskNoteKind::Import),
            _ => Err(WireError(format!(
                "invalid task note kind {}: expected note, transition, claim, release, ref, check, decision, vote or import",
                quote_wire(s)
            ))),
        }
    }
}

/// Declares a snake_case wire enum with `as_str`, `Display`, `FromStr` and an
/// `ALL` list, failing `FromStr` with the full list of accepted names.
macro_rules! wire_str_enum {
    ($(#[$m:meta])* $name:ident, $what:literal, { $($(#[$vm:meta])* $var:ident => $s:literal),+ $(,)? }) => {
        $(#[$m])*
        #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
        #[serde(rename_all = "snake_case")]
        pub enum $name { $($(#[$vm])* $var),+ }

        impl $name {
            pub const ALL: &[$name] = &[$($name::$var),+];

            pub const fn as_str(self) -> &'static str {
                match self { $($name::$var => $s),+ }
            }
        }

        impl fmt::Display for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str(self.as_str())
            }
        }

        impl std::str::FromStr for $name {
            type Err = WireError;

            fn from_str(s: &str) -> Result<Self, Self::Err> {
                match s {
                    $($s => Ok($name::$var),)+
                    _ => Err(WireError(format!(
                        concat!("invalid ", $what, " {}: expected {}"),
                        quote_wire(s),
                        [$($s),+].join(", ")
                    ))),
                }
            }
        }
    };
}

wire_str_enum!(
    /// What a work item is (`task_items.kind`, schema v3): a `report` of a
    /// problem (friction, a dream's finding) or a `task` that does work.
    #[derive(Default)]
    TaskKind, "task kind", {
        /// Work to do (the default).
        #[default]
        Task => "task",
        /// A filed problem; closes when every task that `--resolves` it is done.
        Report => "report",
    }
);

impl TaskKind {
    pub fn is_task(&self) -> bool {
        *self == TaskKind::Task
    }
}

wire_str_enum!(
    /// How a closed item was closed (`task_items.outcome`, schema v3).
    TaskOutcome, "task outcome", {
        /// Landed code (`landed_rev` is set).
        Commit => "commit",
        /// Closed with a written resolution and no commit.
        Note => "note",
        /// Closed by an operational action (an install, a config change).
        Action => "action",
        /// Will not be fixed.
        Wontfix => "wontfix",
        /// Duplicates another report (linked with [`TaskLinkKind::Duplicate`]).
        Duplicate => "duplicate",
    }
);

wire_str_enum!(
    /// Kind of a [`TaskLink`] (`task_links.kind`, schema v3).
    TaskLinkKind, "task link kind", {
        /// `task_id` resolves the report `report_id` (`--resolves`).
        Resolves => "resolves",
        /// Report `task_id` duplicates report `report_id`.
        Duplicate => "duplicate",
    }
);

/// One link between items (`task_links`, schema v3). `report_id` is always a
/// [`TaskKind::Report`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TaskLink {
    #[serde(default, deserialize_with = "null_default")]
    pub task_id: String,
    #[serde(default, deserialize_with = "null_default")]
    pub report_id: String,
    pub kind: TaskLinkKind,
    #[serde(default)]
    pub created_at: Time,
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
    type Err = WireError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            // TODO(task-source): remove "worktree" and "branch" aliases one release after task-source.
            "checkout" | "worktree" => Ok(TaskArtifactKind::Checkout),
            "line" | "branch" => Ok(TaskArtifactKind::Line),
            "agent" => Ok(TaskArtifactKind::Agent),
            "job" => Ok(TaskArtifactKind::Job),
            "friction" => Ok(TaskArtifactKind::Friction),
            _ => Err(WireError(format!(
                "invalid task artifact kind {}: expected checkout, line, agent, job or friction",
                quote_wire(s)
            ))),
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
    type Err = WireError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "fleet_build" => Ok(TaskInstallSource::FleetBuild),
            "version_check" => Ok(TaskInstallSource::VersionCheck),
            "manual" => Ok(TaskInstallSource::Manual),
            _ => Err(WireError(format!(
                "invalid install source {}: expected fleet_build, version_check or manual",
                quote_wire(s)
            ))),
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
    type Err = WireError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "design" => Ok(DecisionKind::Design),
            "install" => Ok(DecisionKind::Install),
            "push" => Ok(DecisionKind::Push),
            "delete" => Ok(DecisionKind::Delete),
            _ => Err(WireError(format!(
                "invalid decision kind {}: expected design, install, push or delete",
                quote_wire(s)
            ))),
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
    type Err = WireError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "relay" => Ok(DecisionNeeds::Relay),
            "person" => Ok(DecisionNeeds::Person),
            "signed" => Ok(DecisionNeeds::Signed),
            _ => Err(WireError(format!(
                "invalid decision needs level {}: expected relay, person or signed",
                quote_wire(s)
            ))),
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
    type Err = WireError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "open" => Ok(DecisionStatus::Open),
            "answered" => Ok(DecisionStatus::Answered),
            "withdrawn" => Ok(DecisionStatus::Withdrawn),
            _ => Err(WireError(format!(
                "invalid decision status {}: expected open, answered or withdrawn",
                quote_wire(s)
            ))),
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
    type Err = WireError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "relayed" => Ok(ProofKind::Relayed),
            "cli_unverified_person" => Ok(ProofKind::CliUnverifiedPerson),
            "ui_direct" => Ok(ProofKind::UiDirect),
            "signed_presence" => Ok(ProofKind::SignedPresence),
            _ => Err(WireError(format!(
                "invalid proof kind {}: expected relayed, cli_unverified_person, ui_direct or signed_presence",
                quote_wire(s)
            ))),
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
    type Err = WireError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "verbatim" => Ok(AnswerKind::Verbatim),
            "summary" => Ok(AnswerKind::Summary),
            _ => Err(WireError(format!(
                "invalid answer kind {}: expected verbatim or summary",
                quote_wire(s)
            ))),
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
    /// Canonical revision ID on the published default line that landed this
    /// task when rewritten (cherry-pick, rebase, squash, or `--landed-via`).
    /// Empty for direct containment of `green_revision` (or before landing).
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub landed_revision: String,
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
    /// Report or task (schema v3).
    #[serde(default, skip_serializing_if = "TaskKind::is_task")]
    pub kind: TaskKind,
    /// Why and how it was closed; required to enter done or cancelled (schema v3).
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub resolution: String,
    /// How it was closed (schema v3; `None` while open).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub outcome: Option<TaskOutcome>,
    /// Verbatim error, command and exit code; for an attached failed command,
    /// its JSON (schema v3).
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub error_signature: String,
    /// Host the item was filed from (reports; schema v3).
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub origin_host: String,
    /// The pre-v3 record this item was imported from: `friction:<host>#<n>`
    /// or `finding:<host>#<n>` (schema v3).
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub legacy_ref: String,
    /// Badge: the head revision a registered check last passed at (schema v3).
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub check_rev: String,
    /// Badge: the published revision that landed this item (schema v3).
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub landed_rev: String,
    /// Links to reports (`--resolves`, duplicates), both directions (schema v3).
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "Vec::is_empty"
    )]
    pub links: Vec<TaskLink>,
    /// On a reply to a transition into done of an item with a parent: how many
    /// of the parent's children are still open (the S1 router's seam).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_open_children: Option<u32>,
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
            landed_revision: String::new(),
            priority: TASK_DEFAULT_PRIORITY,
            created_by: String::new(),
            created_at: Time::zero(),
            updated_at: Time::zero(),
            closed_at: Time::zero(),
            version: 1,
            kind: TaskKind::Task,
            resolution: String::new(),
            outcome: None,
            error_signature: String::new(),
            origin_host: String::new(),
            legacy_ref: String::new(),
            check_rev: String::new(),
            landed_rev: String::new(),
            links: Vec::new(),
            parent_open_children: None,
        }
    }
}

impl TaskItem {
    /// Revision an installed build must contain: `landed_revision` when
    /// recorded for a rewritten landing, otherwise `green_revision`.
    pub fn effective_landed_revision(&self) -> &str {
        let landed = self.landed_revision.trim();
        if !landed.is_empty() {
            landed
        } else {
            self.green_revision.trim()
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

/// Direct ancestry containment (`green_revision` is an ancestor of the published tip).
pub const LAND_MATCH_CONTAINED: &str = "contained";
/// Every non-empty task commit matched a commit on the published line by `git patch-id --stable`.
pub const LAND_MATCH_PATCH_ID: &str = "patch_id";
/// Cumulative diff `merge-base..green_revision` matched a squash commit on the published line by `git patch-id --stable`.
pub const LAND_MATCH_SQUASH_PATCH_ID: &str = "squash_patch_id";
/// Explicit operator/lead record via `agent task update --state landed --landed-via <rev> --note ...`.
pub const LAND_MATCH_EXPLICIT: &str = "explicit";
/// Batch child landed via its parent batch task's verified landing (e.g. a
/// squash-merged integration branch whose parent matched `landed_revision`).
pub const LAND_MATCH_BATCH: &str = "batch";
/// A published commit names the task in a `Task:` trailer (schema v3); the
/// task needs no head revision.
pub const LAND_MATCH_TRAILER: &str = "trailer";
/// Land-check's batch record of published commits no task claimed (schema
/// v3); the record needs no head revision.
pub const LAND_MATCH_RECORD: &str = "record";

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
    /// How the landing was proved: `"contained"` (default when omitted),
    /// `"patch_id"`, `"squash_patch_id"`, or `"explicit"`.
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub match_kind: String,
    /// Canonical revision on the published default line that proved the
    /// landing when rewritten (`patch_id`, `squash_patch_id`, `explicit`).
    /// Empty for direct containment of `green_revision`.
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub landed_revision: String,
    /// Optional `agent run` check job ID recorded in the transition note for
    /// `--landed-via <rev> --job <id>`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub check_job_id: Option<i64>,
    /// Parent batch task ID when `match_kind == "batch"`.
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub batch_parent: String,
    /// When set, the store records `published_tip` as the source's last
    /// scanned tip (`task_meta.land_scan:<source>`) in this landing's own
    /// transaction (schema v3: land-check's last landing of a run).
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub scan_source: String,
}

/// Verified direct child revision whose head ref is an ancestor of a parent
/// batch task's checked revision (verified in the check's source checkout).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct BatchChildProof {
    #[serde(default, deserialize_with = "null_default")]
    pub item_id: String,
    #[serde(default, deserialize_with = "null_default")]
    pub revision: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub source_url: String,
}

/// Proof backing `review -> green` for a direct child task citing a parent
/// batch task's already-recorded passing check (`task update --state green --batch PARENT`).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct BatchGreenProof {
    #[serde(default, deserialize_with = "null_default")]
    pub parent_id: String,
    /// Parent's checked (`green_revision`) revision that contains this child's head ref.
    #[serde(default, deserialize_with = "null_default")]
    pub parent_revision: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub source_url: String,
}

/// One direct child task moved `review -> green` alongside its parent batch check.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct BatchGreenedChild {
    #[serde(default, deserialize_with = "null_default")]
    pub id: String,
    #[serde(default, deserialize_with = "null_default")]
    pub revision: String,
    #[serde(default)]
    pub version: i64,
}

/// One direct child task left untouched by a parent batch check, with why.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct BatchSkippedChild {
    #[serde(default, deserialize_with = "null_default")]
    pub id: String,
    #[serde(default, deserialize_with = "null_default")]
    pub reason: String,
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
    /// `report` for `friction add` and a dream's report (schema v3).
    #[serde(default, skip_serializing_if = "TaskKind::is_task")]
    pub kind: TaskKind,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub error_signature: String,
    /// Host the report was filed from; the store checks it against the
    /// verified caller host (schema v3).
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub origin_host: String,
    /// Reports this task resolves (`--resolves`, schema v3).
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "Vec::is_empty"
    )]
    pub resolves: Vec<String>,
    /// Create it `active`, owned by the caller (`--claim`, schema v3).
    #[serde(default, skip_serializing_if = "is_false")]
    pub claim: bool,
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
    /// Refused since `agent task check` took over (kept so the refusal names
    /// the replacement).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub job_id: Option<i64>,
    /// Removed in schema v3 (refused); the field goes once nothing sets it.
    #[serde(default, skip_serializing_if = "is_false")]
    pub no_job: bool,
    /// Land-check's evidence for moving the task to done with a landing
    /// (schema v3: `state` must be done).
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
    /// Resolution recorded with the update; required when `state` is done or
    /// cancelled (schema v3).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resolution: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub outcome: Option<TaskOutcome>,
    /// Reports to link with `resolves` (`--resolves`, schema v3).
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "Vec::is_empty"
    )]
    pub add_resolves: Vec<String>,
    /// Reports to unlink (`--unresolve`, schema v3).
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "Vec::is_empty"
    )]
    pub rm_resolves: Vec<String>,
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
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expected_version: Option<i64>,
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
    /// Required to close (schema v3).
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub resolution: String,
    /// Defaults to `commit` when `landed_rev` is set, else `note` (schema v3).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub outcome: Option<TaskOutcome>,
    /// Report this report duplicates (outcome `duplicate`, schema v3).
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub duplicate_of: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expected_version: Option<i64>,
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
    /// Only reports or only tasks (schema v3).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kind: Option<TaskKind>,
    /// Only items filed from this host (`friction list --host`, schema v3).
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub origin_host: String,
}

/// Request payload of the removed `task ready` (schema v3 dropped the action;
/// the type stays only for its re-export in this crate's `lib.rs`, which goes
/// in the same change that removes the remaining pre-v3 names).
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
    /// Direct child revisions verified as ancestors of `revision` in
    /// `source_dir`, moved `review -> green` alongside the parent batch when
    /// the parent check passes.
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "Vec::is_empty"
    )]
    pub batch_children: Vec<BatchChildProof>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expected_version: Option<i64>,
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
            batch_children: Vec::new(),
            expected_version: None,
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

const B64_ALPHABET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";

fn b64_encode(input: &[u8]) -> String {
    let mut out = Vec::with_capacity(input.len().div_ceil(3) * 4);
    for chunk in input.chunks(3) {
        let b0 = u32::from(chunk[0]);
        let b1 = if chunk.len() > 1 {
            u32::from(chunk[1])
        } else {
            0
        };
        let b2 = if chunk.len() > 2 {
            u32::from(chunk[2])
        } else {
            0
        };
        let n = (b0 << 16) | (b1 << 8) | b2;
        out.push(B64_ALPHABET[((n >> 18) & 0x3f) as usize]);
        out.push(B64_ALPHABET[((n >> 12) & 0x3f) as usize]);
        if chunk.len() > 1 {
            out.push(B64_ALPHABET[((n >> 6) & 0x3f) as usize]);
        } else {
            out.push(b'=');
        }
        if chunk.len() > 2 {
            out.push(B64_ALPHABET[(n & 0x3f) as usize]);
        } else {
            out.push(b'=');
        }
    }
    String::from_utf8(out).expect("base64 output is ASCII")
}

fn b64_val(b: u8) -> Option<u8> {
    match b {
        b'A'..=b'Z' => Some(b - b'A'),
        b'a'..=b'z' => Some(b - b'a' + 26),
        b'0'..=b'9' => Some(b - b'0' + 52),
        b'+' => Some(62),
        b'/' => Some(63),
        _ => None,
    }
}

fn b64_decode(input: &str) -> Result<Vec<u8>, &'static str> {
    let bytes = input.as_bytes();
    if !bytes.len().is_multiple_of(4) {
        return Err("invalid length");
    }
    if bytes.is_empty() {
        return Ok(Vec::new());
    }
    let (chunks, _) = bytes.as_chunks::<4>();
    let mut out = Vec::with_capacity(chunks.len() * 3);
    let last_chunk = chunks.len() - 1;
    for (idx, chunk) in chunks.iter().enumerate() {
        let is_last = idx == last_chunk;
        let a = b64_val(chunk[0]).ok_or("invalid byte")?;
        let b = b64_val(chunk[1]).ok_or("invalid byte")?;
        match (chunk[2], chunk[3]) {
            (b'=', b'=') if is_last => {
                if (b & 0x0f) != 0 {
                    return Err("non-zero trailing bits");
                }
                out.push((a << 2) | (b >> 4));
            }
            (c_byte, b'=') if is_last => {
                let c = b64_val(c_byte).ok_or("invalid byte")?;
                if (c & 0x03) != 0 {
                    return Err("non-zero trailing bits");
                }
                out.push((a << 2) | (b >> 4));
                out.push((b << 4) | (c >> 2));
            }
            (c_byte, d_byte) => {
                let c = b64_val(c_byte).ok_or("invalid byte")?;
                let d = b64_val(d_byte).ok_or("invalid byte")?;
                out.push((a << 2) | (b >> 4));
                out.push((b << 4) | (c >> 2));
                out.push((c << 6) | d);
            }
        }
    }
    Ok(out)
}

impl TaskCheckScriptReply {
    /// Encodes raw check script bytes for transport.
    pub fn encode_content(bytes: &[u8]) -> String {
        b64_encode(bytes)
    }

    /// Decodes `content_base64`, enforcing [`MAX_CHECK_SCRIPT_BYTES`] before
    /// and after decoding.
    pub fn decode_content(&self) -> Result<Vec<u8>, WireError> {
        let max_b64 = MAX_CHECK_SCRIPT_BYTES.div_ceil(3) * 4;
        if self.content_base64.len() > max_b64 {
            return Err(WireError(format!(
                "check script payload exceeds maximum size of {} bytes",
                MAX_CHECK_SCRIPT_BYTES
            )));
        }
        let bytes = b64_decode(&self.content_base64)
            .map_err(|e| WireError(format!("check script content is not valid base64: {e}")))?;
        if bytes.len() > MAX_CHECK_SCRIPT_BYTES {
            return Err(WireError(format!(
                "check script payload ({} bytes) exceeds maximum size of {} bytes",
                bytes.len(),
                MAX_CHECK_SCRIPT_BYTES
            )));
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
    /// The last published tip land-check scanned, per source (schema v3).
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "BTreeMap::is_empty"
    )]
    pub land_scans: BTreeMap<String, String>,
}

/// Request payload for `friction +1` (a vote on a report, schema v3).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TaskVoteRequest {
    #[serde(default, deserialize_with = "null_default")]
    pub id: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub note: String,
    /// The voter's failed command, as an `error_signature` JSON, if attached.
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub error_signature: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expected_version: Option<i64>,
}

/// One write queued in a host's outbox while the hub was unreachable
/// (schema v3, design S0 §5). Only appends that need no fresh read queue.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum OutboxAction {
    /// A report (`friction add`, a dream's report).
    Create(TaskCreateRequest),
    /// A vote (`friction +1`).
    Vote(TaskVoteRequest),
    /// A note append (`task update ID --note` and nothing else).
    Note {
        #[serde(default, deserialize_with = "null_default")]
        id: String,
        #[serde(default, deserialize_with = "null_default")]
        note: String,
    },
    /// A pre-v3 friction or findings row carried by the v3 migration.
    ImportLegacy(Box<LegacyRecord>),
}

/// One outbox entry as sent in [`OutboxApplyRequest`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OutboxEntry {
    /// Globally unique: `<host>-<16 hex>` for new writes, `friction:<uid>` or
    /// `finding:<uid>` for legacy rows. The store applies a key once.
    #[serde(default, deserialize_with = "null_default")]
    pub idem_key: String,
    /// Vouched `agent@host` that queued it; its host must be the verified
    /// caller host.
    #[serde(default, deserialize_with = "null_default")]
    pub created_by: String,
    #[serde(default)]
    pub created_at: Time,
    pub action: OutboxAction,
}

/// Request payload for [`TaskAction::OutboxApply`]: a host's pending entries,
/// in its outbox order.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct OutboxApplyRequest {
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "Vec::is_empty"
    )]
    pub entries: Vec<OutboxEntry>,
}

wire_str_enum!(
    /// What the store did with one [`OutboxEntry`].
    OutboxOutcome, "outbox outcome", {
        /// Applied now.
        Applied => "applied",
        /// The key was applied before; `item_id` is the original result.
        AlreadyApplied => "already_applied",
        /// Refused (validation); `detail` says why. Never retried.
        Refused => "refused",
    }
);

/// The store's answer for one [`OutboxEntry`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OutboxEntryResult {
    #[serde(default, deserialize_with = "null_default")]
    pub idem_key: String,
    pub outcome: OutboxOutcome,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub item_id: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub detail: String,
}

wire_str_enum!(
    /// Which pre-v3 table a [`LegacyRecord`] came from.
    LegacySource, "legacy source", {
        Friction => "friction",
        Finding => "finding",
    }
);

/// A pre-v3 `friction` or `findings` row, carried to the hub store by the
/// outbox (schema v3, design S0 §4). Field names follow the legacy columns;
/// `meta` holds what has no item column (cwd, build, parent, practice_path,
/// project, citations, dream_id, accept_note, the friction kind).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LegacyRecord {
    pub source: LegacySource,
    /// The legacy row's globally unique uid (`<host>-<hex>`).
    #[serde(default, deserialize_with = "null_default")]
    pub uid: String,
    /// Host whose table held it.
    #[serde(default, deserialize_with = "null_default")]
    pub host: String,
    /// Its id in that table (`friction #<n>`, `finding #<n>`).
    #[serde(default)]
    pub number: i64,
    #[serde(default, deserialize_with = "null_default")]
    pub filed_by: String,
    #[serde(default, deserialize_with = "null_default")]
    pub summary: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub detail: String,
    /// The attached failed command (AttachedCommand JSON), verbatim.
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub command: String,
    /// Legacy status: friction open|accepted|resolved|wontfix|duplicate;
    /// finding pending|open|fixed|wontfix|duplicate|dropped.
    #[serde(default, deserialize_with = "null_default")]
    pub status: String,
    /// `accepted_by` (friction) or the routed `owner` (finding).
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
    pub resolved_by: String,
    #[serde(default, skip_serializing_if = "Time::is_zero")]
    pub resolved_at: Time,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub resolution: String,
    /// The uid of the row it duplicates, if any.
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub duplicate_of: String,
    #[serde(default)]
    pub created_at: Time,
    #[serde(default)]
    pub updated_at: Time,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub meta: BTreeMap<String, String>,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "Vec::is_empty"
    )]
    pub votes: Vec<LegacyVote>,
}

/// One `friction_votes` row of a [`LegacyRecord`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LegacyVote {
    #[serde(default, deserialize_with = "null_default")]
    pub uid: String,
    #[serde(default, deserialize_with = "null_default")]
    pub voter: String,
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
    pub command: String,
    #[serde(default)]
    pub created_at: Time,
}

/// One action dispatched through `AgentService::tasks` and `OP_TASKS`.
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
    /// Create a practice change proposal in the hub task DB.
    PracticeProposalCreate(PracticeProposeRequest),
    /// List practice change proposals (open plus up to `limit_closed` newest closed).
    PracticeProposalList {
        #[serde(default, skip_serializing_if = "is_false")]
        include_closed: bool,
        #[serde(default)]
        limit_closed: usize,
    },
    /// Fetch one practice change proposal by ID.
    PracticeProposalShow {
        #[serde(default)]
        id: i64,
    },
    /// Answer (decline / comment / withdraw, or local-store-host accept with `commit`)
    /// a practice change proposal.
    PracticeProposalAnswer {
        #[serde(default)]
        id: i64,
        #[serde(default, deserialize_with = "null_default")]
        answer_action: String,
        #[serde(
            default,
            deserialize_with = "null_default",
            skip_serializing_if = "String::is_empty"
        )]
        note: String,
        /// Populated only by the local practice store host after committing an edit.
        #[serde(
            default,
            deserialize_with = "null_default",
            skip_serializing_if = "String::is_empty"
        )]
        commit: String,
    },
    /// A vote on a report (`friction +1`, schema v3).
    Vote(TaskVoteRequest),
    /// A host's queued outbox entries (schema v3); the store applies each in
    /// its own transaction, once per `idem_key`.
    OutboxApply(OutboxApplyRequest),
}

impl TaskAction {
    /// Reports whether this action only reads store state (mutates nothing).
    pub fn is_read_only(&self) -> bool {
        matches!(
            self,
            Self::Info
                | Self::Where { .. }
                | Self::List(_)
                | Self::Show { .. }
                | Self::Artifacts(_)
                | Self::Export
                | Self::ConfigShow
                | Self::ConfigCheckScript { .. }
                | Self::DecideList(_)
                | Self::DecideShow { .. }
                | Self::PracticeProposalList { .. }
                | Self::PracticeProposalShow { .. }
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
    /// Task-store schema the client speaks ([`TASK_CLIENT_SCHEMA`]); absent
    /// (0) from clients that predate schema v3.
    #[serde(default)]
    pub schema: u32,
    #[serde(flatten)]
    pub action: TaskAction,
}

impl TaskRequest {
    pub fn new(action: TaskAction) -> Self {
        Self {
            from: String::new(),
            proof: None,
            schema: TASK_CLIENT_SCHEMA,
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
    /// Additive store capabilities supported by this binary (e.g.
    /// [`TASK_FEATURE_PRACTICE_PROPOSALS`]). Older binaries omit this field.
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "Vec::is_empty"
    )]
    pub features: Vec<String>,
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
#[allow(clippy::large_enum_variant)]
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
    /// The check passed and stamped the check badge (`check_rev`).
    #[serde(default, skip_serializing_if = "is_false")]
    pub passed: bool,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub reason: String,
    /// Direct child tasks whose check badge this parent check stamped.
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "Vec::is_empty"
    )]
    pub batch_checked: Vec<BatchGreenedChild>,
    /// Direct child tasks skipped during a parent batch check, with why.
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "Vec::is_empty"
    )]
    pub batch_skipped: Vec<BatchSkippedChild>,
}

/// Wire reply returned by `AgentService::tasks` and `OP_TASKS`.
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
    PracticeProposal(Box<PracticeProposal>),
    PracticeProposals(PracticeProposalsReply),
    /// One result per [`OutboxEntry`], in request order (schema v3).
    OutboxApplied(Vec<OutboxEntryResult>),
}
