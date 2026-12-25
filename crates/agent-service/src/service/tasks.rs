//! Single write path for the fleet task layer (`docs/TASKS.md`).
//!
//! Both the local CLI on the store host and remote bus calls (`OP_TASKS`)
//! dispatch through [`AgentService::tasks`], carrying a [`TaskCaller`] that
//! separates the verified caller host from the caller's self-reported agent
//! name and optional person proof.

mod checks_installs;
mod config;
mod landing;
mod lifecycle;
mod queries;
mod snapshot;
mod update;
mod wire;

use anyhow::Result;

use agent_bus::{AnswerProof, Caller, TaskAction, TaskReply, TaskRequest};

use super::agent_service::AgentService;

pub(crate) use agent_base::util::is_disallowed_identity_char;

/// Typed error returned by `AgentService::tasks` when a task item ID does not exist.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TaskNotFoundError {
    pub id: String,
}

impl std::fmt::Display for TaskNotFoundError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "task {:?} not found", self.id)
    }
}

impl std::error::Error for TaskNotFoundError {}

/// Verified host and claimed identity for an [`AgentService::tasks`] call.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TaskCaller {
    /// Bus-verified host of the caller (`Some(local_host)` for local CLI calls
    /// on the store host; `None` only for defensive unverified checks/tests).
    pub verified_host: Option<String>,
    /// Claimed agent name (bare name or `name@host`; empty for a person).
    /// Always vouched against `verified_host` before recording.
    pub agent: String,
    /// Proof supplied for `decide_answer` and lowering `decide_set_needs`.
    pub proof: Option<AnswerProof>,
}

impl TaskCaller {
    /// Caller on the store host itself (local CLI or local watcher).
    pub fn local(
        host: impl Into<String>,
        agent: impl Into<String>,
        proof: Option<AnswerProof>,
    ) -> Self {
        Self {
            verified_host: Some(host.into()),
            agent: agent.into(),
            proof,
        }
    }

    /// Caller constructed by a bus RPC handler from `ctx.caller()` and the wire
    /// [`TaskRequest`]. A missing `Caller` (in-process call without bus context)
    /// yields `verified_host: None`.
    pub fn from_bus(bus_caller: Option<&Caller>, req: &TaskRequest) -> Self {
        Self {
            verified_host: bus_caller.map(|c| c.host.clone()),
            agent: req.from.clone(),
            proof: req.proof.clone(),
        }
    }

    /// Unverified caller (`verified_host: None`), for tests and defensive paths.
    pub fn unverified(agent: impl Into<String>, proof: Option<AnswerProof>) -> Self {
        Self {
            verified_host: None,
            agent: agent.into(),
            proof,
        }
    }
}

/// Marks a write's error as the store's refusal ([`agent_bus::TaskRefused`], carried
/// across the bus as `refused`) unless it is a failure a retry may get past:
/// a storage or I/O error, a version conflict, a moved scan tip, or a git
/// timeout on the store checkout. Land-check withholds its scan tip on
/// anything not refused (design S0 §9).
///
/// It reads the error's types, so a write path that wraps an underlying
/// error must keep it in the chain (`.context(...)`), never format it into
/// a new message (`bail!("... failed: {e:#}")` would turn a retryable
/// failure into a refusal).
pub(crate) fn refusal(err: anyhow::Error) -> anyhow::Error {
    if agent_store::task_items::is_retryable_store_error(&err) || agent_source::is_timeout_err(&err)
    {
        err
    } else {
        anyhow::Error::new(agent_bus::TaskRefused(format!("{err:#}")))
    }
}

impl AgentService {
    /// Single entry point for all fleet task and report reads and mutations.
    ///
    /// Both local CLI commands and remote `OP_TASKS` RPC calls go through this
    /// dispatcher so caller vouching, state transitions, and `publish_changed`
    /// stay unified in one path.
    pub fn tasks(&self, caller: &TaskCaller, req: TaskRequest) -> Result<TaskReply> {
        self.storage.check_task_schema_parsable()?;
        self.storage.check_task_schema_current()?;
        match req.action {
            TaskAction::Info => self.tasks_info(),
            TaskAction::Where { id } => self.tasks_where(&id),
            TaskAction::Create(c) => self.tasks_create(caller, c).map_err(refusal),
            TaskAction::Claim(c) => self.tasks_claim(caller, c),
            TaskAction::Update(u) => self.tasks_update(caller, *u).map_err(refusal),
            TaskAction::Block(b) => self.tasks_block(caller, b),
            TaskAction::Done(d) => self.tasks_done(caller, d).map_err(refusal),
            TaskAction::List(l) => self.tasks_list(l),
            TaskAction::Show { id } => self.tasks_show(&id),
            TaskAction::Artifacts(a) => self.tasks_artifacts(a),
            TaskAction::MarkArtifactCleaned { artifact_id } => {
                self.tasks_mark_artifact_cleaned(artifact_id)
            }
            TaskAction::MarkArtifactsCleaned(m) => self.tasks_mark_artifacts_cleaned(caller, m),
            TaskAction::RecordCheck(rc) => self.tasks_record_check(caller, rc),
            TaskAction::RecordInstall(ri) => self.tasks_record_install(caller, ri),
            TaskAction::Export => self.tasks_export(),
            TaskAction::Import(imp) => self.tasks_import(caller, imp),
            TaskAction::ConfigShow => self.tasks_config_show(),
            TaskAction::ConfigCheckScript { source } => self.tasks_config_check_script(&source),
            TaskAction::ConfigSetCheck(sc) => self.tasks_config_set_check(caller, sc),
            TaskAction::ConfigRmCheck { source } => self.tasks_config_rm_check(caller, &source),
            TaskAction::ConfigSetSource(ss) => self.tasks_config_set_source(caller, ss),
            TaskAction::ConfigRmSource { source } => self.tasks_config_rm_source(caller, &source),
            TaskAction::Vote(v) => self.tasks_vote(caller, v),
            TaskAction::OutboxApply(a) => self.tasks_outbox_apply(caller, a),
            TaskAction::LandScan(req) => self.tasks_land_scan(caller, req).map_err(refusal),
        }
    }
}
