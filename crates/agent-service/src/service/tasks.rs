//! Single write path for the fleet task & decision layer (docs/TASKS.md).
//!
//! Both the local CLI on the store host and remote bus calls (`OP_TASKS`)
//! dispatch through [`AgentService::tasks`], carrying a [`TaskCaller`] that
//! separates the verified caller host from the caller's self-reported agent
//! name and optional decision proof.

use anyhow::{Result, bail};

use agent_bus::{AnswerProof, Caller, TaskReply, TaskRequest};

use super::agent_service::AgentService;

/// Verified host and claimed identity for an [`AgentService::tasks`] call.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TaskCaller {
    /// Bus-verified host of the caller (`Some(local_host)` for local CLI calls
    /// on the store host; `None` for calls arriving on the legacy unverified
    /// bus key `rmux/<host>/rpc/tasks`).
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
    /// [`TaskRequest`]. A missing or legacy `Caller` yields `verified_host: None`.
    pub fn from_bus(bus_caller: Option<&Caller>, req: &TaskRequest) -> Self {
        Self {
            verified_host: bus_caller.and_then(|c| c.host.clone()),
            agent: req.from.clone(),
            proof: req.proof.clone(),
        }
    }

    /// Legacy unverified caller (`verified_host: None`), for tests and legacy paths.
    pub fn unverified(agent: impl Into<String>, proof: Option<AnswerProof>) -> Self {
        Self {
            verified_host: None,
            agent: agent.into(),
            proof,
        }
    }
}

impl AgentService {
    /// Single entry point for all fleet task and decision reads and mutations.
    pub fn tasks(&self, _caller: &TaskCaller, _req: TaskRequest) -> Result<TaskReply> {
        bail!("task store service is not implemented yet")
    }
}
