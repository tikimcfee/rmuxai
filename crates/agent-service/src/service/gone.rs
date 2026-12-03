//! An agent's terminal closed: record it ended (gone) as soon as termd says so, rather than
//! when the next reader resolves its status (`agent bus run` follows termd's terminal set
//! and calls [`AgentService::terminal_closed`] for each terminal that closes).

use anyhow::Result;

use agent_backend::END_GONE;

use super::agent_service::{AGENT_STATUS_ENDED, AgentService};
use super::status::{STATE_KEY_SPAWN_ID, StatusReport};

/// The event of the report [`AgentService::terminal_closed`] records.
pub const EVENT_TERMINAL_CLOSED: &str = "TerminalClosed";

impl AgentService {
    /// The terminal named `session` closed (or its namespace left). For the agent whose
    /// record names that session, when its status now resolves to ended (gone), records
    /// that through [`AgentService::report`], so the stored status and the published
    /// event agree, and returns the agent's name. It records nothing when no agent names
    /// the session, when its last report already says it ended (a SessionEnd's quit, say:
    /// the resolved status is that report, not gone), or when the status resolves to
    /// anything else (a respawn of the name runs in a new terminal of the same id). The
    /// report carries the spawn id read before resolving, so a respawn that lands in
    /// between refuses it.
    pub fn terminal_closed(&self, session: &str) -> Result<Option<String>> {
        let Some(agent) = self
            .storage
            .list_agents()?
            .into_iter()
            .find(|a| a.session_name == session)
        else {
            return Ok(None);
        };
        let spawn_id = self.state_value(&agent.name, STATE_KEY_SPAWN_ID);
        let (info, reported) = self.resolve_status(&agent.name)?;
        let already_ended = reported
            .as_ref()
            .is_some_and(|r| r.status == AGENT_STATUS_ENDED);
        if info.status != AGENT_STATUS_ENDED || info.end_reason != END_GONE || already_ended {
            return Ok(None);
        }
        self.report(
            &agent.name,
            StatusReport {
                status: AGENT_STATUS_ENDED,
                end_reason: END_GONE,
                event: EVENT_TERMINAL_CLOSED.into(),
                detail: format!(
                    "its terminal {session} closed; agent resume {} continues its session",
                    agent.name
                ),
                spawn_id,
                ..Default::default()
            },
        )?;
        Ok(Some(agent.name))
    }
}
