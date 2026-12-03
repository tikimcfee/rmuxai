//! An agent's terminal closed: record it ended (gone) as soon as termd says so, rather than
//! when the next reader resolves its status (`agent bus run` follows termd's terminal set
//! and calls [`AgentService::terminal_closed`] for each terminal that closes).

use std::collections::BTreeSet;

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
    /// event agree, and returns the agent's name.
    ///
    /// It records nothing when no agent names the session; when a terminal of that id runs
    /// now (a respawn of the name, in a new terminal with the same id, or a termd that
    /// can't say); when its last report already says it ended (a SessionEnd's quit, say:
    /// the resolved status is that report, not gone); or when the status resolves to
    /// anything else. A cleanup that removed the record meanwhile is no error: nothing is
    /// recorded. (The report carries the agent's `_spawn_id` when it has one, which only
    /// agy agents do.)
    pub fn terminal_closed(&self, session: &str) -> Result<Option<String>> {
        let Some(agent) = self
            .storage
            .list_agents()?
            .into_iter()
            .find(|a| a.session_name == session)
        else {
            return Ok(None);
        };
        if !matches!(self.tmux.session_exists(session), Ok(false)) {
            return Ok(None);
        }
        let spawn_id = self.state_value(&agent.name, STATE_KEY_SPAWN_ID);
        let (info, reported) = match self.resolve_status(&agent.name) {
            Ok(r) => r,
            Err(_) if self.cleaned_up(&agent.name) => return Ok(None),
            Err(e) => return Err(e),
        };
        let already_ended = reported
            .as_ref()
            .is_some_and(|r| r.status == AGENT_STATUS_ENDED);
        if info.status != AGENT_STATUS_ENDED || info.end_reason != END_GONE || already_ended {
            return Ok(None);
        }
        let res = self.report(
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
        );
        match res {
            Ok(()) => Ok(Some(agent.name)),
            Err(_) if self.cleaned_up(&agent.name) => Ok(None),
            Err(e) => Err(e),
        }
    }

    /// The agents whose terminal isn't in `terminals` (a namespace's set, followed from
    /// now) and whose last report doesn't say they ended: each goes through
    /// [`AgentService::terminal_closed`] (`agent bus run`'s first follow, after a reboot
    /// or a namespace that left while no bus ran). Returns those recorded gone, and the
    /// errors.
    pub fn reconcile_terminals(
        &self,
        terminals: &BTreeSet<String>,
    ) -> (Vec<String>, Vec<anyhow::Error>) {
        let (mut gone, mut errs) = (Vec::new(), Vec::new());
        let agents = match self.storage.list_agents() {
            Ok(a) => a,
            Err(e) => return (gone, vec![e]),
        };
        for a in agents {
            if terminals.contains(&a.session_name) {
                continue;
            }
            if self
                .reported_status(&a.name)
                .ok()
                .flatten()
                .is_some_and(|r| r.status == AGENT_STATUS_ENDED)
            {
                continue;
            }
            match self.terminal_closed(&a.session_name) {
                Ok(Some(name)) => gone.push(name),
                Ok(None) => {}
                Err(e) => errs.push(e),
            }
        }
        (gone, errs)
    }

    /// Whether the agent's record is gone (cleanup ran meanwhile).
    fn cleaned_up(&self, name: &str) -> bool {
        matches!(self.storage.get_agent(name), Ok(None))
    }
}
