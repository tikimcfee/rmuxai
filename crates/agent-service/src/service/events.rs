//! Go `internal/service/events.go`.

use agent_bus::{AgentChangeEvent, ChangedEvent, MessageLine, SessionEvent, StatusEvent};
use agent_store::Time;

use super::agent_service::AgentService;
use super::status::StatusReport;

/// EventPublisher publishes status events to the agent bus.
/// agent_bus::Publisher implements it.
pub trait EventPublisher: Send + Sync {
    fn publish_status(&self, ev: &StatusEvent) -> anyhow::Result<()>;

    /// Publishes a recorded `MessageLine` (on `rmux/<host>/message`).
    /// A publisher for status alone publishes none.
    fn publish_message_line(&self, _line: &MessageLine) -> anyhow::Result<()> {
        Ok(())
    }

    /// Publishes an agent's spawned or removed change (on
    /// `rmux/<host>/agent/<name>/lifecycle`).
    fn publish_agent_change(&self, _ev: &AgentChangeEvent) -> anyhow::Result<()> {
        Ok(())
    }

    /// Publishes a Claude session's report (on `rmux/<host>/session`).
    fn publish_session(&self, _ev: &SessionEvent) -> anyhow::Result<()> {
        Ok(())
    }

    /// Publishes that a part of the store changed (on `rmux/<host>/changed`).
    fn publish_changed(&self, _ev: &ChangedEvent) -> anyhow::Result<()> {
        Ok(())
    }
}

impl EventPublisher for agent_bus::Publisher {
    fn publish_status(&self, ev: &StatusEvent) -> anyhow::Result<()> {
        agent_bus::Publisher::publish_status(self, ev)
    }

    fn publish_message_line(&self, line: &MessageLine) -> anyhow::Result<()> {
        agent_bus::Publisher::publish_message_line(self, line)
    }

    fn publish_agent_change(&self, ev: &AgentChangeEvent) -> anyhow::Result<()> {
        agent_bus::Publisher::publish_agent_change(self, ev)
    }

    fn publish_session(&self, ev: &SessionEvent) -> anyhow::Result<()> {
        agent_bus::Publisher::publish_session(self, ev)
    }

    fn publish_changed(&self, ev: &ChangedEvent) -> anyhow::Result<()> {
        agent_bus::Publisher::publish_changed(self, ev)
    }
}

/// A store time as the bus carries it.
pub(crate) fn bus_time(t: &Time) -> agent_bus::Time {
    agent_bus::Time::from_timestamp_offset(t.timestamp(), t.offset())
}

impl AgentService {
    /// SetEventPublisher makes report publish a StatusEvent for every status it
    /// records. None (the default) publishes nothing.
    pub fn set_event_publisher(&mut self, p: Option<Box<dyn EventPublisher>>) {
        self.events = p.map(std::sync::Arc::from);
    }

    /// publishStatus announces a recorded report on the bus. Best-effort: the
    /// report is already stored, which is what status readers rely on, so a
    /// missing or failing bus must not fail it. Publishers that want failures
    /// seen (other than agent_bus::ErrNoBus) report them themselves.
    pub(crate) fn publish_status(&self, name: &str, r: &StatusReport, at: &Time) {
        let Some(events) = &self.events else {
            return;
        };
        let _ = events.publish_status(&StatusEvent {
            host: self.cfg.host.clone(),
            agent: name.to_string(),
            status: r.status.to_string(),
            end_reason: r.end_reason.as_str().to_string(),
            event: r.event.clone(),
            detail: r.detail.clone(),
            tool: r.tool.clone(),
            session_id: r.session_id.clone(),
            transcript: r.transcript.clone(),
            at: bus_time(at),
            delivered_ids: r.delivered_ids.clone(),
            superseded_ids: r.superseded_ids.clone(),
        });
    }

    /// Announces that the store recorded `agent`'s spawned or removed event
    /// (`change`: agent_bus::AGENT_CHANGE_SPAWNED or AGENT_CHANGE_REMOVED),
    /// once it committed. Best-effort, like publish_status.
    pub(crate) fn publish_agent_change(&self, agent: &agent_store::Agent, change: &str) {
        self.publish_agent_change_reason(
            &agent.name,
            self.agent_namespace_for(agent),
            &agent.session_name,
            change,
            "",
        );
    }

    /// Like [`AgentService::publish_agent_change`], carrying an optional `reason`
    /// (e.g. `cleanup`, `failed_spawn`, `replaced`) for `AGENT_CHANGE_REMOVED`.
    pub(crate) fn publish_agent_change_reason(
        &self,
        name: &str,
        namespace: &str,
        session: &str,
        change: &str,
        reason: &str,
    ) {
        let Some(events) = &self.events else {
            return;
        };
        let _ = events.publish_agent_change(&AgentChangeEvent {
            host: self.cfg.host.clone(),
            agent: name.to_string(),
            change: change.to_string(),
            reason: reason.to_string(),
            namespace: namespace.to_string(),
            session: session.to_string(),
            at: bus_time(&Time::now()),
        });
    }

    /// Announces a resume or revive: the store closed the agent's run (its
    /// removed event, with reason `replaced`) and opened the next (its spawned
    /// event), in one transaction.
    pub(crate) fn publish_run_replaced(&self, agent: &agent_store::Agent) {
        self.publish_agent_change_reason(
            &agent.name,
            self.agent_namespace_for(agent),
            &agent.session_name,
            agent_bus::AGENT_CHANGE_REMOVED,
            agent_bus::AGENT_CHANGE_REASON_REPLACED,
        );
        self.publish_agent_change(agent, agent_bus::AGENT_CHANGE_SPAWNED);
    }

    /// Announces that `what` (agent_bus::CHANGED_FRICTION, ...) changed in
    /// this host's store. Best-effort, like publish_status.
    pub fn publish_changed(&self, what: &str) {
        self.publish_changed_id(what, "");
    }

    /// Announces that record `id` in `what` (agent_bus::CHANGED_TASKS, ...)
    /// changed in this host's store.
    /// Best-effort, like publish_status.
    pub fn publish_changed_id(&self, what: &str, id: &str) {
        let Some(events) = &self.events else {
            return;
        };
        let _ = events.publish_changed(&ChangedEvent {
            host: self.cfg.host.clone(),
            what: what.to_string(),
            id: id.to_string(),
            at: bus_time(&Time::now()),
        });
    }
}
