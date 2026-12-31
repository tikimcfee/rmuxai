//! Bus event ingestion and in-place row patching for [`Model`].

use agent_manage::{MessageLine, SessionState, Slice, host_slices};

use crate::agents;
use crate::follow::{BusLine, Ended, Follow, ItemKind, StatusEvent, is_valid_item_id};
use crate::messages::LiveIngest;

use super::{Effect, Model};

/// Outcome of patching `self.view` in place from a single [`StatusEvent`], used
/// to decide whether a follow-up host slice read is needed.
#[derive(Default)]
struct StatusPatchOutcome {
    reachable: bool,
    still_missing_session: bool,
    was_ended: bool,
    known: bool,
    session_updated: bool,
}

impl Model {
    /// A person started the bus stream (a refresh, the switch): it may restart once.
    pub fn bus_started(&mut self) {
        self.may_restart = true;
        self.following = Follow::On;
    }

    /// The bus stream ended. Whether to start it again now: only one that had connected,
    /// and only once until a stream proves itself with a real event. Otherwise the
    /// status line says why it stopped, and a person's refresh starts it again.
    pub fn bus_ended(&mut self, end: &Ended) -> bool {
        if !self.follow {
            self.following = Follow::Off;
            return false;
        }
        if end.connected && std::mem::take(&mut self.may_restart) {
            self.following = Follow::On;
            return true;
        }
        self.following = Follow::Ended(end.why.clone());
        false
    }

    /// A line from the bus. Routine and turn-boundary status lines update their row in place;
    /// `message` lines merge into [`Self::messages`]; lines saying a slice changed read only
    /// that slice of that host (if wanted); a new connection reads all wanted slices.
    pub fn on_bus(&mut self, line: &BusLine) -> Effect {
        self.on_bus_at(line, "", 0)
    }

    /// Consumes a typed [`crate::follow::KindedEvent`] directly (without
    /// re-parsing JSON). Events the manager model does not handle (`Focus`,
    /// `ClientFocus`) return [`Effect::None`] without mutating model state.
    pub fn on_event(&mut self, ev: &crate::follow::KindedEvent) -> Effect {
        self.on_event_at(ev, "", 0)
    }

    /// Like [`Self::on_event`], carrying the serving host's
    /// `(bus_instance, host_ver)` stamp from a `control.sock` `ControlEvent`
    /// envelope to gate store-backstop refreshes.
    pub fn on_event_at(
        &mut self,
        ev: &crate::follow::KindedEvent,
        bus_instance: &str,
        host_ver: u64,
    ) -> Effect {
        match BusLine::from_kinded(ev) {
            Some(line) => self.on_bus_at(&line, bus_instance, host_ver),
            None => Effect::None,
        }
    }

    /// Like [`Self::on_bus`], carrying the serving host's `(bus_instance, host_ver)`
    /// stamp when delivered over `control.sock`. Used to gate store-backstop
    /// (`changed(store)`) refreshes so snapshots already at or past `host_ver`
    /// skip redundant reads.
    pub fn on_bus_at(&mut self, line: &BusLine, bus_instance: &str, host_ver: u64) -> Effect {
        if !self.follow {
            return Effect::None;
        }
        // A line only a working subscription sends proves the stream: not connected or
        // waiting, nor any alive line (up ones come with connecting, and this host's own
        // down one comes as its bus goes, just before the stream closes).
        if !matches!(
            line,
            BusLine::Connected | BusLine::Waiting | BusLine::Alive { .. }
        ) {
            self.may_restart = true;
        }
        match line {
            BusLine::Waiting => {
                self.following = Follow::Waiting;
                Effect::None
            }
            BusLine::Connected => {
                self.following = Follow::On;
                self.refresh_wanted(true)
            }
            BusLine::Message(m) => self.handle_bus_message(m),
            BusLine::Status(e) => self.handle_bus_status(e),
            BusLine::Session { agent: Some(_), .. } => {
                // An agent's own status line handles its updates (including SessionStart / Stop).
                Effect::None
            }
            BusLine::Session {
                host,
                agent: None,
                session_id,
                event,
                status,
                ..
            } => self.handle_bus_session(host, session_id, event, status),
            BusLine::Alive { host, up: false } => self.handle_bus_alive_down(host),
            BusLine::Alive { host, up: true } => self.handle_bus_alive_up(host),
            BusLine::Agent {
                host,
                agent,
                change,
                ..
            } => self.handle_bus_agent(host, agent, change),
            BusLine::Changed { host, what, id } => {
                self.handle_bus_changed(host, what, id, bus_instance, host_ver)
            }
        }
    }

    fn handle_bus_message(&mut self, m: &MessageLine) -> Effect {
        if !self.allows_host(m.host()) {
            return Effect::None;
        }
        let delta: i64 = match self.messages.ingest_live(m.clone()) {
            LiveIngest::Ignored => 0,
            LiveIngest::Applied { prev_state } => match m.state.as_str() {
                "held" if prev_state.is_none() => 1,
                "delivered" | "unsent" if matches!(prev_state.as_deref(), None | Some("held")) => {
                    -1
                }
                _ => 0,
            },
        };
        if delta != 0 {
            let host_name = m.host();
            let agent_name = m.to.rsplit_once('@').map_or(m.to.as_str(), |(n, _)| n);
            if !host_name.is_empty()
                && !agent_name.is_empty()
                && let Some(h) = self.view.hosts.iter_mut().find(|h| h.host == host_name)
                && let Some(a) = h.agents.iter_mut().find(|a| a.live && a.name == agent_name)
            {
                a.held = (a.held + delta).max(0);
                self.agent_lines = agents::lines(&self.view, &self.agent_order);
            }
        }
        Effect::None
    }

    fn apply_status_patch(&mut self, e: &StatusEvent) -> StatusPatchOutcome {
        let mut out = StatusPatchOutcome::default();
        if let Some(host) = self.view.hosts.iter_mut().find(|h| h.host == e.host) {
            out.reachable = host.reachable;
            let mut sid = e.session_id.clone();
            if let Some(a) = host.agents.iter_mut().find(|a| a.live && a.name == e.agent) {
                out.was_ended = a.status == "ended";
                a.status = e.status.clone();
                a.end_reason = e.end_reason.clone();
                a.event = e.event.clone();
                a.detail = e.detail.clone();
                a.tool = e.tool.clone();
                if e.status != "waiting" {
                    a.tool_input.clear();
                }
                a.since = e.at.clone();
                a.status_at = e.at.clone();
                // Status events never change `live`; only `agent removed` clears it.
                let mut transcript_changed = false;
                if !e.session_id.is_empty() && a.session_id != e.session_id {
                    a.session_id = e.session_id.clone();
                    transcript_changed = true;
                    if e.transcript.is_empty() {
                        a.transcript.clear();
                    }
                }
                if !e.transcript.is_empty() && a.transcript != e.transcript {
                    a.transcript = e.transcript.clone();
                    transcript_changed = true;
                }
                if transcript_changed {
                    a.transcript_size = 0;
                    a.transcript_mtime.clear();
                }
                if a.harness.is_empty() && matches!(a.backend.as_str(), "claude" | "agy" | "kimi") {
                    a.harness = a.backend.clone();
                }
                out.still_missing_session = a.session_id.is_empty();
                if sid.is_empty() {
                    sid = a.session_id.clone();
                }
                out.known = true;
            }
            if !e.status.is_empty() {
                let s_opt = if !sid.is_empty() {
                    host.sessions.iter_mut().find(|s| s.session_id == sid)
                } else {
                    host.sessions
                        .iter_mut()
                        .find(|s| s.agent == e.agent && s.status != "ended")
                };
                if let Some(s) = s_opt {
                    s.status = e.status.clone();
                    s.end_reason = e.end_reason.clone();
                    if e.status != "ended" {
                        s.state = SessionState::Running;
                    }
                    out.session_updated = true;
                }
            }
        }
        out
    }

    fn handle_bus_status(&mut self, e: &StatusEvent) -> Effect {
        if !self.allows_host(&e.host) {
            return Effect::None;
        }
        let agents_wanted = self.wanted_slices.contains(&Slice::Agents);
        let patch = self.apply_status_patch(e);
        if patch.known {
            self.agent_lines = agents::lines(&self.view, &self.agent_order);
        }
        if patch.session_updated {
            self.refilter();
        }
        // Turn/session boundaries (Stop, SessionStart) refresh wanted host slices on
        // that host so token counts, held counts, and new session metadata stay fresh.
        // Usage too, in the same read: `changed` usage makes it timely where llm-exp's
        // widget announces its rewrites, and this keeps it from freezing on a host
        // whose widget (or agent) doesn't.
        if matches!(e.event.as_str(), "Stop" | "SessionStart") {
            if self.wanted_slices.iter().any(|s| {
                matches!(
                    s,
                    Slice::Agents | Slice::Sessions | Slice::Data | Slice::Usage
                )
            }) {
                let wanted: Vec<Slice> = host_slices(&self.wanted_slices_vec())
                    .into_iter()
                    .filter(|s| !s.is_opt_in())
                    .collect();
                return self.read_host(&e.host, &wanted);
            }
            return Effect::None;
        }
        if !agents_wanted {
            // Sessions (or other non-agent slices) wanted without Agents: never
            // force a heavy slice read on tool-level / UserPromptSubmit / waiting hooks.
            if patch.reachable && (e.in_place() || e.status == "waiting") {
                return Effect::None;
            }
            return self.read_host(&e.host, &[Slice::Sessions]);
        }
        if patch.known && patch.reachable && !patch.still_missing_session && !patch.was_ended {
            if e.in_place() {
                Effect::None
            } else if e.status == "waiting" || e.event == "PermissionRequest" {
                // Read only the agents slice for redacted tool_input via OP_MANAGE.
                self.read_host(&e.host, &[Slice::Agents])
            } else {
                self.read_host(&e.host, &[Slice::Agents, Slice::Sessions])
            }
        } else {
            self.read_host(&e.host, &[Slice::Agents, Slice::Sessions])
        }
    }

    fn handle_bus_session(
        &mut self,
        host: &str,
        session_id: &str,
        event: &str,
        status: &str,
    ) -> Effect {
        if !self.allows_host(host) || !self.wanted_slices.contains(&Slice::Sessions) {
            return Effect::None;
        }
        if !session_id.is_empty()
            && status != "ended"
            && status != "waiting"
            && matches!(event, "UserPromptSubmit" | "Notification")
            && let Some(h) = self
                .view
                .hosts
                .iter_mut()
                .find(|h| h.host == host && h.reachable)
            && let Some(s) = h
                .sessions
                .iter_mut()
                .find(|s| s.session_id == session_id && s.status != "ended")
        {
            if !status.is_empty() {
                s.status = status.to_string();
                s.end_reason.clear();
                s.state = SessionState::Running;
            }
            self.refilter();
            return Effect::None;
        }
        self.read_host(host, &[Slice::Sessions])
    }

    fn handle_bus_alive_down(&mut self, host: &str) -> Effect {
        if !self.allows_host(host) {
            if self.is_tasks_host(host) {
                self.reads.fleet_host_down.insert(host.to_string());
            }
            return Effect::None;
        }
        // Outranks any read already running: its answer predates the drop.
        let seq = self.reads.next();
        self.reads.mark_slices_shown(host, &Slice::HOST_ALL, seq);
        self.reads.mark_slices_shown(host, &[Slice::Roster], seq);
        self.reads.stale.remove(host);
        self.reads.stale_departed.remove(host);
        self.reads.came_up.remove(host);
        self.reads.slice_vers.retain(|(h, _), _| h != host);
        self.reads.pending_slice_vers.retain(|(h, _), _| h != host);
        if let Some(h) = self.view.hosts.iter_mut().find(|h| h.host == host) {
            h.reachable = false;
            h.error = "its link dropped".to_string();
            self.reindex();
        }
        Effect::None
    }

    fn handle_bus_alive_up(&mut self, host: &str) -> Effect {
        let allowed = self.allows_host(host);
        self.reads.failed.remove(host);
        if self.reads.full.is_some() {
            if allowed
                || self.is_tasks_host(host)
                || !self.view.tasks_error.is_empty()
                || self.view.tasks_host.is_empty()
            {
                self.reads.came_up.insert(host.to_string());
            }
            return Effect::None;
        }
        let was_fleet_down = self.reads.fleet_host_down.remove(host);
        let shown_live = if allowed {
            self.view
                .hosts
                .iter()
                .any(|h| h.host == host && h.reachable)
        } else {
            !was_fleet_down
        };
        // Connecting names every live host; one already shown live missed nothing
        // unless a fleet slice is errored or has no known store host.
        let host_eff = if !allowed || shown_live {
            Effect::None
        } else {
            let wanted = host_slices(&self.wanted_slices_vec());
            self.read_host_opts(host, &wanted, true)
        };
        let fleet_eff = if self.needs_fleet_refresh_on_up(host, shown_live) {
            let eff = self.refresh_slices_wanted(&[Slice::Tasks], true);
            if let Effect::Refresh { slices, .. } = &eff {
                self.reads
                    .items_stale
                    .retain(|(kind, _)| !slices.contains(&kind.slice()));
            }
            eff
        } else {
            Effect::None
        };
        Effect::combine(host_eff, fleet_eff)
    }

    fn handle_bus_agent(&mut self, host: &str, agent: &str, change: &str) -> Effect {
        if !self.allows_host(host) {
            return Effect::None;
        }
        if change == "removed"
            && let Some(h) = self.view.hosts.iter_mut().find(|h| h.host == host)
            && let Some(a) = h.agents.iter_mut().find(|a| a.live && a.name == agent)
        {
            a.live = false;
            a.attached = Some(false);
            a.resumable = false;
            self.agent_lines = agents::lines(&self.view, &self.agent_order);
            if self
                .selected_agent
                .as_ref()
                .is_some_and(|k| k.host == host && k.name == agent)
            {
                self.selected_agent = None;
            }
        }
        self.read_host_opts(host, &[Slice::Agents, Slice::Sessions], change == "removed")
    }

    fn handle_bus_changed(
        &mut self,
        host: &str,
        what: &str,
        id: &str,
        bus_instance: &str,
        host_ver: u64,
    ) -> Effect {
        match what {
            "agents" | "state" => {
                self.read_host_versioned(host, &[Slice::Agents], bus_instance, host_ver)
            }
            "sessions" => {
                self.read_host_versioned(host, &[Slice::Sessions], bus_instance, host_ver)
            }
            "friction" => {
                self.read_host_versioned(host, &[Slice::Friction], bus_instance, host_ver)
            }
            "practice" => self.read_host_versioned(host, &[Slice::Agents], bus_instance, host_ver),
            "roster" => self.read_host_versioned(host, &[Slice::Roster], bus_instance, host_ver),
            "history" => self.read_host(host, &[Slice::History]),
            // llm-exp's usage widget rewrote that host's snapshot (`agent bus announce
            // usage`): read its usage slice alone, never the fleet.
            "usage" => self.read_host(host, &[Slice::Usage]),
            "tasks" => {
                if !self.has_view {
                    return Effect::None;
                }
                if !id.is_empty() && !is_valid_item_id(ItemKind::Task, id.trim()) {
                    return Effect::None;
                }
                let of_store = self.is_tasks_host(host) || self.view.tasks_host.is_empty();
                let tasks_eff = if !of_store || !self.wanted_slices.contains(&Slice::Tasks) {
                    Effect::None
                } else if id.is_empty() {
                    self.refresh_fleet_slices_versioned(
                        host,
                        &[Slice::Tasks],
                        bus_instance,
                        host_ver,
                    )
                } else {
                    self.read_item(ItemKind::Task, id)
                };
                // Friction reports live in the task store and emit Changed("tasks") only;
                // refresh the compat host Slice::Friction too whenever wanted.
                let friction_eff =
                    self.read_host_versioned(host, &[Slice::Friction], bus_instance, host_ver);
                Effect::combine(tasks_eff, friction_eff)
            }
            "" => {
                let wanted = host_slices(&self.wanted_slices_vec());
                self.read_host(host, &wanted)
            }
            "store" => {
                // Fallback when per-slice attribution was unavailable (pre-v2
                // store, DB replacement without a slice diff, or first
                // `read_seq` error in a streak): refresh every wanted host
                // slice (gated per slice on `host_ver`) plus wanted fleet
                // slices when `host` is the task-store host.
                let wanted = host_slices(&self.wanted_slices_vec());
                let host_eff = self.read_host_versioned(host, &wanted, bus_instance, host_ver);
                let fleet_eff = if self.is_tasks_host(host) || self.view.tasks_host.is_empty() {
                    self.refresh_fleet_slices_versioned(
                        host,
                        &[Slice::Tasks],
                        bus_instance,
                        host_ver,
                    )
                } else {
                    Effect::None
                };
                Effect::combine(host_eff, fleet_eff)
            }
            // Roster and unknown future kinds have no slice here yet.
            _ => Effect::None,
        }
    }
}
