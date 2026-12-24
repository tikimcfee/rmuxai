//! Page-level selections, filtering, sorting, actions, and job lifecycle for [`Model`].

use std::collections::BTreeSet;

use agent_manage::{AgentRow, Slice, TaskDetail};

use crate::agents::{self, AgentKey, AgentLine};
use crate::commands::{self, Offer, Output};
use crate::follow::ItemKind;
use crate::friction::{self, FrictionKey, FrictionLine};
use crate::history::{self, HistoryLine};
use crate::sessions::{self, SessionKey, SessionLine};
use crate::sort::Orders;
use crate::tasks::{self, TaskLine};

use super::{Dialog, Effect, Job, Model, Purpose, SortList};

impl Model {
    /// Derives every list from the view, dropping selections of rows that went.
    pub(super) fn reindex(&mut self) {
        self.agent_lines = agents::lines(&self.view, &self.agent_order);
        self.friction_lines = friction::lines(&self.view, &self.friction_order);
        // Selections name rows that may have gone.
        let keys: BTreeSet<SessionKey> = self
            .view
            .hosts
            .iter()
            .flat_map(|h| {
                h.sessions.iter().map(|s| SessionKey {
                    host: h.host.clone(),
                    key: s.key(),
                })
            })
            .collect();
        self.selected_sessions.retain(|k| keys.contains(k));
        if self
            .focused_session
            .as_ref()
            .is_some_and(|k| !keys.contains(k))
        {
            self.focused_session = None;
        }
        if let Some(k) = &self.selected_agent
            && agents::find(&self.view, k).is_none()
        {
            self.selected_agent = None;
        }
        if let Some(k) = &self.selected_friction
            && friction::find(&self.view, k).is_none()
        {
            self.selected_friction = None;
        }
        if let Some(k) = &self.selected_history
            && history::find(&self.view, k).is_none()
        {
            self.selected_history = None;
        }
        self.task_detail_errors
            .retain(|id, _| self.view.tasks.iter().any(|t| t.id == *id));
        if let Some(id) = &self.selected_task
            && tasks::find(&self.view, id).is_none()
        {
            self.selected_task = None;
            self.task_block_reason.clear();
        }
        // A filter naming a host or harness that's gone shows nothing; keep it anyway,
        // so a host that's briefly unreachable comes back filtered as it was.
        self.refilter();
    }

    pub fn refilter(&mut self) {
        self.session_lines = sessions::lines(&self.view, &self.filter, &self.session_order);
        self.totals = sessions::totals(&self.view, &self.session_lines);
        self.rehistory();
        self.retasks();
    }

    fn rehistory(&mut self) {
        self.history_lines = history::lines(
            &self.view,
            &self.history_text,
            self.history_failed_only,
            &self.history_order,
        );
    }

    fn retasks(&mut self) {
        self.task_lines = tasks::lines(&self.view, &self.task_filter, &self.task_order);
    }

    // --- sorting ---------------------------------------------------------------------

    /// A list's order, by column index (the header's left to right).
    pub fn order(&self, list: SortList) -> &dyn Orders {
        match list {
            SortList::Agents => &self.agent_order,
            SortList::Tasks => &self.task_order,
            SortList::Sessions => &self.session_order,
            SortList::Friction => &self.friction_order,
            SortList::History => &self.history_order,
        }
    }

    fn order_mut(&mut self, list: SortList) -> &mut dyn Orders {
        match list {
            SortList::Agents => &mut self.agent_order,
            SortList::Tasks => &mut self.task_order,
            SortList::Sessions => &mut self.session_order,
            SortList::Friction => &mut self.friction_order,
            SortList::History => &mut self.history_order,
        }
    }

    /// Header `column` of `list` was clicked; `add` (the "add columns" switch, or a
    /// modifier) adds it as the next key instead of sorting by it alone.
    pub fn sort_click(&mut self, list: SortList, column: usize, add: bool) {
        self.order_mut(list).click(column, add);
        self.resort(list);
    }

    /// Takes key `i` out of `list`'s order.
    pub fn sort_remove(&mut self, list: SortList, i: usize) {
        self.order_mut(list).remove_at(i);
        self.resort(list);
    }

    /// Back to `list`'s default order.
    pub fn sort_reset(&mut self, list: SortList) {
        self.order_mut(list).reset();
        self.resort(list);
    }

    /// Orders `list`'s lines again; only when the view or its order changes.
    fn resort(&mut self, list: SortList) {
        match list {
            SortList::Agents => self.agent_lines = agents::lines(&self.view, &self.agent_order),
            SortList::Tasks => self.retasks(),
            SortList::Sessions => {
                self.session_lines = sessions::lines(&self.view, &self.filter, &self.session_order)
            }
            SortList::Friction => {
                self.friction_lines = friction::lines(&self.view, &self.friction_order)
            }
            SortList::History => self.rehistory(),
        }
    }

    /// The host names, for the host filter.
    pub fn host_names(&self) -> Vec<String> {
        self.view.hosts.iter().map(|h| h.host.clone()).collect()
    }

    // --- agents ----------------------------------------------------------------------

    /// Recorded (live) agents on `host` (`live == true`).
    pub fn live_agents(&self, host: &str) -> Vec<&AgentRow> {
        self.view
            .hosts
            .iter()
            .find(|h| h.host == host)
            .map(|h| h.live_agents().collect())
            .unwrap_or_default()
    }

    /// Departed (cleaned up) agents on `host` (`live == false`).
    pub fn departed_agents(&self, host: &str) -> Vec<&AgentRow> {
        self.view
            .hosts
            .iter()
            .find(|h| h.host == host)
            .map(|h| h.departed_agents().collect())
            .unwrap_or_default()
    }

    /// Finds a departed agent (`live == false`) on `host` when no live agent of that name exists.
    pub fn find_departed_agent(&self, host: &str, name: &str) -> Option<&AgentRow> {
        let key = AgentKey {
            host: host.to_string(),
            name: name.to_string(),
        };
        let (hi, ai) = agents::find_departed(&self.view, &key)?;
        self.view.hosts.get(hi).and_then(|h| h.agents.get(ai))
    }

    /// Number of running agents across all hosts. Departed rows (`live == false`) never count.
    pub fn running_agents_count(&self) -> usize {
        self.view
            .hosts
            .iter()
            .flat_map(|h| h.agents.iter())
            .filter(|a| a.is_running())
            .count()
    }

    /// The selected agent's (host, index).
    pub fn agent(&self) -> Option<(usize, usize)> {
        agents::find(&self.view, self.selected_agent.as_ref()?)
    }

    /// Selects the agent on line `i` and reads its logs.
    pub fn select_agent_line(&mut self, i: usize) -> Effect {
        let Some(AgentLine::Agent { host, agent, .. }) = self.agent_lines.get(i).cloned() else {
            return Effect::None;
        };
        let key = AgentKey {
            host: self.view.hosts[host].host.clone(),
            name: self.view.hosts[host].agents[agent].name.clone(),
        };
        self.selected_agent = Some(key.clone());
        if self.agent_logs.as_ref().is_some_and(|(k, _)| *k != key) {
            self.agent_logs = None;
        }
        match commands::agent_offers(&self.view, host, agent).logs {
            Offer::Ready(command) => Effect::Run(Job {
                purpose: Purpose::Logs(key),
                command,
            }),
            Offer::Off(why) => {
                self.agent_logs = Some((key, why));
                Effect::None
            }
        }
    }

    /// Reads the selected agent's logs when nothing has (a selection restored at start).
    pub fn load_selected_logs(&mut self) -> Effect {
        let Some(key) = self.selected_agent.clone() else {
            return Effect::None;
        };
        if self.agent_logs.as_ref().is_some_and(|(k, _)| *k == key) {
            return Effect::None;
        }
        let Some((h, a)) = self.agent() else {
            return Effect::None;
        };
        let line = self.agent_lines.iter().position(
            |l| matches!(l, AgentLine::Agent { host, agent, .. } if (*host, *agent) == (h, a)),
        );
        match line {
            Some(i) => self.select_agent_line(i),
            None => Effect::None,
        }
    }

    pub fn agent_offers(&self) -> Option<commands::AgentOffers> {
        let (h, a) = self.agent()?;
        Some(commands::agent_offers(&self.view, h, a))
    }

    pub fn resume(&mut self) -> Effect {
        let Some(o) = self.agent_offers() else {
            return Effect::None;
        };
        self.action(o.resume)
    }

    pub fn revive(&mut self) -> Effect {
        let Some(o) = self.agent_offers() else {
            return Effect::None;
        };
        self.action(o.revive)
    }

    pub fn cleanup(&mut self) -> Effect {
        if let Some((h, a)) = self.agent()
            && let Some(c) = commands::cleanup_confirm(&self.view, h, a)
        {
            self.dialog = Some(Dialog::Confirm(c));
        }
        Effect::None
    }

    // --- sessions --------------------------------------------------------------------

    pub fn set_filter_text(&mut self, text: &str) {
        self.filter.text = text.to_string();
        self.refilter();
    }

    /// Toggles line `i` in the selection and shows its detail.
    pub fn toggle_session_line(&mut self, i: usize) {
        let Some(l) = self.session_lines.get(i) else {
            return;
        };
        let key = l.key(&self.view);
        if !self.selected_sessions.remove(&key) {
            self.selected_sessions.insert(key.clone());
        }
        self.focused_session = Some(key);
    }

    pub fn is_selected(&self, l: &SessionLine) -> bool {
        self.selected_sessions.contains(&l.key(&self.view))
    }

    pub fn select_all_shown(&mut self) {
        for l in &self.session_lines {
            self.selected_sessions.insert(l.key(&self.view));
        }
    }

    pub fn clear_selection(&mut self) {
        self.selected_sessions.clear();
    }

    /// The selected sessions, shown or not, as lines.
    pub fn selected_lines(&self) -> Vec<SessionLine> {
        let mut out = Vec::new();
        for (hi, h) in self.view.hosts.iter().enumerate() {
            for (i, s) in h.sessions.iter().enumerate() {
                let k = SessionKey {
                    host: h.host.clone(),
                    key: s.key(),
                };
                if self.selected_sessions.contains(&k) {
                    out.push(SessionLine {
                        host: hi,
                        index: i,
                        depth: usize::from(!s.parent_session.is_empty()),
                        subagents: 0,
                    });
                }
            }
        }
        out
    }

    pub fn focused_line(&self) -> Option<SessionLine> {
        let k = self.focused_session.as_ref()?;
        let hi = self.view.hosts.iter().position(|h| h.host == k.host)?;
        let i = self.view.hosts[hi]
            .sessions
            .iter()
            .position(|s| s.key() == k.key)?;
        Some(SessionLine {
            host: hi,
            index: i,
            depth: 0,
            subagents: 0,
        })
    }

    pub fn untrack_selected(&mut self) -> Effect {
        let lines = self.selected_lines();
        let n = lines.len();
        match commands::untrack_confirm(
            &self.view,
            &lines,
            &format!("Stop tracking the {n} selected?"),
        ) {
            Ok(c) => self.dialog = Some(Dialog::Confirm(c)),
            Err(why) => self.last_action = Some(why),
        }
        Effect::None
    }

    /// How many "stop tracking all shown that aren't running" would take: this host's.
    pub fn not_running_count(&self) -> usize {
        commands::not_running(&self.view, &self.session_lines)
            .iter()
            .filter(|l| crate::is_local(&self.view, l.host))
            .count()
    }

    pub fn untrack_not_running(&mut self) -> Effect {
        let lines = commands::not_running(&self.view, &self.session_lines);
        let n = self.not_running_count();
        match commands::untrack_confirm(
            &self.view,
            &lines,
            &format!("Stop tracking all {n} shown that aren't running?"),
        ) {
            Ok(c) => self.dialog = Some(Dialog::Confirm(c)),
            Err(why) => self.last_action = Some(why),
        }
        Effect::None
    }

    pub fn track_selected(&mut self) -> Effect {
        let lines = self.selected_lines();
        self.action(commands::track(&self.view, &lines))
    }

    // --- tasks -----------------------------------------------------------------------

    pub fn set_task_filter_text(&mut self, text: &str) {
        self.task_filter.text = text.to_string();
        self.retasks();
    }

    pub fn set_task_show_closed(&mut self, on: bool) {
        self.task_filter.show_closed = on;
        self.retasks();
    }

    pub fn set_task_block_reason(&mut self, reason: &str) {
        self.task_block_reason = reason.to_string();
    }

    /// Selects the task on line `i` and requests its full detail (`agent task show --json`)
    /// if not cached yet. Clears any draft block reason when the selection changes.
    pub fn select_task_line(&mut self, i: usize) -> Effect {
        let Some(&TaskLine::Item { index }) = self.task_lines.get(i) else {
            return Effect::None;
        };
        let id = self.view.tasks[index].id.clone();
        if self.selected_task.as_deref() != Some(id.as_str()) {
            self.task_block_reason.clear();
        }
        self.selected_task = Some(id.clone());
        if self.task_details.contains_key(&id) {
            return Effect::None;
        }
        self.read_item(ItemKind::Task, &id)
    }

    /// The selected task's index in `View::tasks`.
    pub fn task(&self) -> Option<usize> {
        tasks::find(&self.view, self.selected_task.as_deref()?)
    }

    /// Cached full `TaskDetail` for the selected task, if loaded.
    pub fn task_detail(&self) -> Option<&TaskDetail> {
        self.task_details.get(self.selected_task.as_deref()?)
    }

    /// Last failed `agent task show` error for the selected task, if any.
    pub fn task_detail_error(&self) -> Option<&str> {
        self.task_detail_errors
            .get(self.selected_task.as_deref()?)
            .map(String::as_str)
    }

    pub fn task_offers(&self) -> Option<commands::TaskOffers> {
        Some(commands::task_offers(&self.view, self.task()?))
    }

    pub fn claim_task(&mut self, as_owner: &str) -> Effect {
        let Some(i) = self.task() else {
            return Effect::None;
        };
        self.action(commands::task_claim(&self.view, i, as_owner))
    }

    pub fn release_task(&mut self, note: &str) -> Effect {
        let Some(i) = self.task() else {
            return Effect::None;
        };
        self.action(commands::task_release(&self.view, i, note))
    }

    pub fn done_task_offer(&self, resolution: &str) -> Offer {
        match self.task() {
            Some(i) => commands::task_done(&self.view, i, resolution),
            None => Offer::Off("select a task".to_string()),
        }
    }

    pub fn done_task(&mut self, resolution: &str) -> Effect {
        let Some(i) = self.task() else {
            return Effect::None;
        };
        self.action(commands::task_done(&self.view, i, resolution))
    }

    pub fn update_task_state(&mut self, target: &str, resolution: &str, note: &str) -> Effect {
        let Some(i) = self.task() else {
            return Effect::None;
        };
        if target.trim() == "cancelled"
            && let Some(c) = commands::task_cancel_confirm(&self.view, i, resolution)
        {
            self.dialog = Some(Dialog::Confirm(c));
            return Effect::None;
        }
        self.action(commands::task_update_state(
            &self.view, i, target, resolution, note,
        ))
    }

    pub fn block_task_offer(&self, reason: &str) -> Offer {
        match self.task() {
            Some(i) => commands::task_block(&self.view, i, reason),
            None => Offer::Off("select a task".to_string()),
        }
    }

    pub fn block_task(&mut self, reason: &str) -> Effect {
        let Some(i) = self.task() else {
            return Effect::None;
        };
        self.action(commands::task_block(&self.view, i, reason))
    }

    // --- friction --------------------------------------------------------------------

    pub fn select_friction_line(&mut self, i: usize) {
        if let Some(FrictionLine::Entry { host, index }) = self.friction_lines.get(i) {
            self.selected_friction = Some(FrictionKey {
                host: self.view.hosts[*host].host.clone(),
                id: self.view.hosts[*host].friction[*index].id,
            });
        }
    }

    pub fn friction(&self) -> Option<(usize, usize)> {
        friction::find(&self.view, self.selected_friction.as_ref()?)
    }

    pub fn resolve_offer(&self, resolution: &str) -> Offer {
        match self.friction() {
            Some((h, i)) => commands::friction_resolve(&self.view, h, i, resolution),
            None => Offer::Off("select an entry".to_string()),
        }
    }

    pub fn resolve(&mut self, resolution: &str) -> Effect {
        let Some((h, i)) = self.friction() else {
            return Effect::None;
        };
        self.action(commands::friction_resolve(&self.view, h, i, resolution))
    }

    // --- history ---------------------------------------------------------------------

    pub fn set_history_text(&mut self, text: &str) {
        self.history_text = text.to_string();
        self.rehistory();
    }

    pub fn set_history_failed_only(&mut self, on: bool) {
        self.history_failed_only = on;
        self.set_history_text(&self.history_text.clone());
    }

    /// Shows a command's detail; clicking the shown one again hides it.
    pub fn select_history_line(&mut self, i: usize) {
        let Some(l) = self.history_lines.get(i) else {
            return;
        };
        let k = history::key(&self.view, l);
        if self.selected_history.as_ref() == Some(&k) {
            self.selected_history = None;
        } else {
            self.selected_history = Some(k);
        }
    }

    /// The command whose detail shows, if it is still in the view.
    pub fn history_line(&self) -> Option<HistoryLine> {
        history::find(&self.view, self.selected_history.as_ref()?)
    }

    // --- data ------------------------------------------------------------------------

    pub fn backup(&mut self) -> Effect {
        let offer = commands::backup(&self.view);
        self.action(offer)
    }

    /// Runs the dry run of a prune; its output becomes the confirmation.
    pub fn prune(&mut self) -> Effect {
        if let Offer::Off(why) = commands::backup(&self.view) {
            self.last_action = Some(why.replace("backup", "prune"));
            return Effect::None;
        }
        match crate::data::parse_days(&self.prune_days) {
            Ok(days) => self.start(Job {
                purpose: Purpose::PruneDryRun(days),
                command: commands::prune_dry_run(days),
            }),
            Err(why) => {
                self.last_action = Some(why);
                Effect::None
            }
        }
    }

    // --- running ---------------------------------------------------------------------

    fn action(&mut self, offer: Offer) -> Effect {
        match offer {
            Offer::Ready(command) => self.start(Job {
                purpose: Purpose::Action,
                command,
            }),
            Offer::Off(why) => {
                self.last_action = Some(why);
                Effect::None
            }
        }
    }

    fn start(&mut self, job: Job) -> Effect {
        if let Some(r) = &self.running {
            self.last_action = Some(format!("wait: {} is still running", r.line()));
            return Effect::None;
        }
        self.running = Some(job.command.clone());
        Effect::Run(job)
    }

    /// The person answered yes to the dialog's question.
    pub fn confirmed(&mut self) -> Effect {
        match self.dialog.take() {
            Some(Dialog::Confirm(c)) => self.action(Offer::Ready(c.command)),
            _ => Effect::None,
        }
    }

    pub fn dismiss(&mut self) {
        self.dialog = None;
    }

    /// A job finished. Logs fill the agent's detail; an action's output is shown and the
    /// view is read again; a prune's dry run becomes its confirmation.
    pub fn finished(&mut self, job: Job, out: Output) -> Effect {
        match job.purpose {
            Purpose::Logs(key) => {
                self.agent_logs = Some((key, out.text()));
                Effect::None
            }
            Purpose::Action => {
                self.running = None;
                self.last_action = Some(out.summary());
                let ran = out.error.is_empty();
                self.dialog = Some(Dialog::Result(out));
                if ran {
                    let slices = self.wanted_slices_vec();
                    Effect::Refresh {
                        slices: if slices.is_empty() {
                            Slice::ALL.to_vec()
                        } else {
                            slices
                        },
                        fresh: true,
                    }
                } else {
                    Effect::None
                }
            }
            Purpose::PruneDryRun(days) => {
                self.running = None;
                self.last_action = Some(out.summary());
                if out.ok() {
                    self.dialog = Some(Dialog::Confirm(commands::prune_confirm(
                        &self.view,
                        days,
                        &out.stdout,
                    )));
                } else {
                    self.dialog = Some(Dialog::Result(out));
                }
                Effect::None
            }
        }
    }
}
