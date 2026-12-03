//! [`Model`]: the manager's whole state, and what each thing a person does leads to.
//!
//! A UI draws from the model's fields and derived lines, calls a method when the person
//! does something, and carries out the [`Effect`] it returns: run a [`Job`] off the UI
//! thread (handing its [`Output`] back to [`Model::finished`]), or refresh the view.

use std::collections::BTreeSet;

use agent_manage::View;
use chrono::{DateTime, Local, Utc};

use crate::agents::{self, AgentKey, AgentLine};
use crate::commands::{self, Command, Confirm, Offer};
use crate::follow::{BusLine, Follow, HostRead, Reads};
use crate::friction::{self, FrictionKey, FrictionLine};
use crate::history::{self, HistoryKey, HistoryLine};
use crate::layout::Layout;
use crate::runner::Output;
use crate::sessions::{self, Filter, SessionKey, SessionLine, Totals};
use crate::sort::Orders;

/// A list a person can sort by its columns.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SortList {
    Agents,
    Sessions,
    Friction,
    History,
}

impl SortList {
    pub const ALL: [SortList; 4] = [
        SortList::Agents,
        SortList::Sessions,
        SortList::Friction,
        SortList::History,
    ];
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Page {
    #[default]
    Agents,
    Sessions,
    Friction,
    History,
    Data,
    Usage,
}

impl Page {
    pub const ALL: [Page; 6] = [
        Page::Agents,
        Page::Sessions,
        Page::Friction,
        Page::History,
        Page::Data,
        Page::Usage,
    ];
    pub fn label(&self) -> &'static str {
        match self {
            Page::Agents => "Agents",
            Page::Sessions => "Sessions",
            Page::Friction => "Friction",
            Page::History => "History",
            Page::Data => "Data",
            Page::Usage => "Usage",
        }
    }
}

/// Why a command runs, which decides what its output leads to.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Purpose {
    /// An action: its output is shown, then the view is read again.
    Action,
    /// An agent's recent logs, for its detail.
    Logs(AgentKey),
    /// The dry run before a prune: its output goes into the confirmation.
    PruneDryRun(u32),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Job {
    pub purpose: Purpose,
    pub command: Command,
}

/// What the UI does next.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Effect {
    None,
    Run(Job),
    Refresh,
    /// Read these hosts' views again (`agent manage view --host`), each on its own.
    ReadHosts(Vec<HostRead>),
}

/// What the dialog shows.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Dialog {
    /// A question before a destructive command.
    Confirm(Confirm),
    /// What an action printed and how it ended.
    Result(Output),
}

#[derive(Debug, Clone, Default)]
pub struct Model {
    pub view: View,
    /// When the view was last read (by this app's clock).
    pub read_at: Option<DateTime<Utc>>,
    /// Why the last read failed; the last good view stays.
    pub load_error: Option<String>,
    /// The person's switch: follow the bus, reading a host again when it changes.
    pub follow: bool,
    /// Whether the bus stream runs.
    pub following: Follow,
    /// Which reads run, and which answer each host shows.
    pub reads: Reads,
    /// A whole view has come in: until one has, a host's own read has nowhere to go.
    pub has_view: bool,
    /// Whether a bus stream that had connected may be started again on its own when it
    /// ends: once, then not until a stream delivers a real event or a person refreshes.
    /// A daemon that accepts and then drops each subscription can't make it spin.
    pub may_restart: bool,
    pub page: Page,
    /// The action running now; one at a time.
    pub running: Option<Command>,
    /// The last action's one-line result.
    pub last_action: Option<String>,
    pub dialog: Option<Dialog>,

    pub agent_order: agents::Order,
    pub agent_lines: Vec<AgentLine>,
    pub selected_agent: Option<AgentKey>,
    /// The selected agent's logs, once read.
    pub agent_logs: Option<(AgentKey, String)>,

    pub filter: Filter,
    pub session_order: sessions::Order,
    pub session_lines: Vec<SessionLine>,
    pub totals: Totals,
    pub selected_sessions: BTreeSet<SessionKey>,
    /// The session whose detail shows: the last one clicked.
    pub focused_session: Option<SessionKey>,

    pub friction_order: friction::Order,
    pub friction_lines: Vec<FrictionLine>,
    pub selected_friction: Option<FrictionKey>,

    pub history_text: String,
    pub history_failed_only: bool,
    pub history_order: history::Order,
    pub history_lines: Vec<HistoryLine>,
    /// The command whose detail shows.
    pub selected_history: Option<HistoryKey>,

    /// The prune field, in days.
    pub prune_days: String,

    /// What is folded away: the sidebar, detail panes, sections.
    pub layout: Layout,
}

impl Model {
    pub fn new() -> Model {
        Model {
            follow: true,
            prune_days: "30".to_string(),
            ..Model::default()
        }
    }

    // --- the view --------------------------------------------------------------------

    /// A whole view, as is (a fixture, a test): every host shows it.
    pub fn set_view(&mut self, view: View, now: DateTime<Utc>) {
        self.has_view = true;
        self.view = view;
        self.read_at = Some(now);
        self.load_error = None;
        self.reindex();
    }

    /// Starts reading the whole view unless that read already runs; its number, to hand
    /// back with its answer. Running host reads go on: their answers are kept only if
    /// newer than this one's.
    pub fn begin_refresh(&mut self) -> Option<u64> {
        if self.reads.full.is_some() {
            return None;
        }
        let seq = self.reads.next();
        self.reads.full = Some(seq);
        // A person's refresh, an action or a new connection: hosts that failed get a chance.
        self.reads.failed.clear();
        Some(seq)
    }

    /// The whole view read `seq` is in. A host a newer read (or a link drop) already
    /// answered keeps that answer. Hosts that changed meanwhile, came up unreachable, or
    /// are still counting tokens are read again, and a new connection meanwhile reads
    /// everything again.
    pub fn full_read_done(
        &mut self,
        seq: u64,
        read: Result<View, String>,
        now: DateTime<Utc>,
    ) -> Effect {
        if self.reads.full == Some(seq) {
            self.reads.full = None;
        }
        let view = match read {
            Ok(v) => v,
            Err(e) => {
                self.load_error = Some(e);
                // What waited on this read waits for the next whole one.
                self.reads.stale.clear();
                self.reads.came_up.clear();
                return self.full_again();
            }
        };
        let mut hosts = Vec::with_capacity(view.hosts.len());
        for mut hv in view.hosts {
            if self.reads.fresh(&hv.host, seq) {
                self.reads.shown.insert(hv.host.clone(), seq);
                if hv.reachable {
                    self.reads.failed.remove(&hv.host);
                }
                hosts.push(hv);
            } else if let Some(kept) = self.view.hosts.iter().find(|h| h.host == hv.host) {
                hosts.push(kept.clone());
            } else {
                // Something newer said this host's link dropped before it was ever shown:
                // show it, as that says.
                hv.reachable = false;
                hv.error = "its link dropped".to_string();
                hosts.push(hv);
            }
        }
        // A host this read didn't name but a newer answer did stays.
        for h in &self.view.hosts {
            if !hosts.iter().any(|k| k.host == h.host) && !self.reads.fresh(&h.host, seq) {
                hosts.push(h.clone());
            }
        }
        self.view = View {
            at: view.at,
            host: view.host,
            hosts,
        };
        self.has_view = true;
        self.read_at = Some(now);
        self.load_error = None;
        self.reindex();
        if let effect @ Effect::Refresh = self.full_again() {
            // The next whole read covers whatever waited on this one.
            self.reads.stale.clear();
            self.reads.came_up.clear();
            return effect;
        }
        let mut again = std::mem::take(&mut self.reads.stale);
        for h in std::mem::take(&mut self.reads.came_up) {
            if !self.view.hosts.iter().any(|v| v.host == h && v.reachable) {
                again.insert(h);
            }
        }
        for h in &self.view.hosts {
            if h.reachable
                && !self.reads.failed.contains(&h.host)
                && self.reads.counting(&h.host, h.usage_pending)
            {
                again.insert(h.host.clone());
            }
        }
        let mut start = Vec::new();
        for h in again {
            if self.reads.hosts.contains_key(&h) {
                // Its own read is running: read once more when that one's in.
                self.reads.stale.insert(h);
            } else {
                start.push(self.start_host_read(&h));
            }
        }
        if start.is_empty() {
            Effect::None
        } else {
            Effect::ReadHosts(start)
        }
    }

    fn full_again(&mut self) -> Effect {
        if std::mem::take(&mut self.reads.full_again) {
            Effect::Refresh
        } else {
            Effect::None
        }
    }

    /// A host's own read is in: its answer takes that host's place in the view, unless a
    /// newer answer about it was applied first. Before a whole view is in there is nothing
    /// to put it in (and no knowing which host is this one), so it waits for that.
    pub fn host_read_done(
        &mut self,
        read: &HostRead,
        answer: Result<View, String>,
        now: DateTime<Utc>,
    ) -> Effect {
        if self.reads.hosts.get(&read.host) == Some(&read.seq) {
            self.reads.hosts.remove(&read.host);
        }
        let host = read.host.as_str();
        if !self.has_view {
            return Effect::None;
        }
        match answer {
            Ok(view) => {
                let mut counting = false;
                let at = view.at;
                for hv in view.hosts.into_iter().filter(|h| h.host == host) {
                    if !self.reads.fresh(host, read.seq) {
                        continue;
                    }
                    self.reads.shown.insert(host.to_string(), read.seq);
                    self.reads.failed.remove(host);
                    counting = self.reads.counting(host, hv.usage_pending);
                    match self.view.hosts.iter_mut().find(|h| h.host == host) {
                        Some(slot) => *slot = hv,
                        None => self.view.hosts.push(hv),
                    }
                    // The Data page's "read … ago" and the status bar agree.
                    self.view.at = at.clone();
                    self.read_at = Some(now);
                    self.reindex();
                }
                if counting {
                    self.reads.stale.insert(host.to_string());
                }
                self.read_again(host)
            }
            Err(e) => {
                // This host's error, on this host: the rest of the view stands, and nothing
                // reads it again until its link comes up, the whole view is read, or a
                // person refreshes.
                if !self.reads.fresh(host, read.seq) {
                    // Something newer already answered: this failure says nothing now.
                    return self.read_again(host);
                }
                self.reads.shown.insert(host.to_string(), read.seq);
                if let Some(h) = self.view.hosts.iter_mut().find(|h| h.host == host) {
                    h.reachable = false;
                    h.error = e;
                    self.reindex();
                }
                self.reads.failed.insert(host.to_string());
                self.reads.stale.remove(host);
                Effect::None
            }
        }
    }

    fn read_again(&mut self, host: &str) -> Effect {
        if self.reads.stale.remove(host) {
            self.read_host(host)
        } else {
            Effect::None
        }
    }

    fn start_host_read(&mut self, host: &str) -> HostRead {
        let seq = self.reads.next();
        self.reads.hosts.insert(host.to_string(), seq);
        HostRead {
            host: host.to_string(),
            seq,
        }
    }

    /// Reads `host` now, or once the read already covering it is in; not a host whose own
    /// read failed.
    fn read_host(&mut self, host: &str) -> Effect {
        // Before any whole view (the first read failed) a host's answer has nowhere to go:
        // a person's refresh reads everything.
        if !self.has_view || self.reads.failed.contains(host) {
            return Effect::None;
        }
        if self.reads.full.is_some() || self.reads.hosts.contains_key(host) {
            self.reads.stale.insert(host.to_string());
            return Effect::None;
        }
        Effect::ReadHosts(vec![self.start_host_read(host)])
    }

    /// A person started the bus stream (a refresh, the switch): it may restart once.
    pub fn bus_started(&mut self) {
        self.may_restart = true;
        self.following = Follow::On;
    }

    /// The bus stream ended. Whether to start it again now: only one that had connected,
    /// and only once until a stream proves itself with a real event. Otherwise the
    /// status line says why it stopped, and a person's refresh starts it again.
    pub fn bus_ended(&mut self, end: &crate::runner::Ended) -> bool {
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

    /// A line from the bus. A status line from within a turn updates its agent's row; a
    /// line that says a host's sessions, agents, link or records changed reads that host
    /// again; a new connection reads everything (what was published meanwhile is gone).
    pub fn on_bus(&mut self, line: &BusLine) -> Effect {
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
                if self.reads.full.is_some() {
                    self.reads.full_again = true;
                    Effect::None
                } else {
                    Effect::Refresh
                }
            }
            BusLine::Status(e) => {
                let host = self.view.hosts.iter_mut().find(|h| h.host == e.host);
                let reachable = host.as_ref().is_some_and(|h| h.reachable);
                let row = host.and_then(|h| h.agents.iter_mut().find(|a| a.name == e.agent));
                let mut first_session = false;
                let mut was_ended = false;
                let known = match row {
                    Some(a) => {
                        was_ended = a.status == "ended";
                        a.status = e.status.clone();
                        a.end_reason = e.end_reason.clone();
                        a.detail = e.detail.clone();
                        a.since = e.at.clone();
                        first_session = a.session_id.is_empty();
                        true
                    }
                    None => false,
                };
                if known {
                    self.agent_lines = agents::lines(&self.view, &self.agent_order);
                }
                if known && reachable && !first_session && !was_ended && e.in_place() {
                    Effect::None
                } else {
                    self.read_host(&e.host)
                }
            }
            // An agent's own status line follows; that one decides.
            BusLine::Session { agent: Some(_), .. } => Effect::None,
            BusLine::Session {
                host, agent: None, ..
            } => self.read_host(host),
            BusLine::Alive { host, up: false } => {
                // Outranks any read already running: its answer predates the drop.
                let seq = self.reads.next();
                self.reads.shown.insert(host.clone(), seq);
                self.reads.stale.remove(host);
                self.reads.came_up.remove(host);
                if let Some(h) = self.view.hosts.iter_mut().find(|h| &h.host == host) {
                    h.reachable = false;
                    h.error = "its link dropped".to_string();
                    self.reindex();
                }
                Effect::None
            }
            BusLine::Alive { host, up: true } => {
                self.reads.failed.remove(host);
                if self.reads.full.is_some() {
                    self.reads.came_up.insert(host.clone());
                    return Effect::None;
                }
                // Connecting names every live host; one already shown live missed nothing.
                if self
                    .view
                    .hosts
                    .iter()
                    .any(|h| &h.host == host && h.reachable)
                {
                    Effect::None
                } else {
                    self.read_host(host)
                }
            }
            BusLine::Agent { host, .. } | BusLine::Changed { host } => self.read_host(host),
        }
    }

    /// Derives every list from the view, dropping selections of rows that went.
    fn reindex(&mut self) {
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
        // A filter naming a host or harness that's gone shows nothing; keep it anyway,
        // so a host that's briefly unreachable comes back filtered as it was.
        self.refilter();
    }

    pub fn refilter(&mut self) {
        self.session_lines = sessions::lines(&self.view, &self.filter, &self.session_order);
        self.totals = sessions::totals(&self.view, &self.session_lines);
        self.rehistory();
    }

    fn rehistory(&mut self) {
        self.history_lines = history::lines(
            &self.view,
            &self.history_text,
            self.history_failed_only,
            &self.history_order,
        );
    }

    // --- sorting ---------------------------------------------------------------------

    /// A list's order, by column index (the header's left to right).
    pub fn order(&self, list: SortList) -> &dyn Orders {
        match list {
            SortList::Agents => &self.agent_order,
            SortList::Sessions => &self.session_order,
            SortList::Friction => &self.friction_order,
            SortList::History => &self.history_order,
        }
    }

    fn order_mut(&mut self, list: SortList) -> &mut dyn Orders {
        match list {
            SortList::Agents => &mut self.agent_order,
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

    pub fn resolve_offer(&self, note: &str) -> Offer {
        match self.friction() {
            Some((h, i)) => commands::friction_resolve(&self.view, h, i, note),
            None => Offer::Off("select an entry".to_string()),
        }
    }

    pub fn resolve(&mut self, note: &str) -> Effect {
        let Some((h, i)) = self.friction() else {
            return Effect::None;
        };
        match commands::friction_resolve(&self.view, h, i, note) {
            Offer::Ready(c) => match commands::friction_confirm(&self.view, h, i, c.clone()) {
                Some(q) => {
                    self.dialog = Some(Dialog::Confirm(q));
                    Effect::None
                }
                None => self.action(Offer::Ready(c)),
            },
            off => self.action(off),
        }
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
                if ran { Effect::Refresh } else { Effect::None }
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

    // --- the status line -------------------------------------------------------------

    /// What the status bar says. It names when the view was read, not how long ago: an
    /// age would need a clock ticking to stay true, and the manager runs none.
    pub fn status_line(&self) -> String {
        let mut parts = Vec::new();
        match self.read_at {
            Some(t) => parts.push(format!(
                "read {}",
                t.with_timezone(&Local).format("%H:%M:%S")
            )),
            None if self.load_error.is_none() => parts.push("reading…".to_string()),
            None => {}
        }
        if self.reads.busy() && self.read_at.is_some() {
            parts.push("refreshing…".to_string());
        }
        match &self.following {
            _ if !self.follow => parts.push("not following the bus".to_string()),
            Follow::On | Follow::Off => {}
            Follow::Waiting => parts.push("waiting for the bus".to_string()),
            Follow::Ended(why) => parts.push(format!(
                "stopped following the bus ({}); refresh to follow again",
                crate::clip(why, 120)
            )),
        }
        if let Some(e) = &self.load_error {
            parts.push(format!("read failed: {}", crate::clip(e, 160)));
        }
        let down: Vec<&str> = self
            .view
            .hosts
            .iter()
            .filter(|h| !h.reachable)
            .map(|h| h.host.as_str())
            .collect();
        if !down.is_empty() {
            parts.push(format!("unreachable: {}", down.join(", ")));
        }
        let pending: Vec<String> = self
            .view
            .hosts
            .iter()
            .filter(|h| h.usage_pending > 0)
            .map(|h| format!("{} on {}", h.usage_pending, h.host))
            .collect();
        if !pending.is_empty() {
            parts.push(format!("tokens not counted yet: {}", pending.join(", ")));
        }
        if let Some(r) = &self.running {
            parts.push(format!("running {}", r.line()));
        } else if let Some(a) = &self.last_action {
            parts.push(format!("last: {}", crate::clip(a, 120)));
        }
        parts.join(" · ")
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::fixture;
    use agent_manage::{HostView, SessionState};

    fn model() -> Model {
        let mut m = Model::new();
        m.set_view(
            fixture::view(fixture::default_now()),
            fixture::default_now(),
        );
        m
    }

    fn status(host: &str, agent: &str, event: &str) -> BusLine {
        BusLine::Status(crate::follow::StatusEvent {
            host: host.into(),
            agent: agent.into(),
            status: "processing".into(),
            event: event.into(),
            detail: "Bash: ls".into(),
            at: "2026-12-03T15:00:00-06:00".into(),
            ..Default::default()
        })
    }

    fn now() -> DateTime<Utc> {
        fixture::default_now()
    }

    /// A model whose whole view came in through a read, as the app gets it.
    fn following() -> Model {
        let mut m = Model::new();
        let seq = m.begin_refresh().expect("a read");
        assert_eq!(m.full_read_done(seq, Ok(quiet_view()), now()), Effect::None);
        m
    }

    /// The fixture with every host's tokens counted, so no read follows on its own.
    fn quiet_view() -> View {
        let mut v = fixture::view(now());
        for h in &mut v.hosts {
            h.usage_pending = 0;
        }
        v
    }

    fn host_view(host: &str) -> View {
        let mut v = quiet_view();
        v.hosts.retain(|h| h.host == host);
        v
    }

    fn one_read(e: Effect) -> HostRead {
        match e {
            Effect::ReadHosts(mut r) if r.len() == 1 => r.remove(0),
            other => panic!("expected one host read, got {other:?}"),
        }
    }

    fn read_hosts(e: &Effect) -> Vec<String> {
        match e {
            Effect::ReadHosts(r) => r.iter().map(|r| r.host.clone()).collect(),
            _ => Vec::new(),
        }
    }

    fn first_agent(m: &Model) -> (String, String) {
        let h = m
            .view
            .hosts
            .iter()
            .find(|h| h.reachable && !h.agents.is_empty())
            .unwrap();
        (h.host.clone(), h.agents[0].name.clone())
    }

    fn agent_row<'a>(m: &'a Model, host: &str, agent: &str) -> &'a crate::AgentRow {
        let h = m.view.hosts.iter().find(|h| h.host == host).unwrap();
        h.agents.iter().find(|a| a.name == agent).unwrap()
    }

    #[test]
    fn an_in_turn_status_line_updates_its_row_and_reads_nothing() {
        let mut m = following();
        let (host, agent) = first_agent(&m);
        {
            let h = m.view.hosts.iter_mut().find(|h| h.host == host).unwrap();
            let a = h.agents.iter_mut().find(|a| a.name == agent).unwrap();
            a.session_id = "s1".into();
            a.end_reason = "quit".into();
        }
        let line = status(&host, &agent, "PreToolUse");
        assert_eq!(m.on_bus(&line), Effect::None);
        let a = agent_row(&m, &host, &agent);
        assert_eq!(
            (a.status.as_str(), a.detail.as_str()),
            ("processing", "Bash: ls")
        );
        assert_eq!(
            a.end_reason, "",
            "an agent back at work is no longer ended (quit)"
        );
        assert_eq!(a.since, "2026-12-03T15:00:00-06:00");
        assert!(!m.reads.busy());
    }

    #[test]
    fn a_turn_ending_or_an_unknown_agent_reads_that_host_once_more_at_most() {
        let mut m = following();
        let (host, agent) = first_agent(&m);
        let first = one_read(m.on_bus(&status(&host, &agent, "Stop")));
        // More changes while it runs wait for it, then one more read covers them all.
        assert_eq!(
            m.on_bus(&status(&host, "newcomer", "SessionStart")),
            Effect::None
        );
        assert_eq!(
            m.on_bus(&BusLine::Changed { host: host.clone() }),
            Effect::None
        );
        let second = one_read(m.host_read_done(&first, Ok(host_view(&host)), now()));
        assert!(second.seq > first.seq);
        assert_eq!(
            m.host_read_done(&second, Ok(host_view(&host)), now()),
            Effect::None
        );
        assert!(!m.reads.busy() && m.reads.stale.is_empty());
    }

    #[test]
    fn a_host_read_replaces_only_that_host() {
        let mut m = following();
        let (host, agent) = first_agent(&m);
        let others: Vec<HostView> = m
            .view
            .hosts
            .iter()
            .filter(|h| h.host != host)
            .cloned()
            .collect();
        let read = one_read(m.on_bus(&status(&host, &agent, "SessionEnd")));
        let mut v = host_view(&host);
        v.hosts[0].agents.clear();
        assert_eq!(m.host_read_done(&read, Ok(v), now()), Effect::None);
        let h = m.view.hosts.iter().find(|h| h.host == host).unwrap();
        assert!(h.agents.is_empty());
        let rest: Vec<HostView> = m
            .view
            .hosts
            .iter()
            .filter(|h| h.host != host)
            .cloned()
            .collect();
        assert_eq!(rest, others);
    }

    #[test]
    fn an_older_answer_never_overwrites_a_newer_one() {
        let mut m = following();
        let (host, agent) = first_agent(&m);
        let old = one_read(m.on_bus(&status(&host, &agent, "Stop")));
        // A person refreshes while that host read runs; the host changes again meanwhile.
        let full = m.begin_refresh().expect("a whole read");
        assert_eq!(m.on_bus(&status(&host, &agent, "Stop")), Effect::None);
        let mut newer = quiet_view();
        newer
            .hosts
            .iter_mut()
            .find(|h| h.host == host)
            .unwrap()
            .agents
            .clear();
        // The whole view comes first: the host whose own read still runs waits for it.
        assert_eq!(m.full_read_done(full, Ok(newer), now()), Effect::None);
        assert!(
            m.view
                .hosts
                .iter()
                .find(|h| h.host == host)
                .unwrap()
                .agents
                .is_empty()
        );
        // The older host read lands after: dropped, and the change it missed is read now.
        let again = one_read(m.host_read_done(&old, Ok(host_view(&host)), now()));
        assert!(
            m.view
                .hosts
                .iter()
                .find(|h| h.host == host)
                .unwrap()
                .agents
                .is_empty()
        );
        assert!(again.seq > full);
    }

    #[test]
    fn a_whole_view_older_than_a_host_answer_keeps_that_answer() {
        let mut m = following();
        let (host, _) = first_agent(&m);
        let full = m.begin_refresh().unwrap();
        // The host changes after the whole read started; that read runs once it's in…
        assert_eq!(
            m.on_bus(&BusLine::Changed { host: host.clone() }),
            Effect::None
        );
        // …so drive one directly: a host read numbered after the whole one lands first.
        let read = m.start_host_read(&host);
        m.reads.stale.remove(&host);
        let mut fresh = host_view(&host);
        fresh.hosts[0].agents.clear();
        assert_eq!(m.host_read_done(&read, Ok(fresh), now()), Effect::None);
        m.full_read_done(full, Ok(quiet_view()), now());
        let h = m.view.hosts.iter().find(|h| h.host == host).unwrap();
        assert!(
            h.agents.is_empty(),
            "the older whole view didn't put the old rows back"
        );
    }

    #[test]
    fn a_new_connection_during_a_whole_read_reads_everything_after_it() {
        let mut m = Model::new();
        let seq = m.begin_refresh().unwrap();
        assert_eq!(m.on_bus(&BusLine::Connected), Effect::None);
        assert_eq!(
            m.full_read_done(seq, Ok(quiet_view()), now()),
            Effect::Refresh
        );
        assert_eq!(m.on_bus(&BusLine::Connected), Effect::Refresh);
    }

    #[test]
    fn a_link_up_reads_only_a_host_not_shown_live() {
        let mut m = Model::new();
        let seq = m.begin_refresh().unwrap();
        // Connecting names every live host during the first read.
        let v = quiet_view();
        let down: Vec<String> = v
            .hosts
            .iter()
            .filter(|h| !h.reachable)
            .map(|h| h.host.clone())
            .collect();
        for h in v
            .hosts
            .iter()
            .map(|h| h.host.clone())
            .chain(["elsewhere".to_string()])
        {
            assert_eq!(
                m.on_bus(&BusLine::Alive { host: h, up: true }),
                Effect::None
            );
        }
        let mut want: Vec<String> = down.clone();
        want.push("elsewhere".into());
        want.sort();
        assert_eq!(read_hosts(&m.full_read_done(seq, Ok(v), now())), want);
        // After it, a live host coming up (again) missed nothing.
        let (host, _) = first_agent(&m);
        assert_eq!(m.on_bus(&BusLine::Alive { host, up: true }), Effect::None);
    }

    #[test]
    fn a_link_drop_marks_the_host_everywhere_and_outranks_a_running_read() {
        let mut m = following();
        let (host, agent) = first_agent(&m);
        let running = one_read(m.on_bus(&status(&host, &agent, "Stop")));
        assert_eq!(
            m.on_bus(&BusLine::Alive {
                host: host.clone(),
                up: false
            }),
            Effect::None
        );
        let h = m.view.hosts.iter().find(|h| h.host == host).unwrap();
        assert!(!h.reachable);
        assert_eq!(
            m.agent_lines,
            agents::lines(&m.view, &m.agent_order),
            "the Agents page too"
        );
        assert_eq!(
            m.friction_lines,
            friction::lines(&m.view, &m.friction_order)
        );
        // The read that started before the drop answers live: its answer is older.
        assert_eq!(
            m.host_read_done(&running, Ok(host_view(&host)), now()),
            Effect::None
        );
        assert!(
            !m.view
                .hosts
                .iter()
                .find(|h| h.host == host)
                .unwrap()
                .reachable
        );
        // The link coming back reads it.
        assert_eq!(
            read_hosts(&m.on_bus(&BusLine::Alive {
                host: host.clone(),
                up: true
            })),
            vec![host]
        );
    }

    #[test]
    fn a_session_line_reads_its_host_only_when_no_agent_owns_it() {
        let mut m = following();
        let (host, agent) = first_agent(&m);
        let owned = BusLine::Session {
            host: host.clone(),
            agent: Some(agent),
            event: "Stop".into(),
        };
        assert_eq!(
            m.on_bus(&owned),
            Effect::None,
            "its own status line decides"
        );
        let unowned = BusLine::Session {
            host: host.clone(),
            agent: None,
            event: "UserPromptSubmit".into(),
        };
        assert_eq!(read_hosts(&m.on_bus(&unowned)), vec![host]);
    }

    #[test]
    fn a_host_whose_read_fails_shows_why_and_is_not_read_on_every_line() {
        let mut m = following();
        let (host, agent) = first_agent(&m);
        let read = one_read(m.on_bus(&status(&host, &agent, "Stop")));
        assert_eq!(
            m.on_bus(&status(&host, "stranger", "PreToolUse")),
            Effect::None
        );
        assert_eq!(
            m.host_read_done(&read, Err("manage isn't allowed".into()), now()),
            Effect::None,
            "no read straight after a failure"
        );
        let h = m.view.hosts.iter().find(|h| h.host == host).unwrap();
        assert!(!h.reachable && h.error == "manage isn't allowed");
        for _ in 0..3 {
            assert_eq!(
                m.on_bus(&status(&host, "stranger", "PreToolUse")),
                Effect::None
            );
        }
        // Another host's answer doesn't hide it.
        let other = m
            .view
            .hosts
            .iter()
            .find(|h| h.host != host)
            .unwrap()
            .host
            .clone();
        let r = one_read(m.on_bus(&BusLine::Changed {
            host: other.clone(),
        }));
        m.host_read_done(&r, Ok(host_view(&other)), now());
        assert!(
            !m.view
                .hosts
                .iter()
                .find(|h| h.host == host)
                .unwrap()
                .reachable
        );
        // Its link coming up, or a person's refresh, reads it again.
        assert_eq!(
            read_hosts(&m.on_bus(&BusLine::Alive {
                host: host.clone(),
                up: true
            })),
            vec![host]
        );
    }

    #[test]
    fn nothing_is_read_host_by_host_before_a_whole_view() {
        let mut m = Model::new();
        let seq = m.begin_refresh().unwrap();
        assert_eq!(
            m.full_read_done(seq, Err("bus: not running".into()), now()),
            Effect::None
        );
        // No host's answer has anywhere to go yet (and none may stand in for this host).
        for line in [
            BusLine::Changed {
                host: "phone".into(),
            },
            status("phone", "api", "PreToolUse"),
            BusLine::Alive {
                host: "phone".into(),
                up: true,
            },
        ] {
            assert_eq!(m.on_bus(&line), Effect::None, "{line:?}");
        }
        assert!(m.view.hosts.is_empty());
        assert_eq!(m.load_error.as_deref(), Some("bus: not running"));
        // A person's refresh reads everything.
        assert!(m.begin_refresh().is_some());
    }

    #[test]
    fn an_old_failure_mutes_nothing_and_a_whole_read_unmutes() {
        let mut m = following();
        let (host, agent) = first_agent(&m);
        // A host read starts, then a whole read; the host changes during the whole read.
        let old = one_read(m.on_bus(&status(&host, &agent, "Stop")));
        let full = m.begin_refresh().unwrap();
        assert_eq!(m.on_bus(&status(&host, &agent, "Stop")), Effect::None);
        m.full_read_done(full, Ok(quiet_view()), now());
        // The older read fails after: the host stays live and the change is read.
        let again = one_read(m.host_read_done(&old, Err("timeout".into()), now()));
        assert_eq!(again.host, host);
        assert!(
            m.view
                .hosts
                .iter()
                .find(|h| h.host == host)
                .unwrap()
                .reachable
        );
        // A host read fails for real, then a whole read finds it live: lines read it again.
        let failed = m.host_read_done(&again, Err("timeout".into()), now());
        assert_eq!(failed, Effect::None);
        assert_eq!(
            m.on_bus(&status(&host, &agent, "Stop")),
            Effect::None,
            "muted"
        );
        let full = m.begin_refresh().unwrap();
        m.full_read_done(full, Ok(quiet_view()), now());
        assert_eq!(
            read_hosts(&m.on_bus(&status(&host, &agent, "Stop"))),
            vec![host]
        );
    }

    #[test]
    fn a_link_drop_before_a_host_is_shown_shows_it_dropped() {
        let mut m = Model::new();
        let seq = m.begin_refresh().unwrap();
        let v = quiet_view();
        let host = v.hosts.iter().find(|h| h.reachable).unwrap().host.clone();
        m.on_bus(&BusLine::Alive {
            host: host.clone(),
            up: false,
        });
        m.full_read_done(seq, Ok(v.clone()), now());
        assert_eq!(m.view.hosts.len(), v.hosts.len(), "no host vanished");
        let h = m.view.hosts.iter().find(|h| h.host == host).unwrap();
        assert!(!h.reachable && h.error == "its link dropped");
    }

    #[test]
    fn an_ended_agent_starting_again_reads_its_host() {
        let mut m = following();
        let (host, agent) = first_agent(&m);
        {
            let h = m.view.hosts.iter_mut().find(|h| h.host == host).unwrap();
            let a = h.agents.iter_mut().find(|a| a.name == agent).unwrap();
            a.session_id = "s1".into();
            a.status = "ended".into();
        }
        assert_eq!(
            read_hosts(&m.on_bus(&status(&host, &agent, "PreInvocation"))),
            vec![host]
        );
    }

    #[test]
    fn a_second_whole_read_takes_what_waited_on_the_first() {
        let mut m = following();
        let (host, agent) = first_agent(&m);
        let full = m.begin_refresh().unwrap();
        assert_eq!(m.on_bus(&status(&host, &agent, "Stop")), Effect::None);
        assert_eq!(m.on_bus(&BusLine::Connected), Effect::None);
        assert_eq!(
            m.full_read_done(full, Ok(quiet_view()), now()),
            Effect::Refresh
        );
        let full = m.begin_refresh().unwrap();
        assert_eq!(
            m.full_read_done(full, Ok(quiet_view()), now()),
            Effect::None
        );
    }

    #[test]
    fn tokens_on_an_unreachable_host_are_not_read_again() {
        let mut m = Model::new();
        let seq = m.begin_refresh().unwrap();
        let mut v = quiet_view();
        let i = v
            .hosts
            .iter()
            .position(|h| !h.reachable)
            .expect("an unreachable host");
        v.hosts[i].usage_pending = 5;
        assert_eq!(m.full_read_done(seq, Ok(v), now()), Effect::None);
    }

    #[test]
    fn tokens_still_counting_are_read_again_while_a_read_counts_more() {
        let mut m = Model::new();
        let seq = m.begin_refresh().unwrap();
        let mut v = quiet_view();
        let host = v.hosts[0].host.clone();
        v.hosts[0].usage_pending = 9;
        let read = one_read(m.full_read_done(seq, Ok(v), now()));
        assert_eq!(read.host, host);
        let mut fewer = host_view(&host);
        fewer.hosts[0].usage_pending = 4;
        let read = one_read(m.host_read_done(&read, Ok(fewer.clone()), now()));
        assert_eq!(
            m.host_read_done(&read, Ok(fewer), now()),
            Effect::None,
            "stuck: stop"
        );
    }

    fn end(connected: bool) -> crate::runner::Ended {
        crate::runner::Ended {
            why: "the stream ended; it last said: Error: subscription closed".into(),
            connected,
        }
    }

    #[test]
    fn a_stream_that_keeps_dropping_is_restarted_once_then_stops() {
        let mut m = following();
        m.bus_started();
        assert!(m.bus_ended(&end(true)), "one restart");
        // The restarted stream says connected and names live hosts, then drops again.
        m.on_bus(&BusLine::Connected);
        let (host, _) = first_agent(&m);
        m.on_bus(&BusLine::Alive { host, up: true });
        assert!(!m.bus_ended(&end(true)), "no second restart");
        assert_eq!(m.following, Follow::Ended(end(true).why));
        // A person's refresh starts it, and it may restart once again.
        m.bus_started();
        assert!(m.bus_ended(&end(true)));
    }

    #[test]
    fn this_hosts_bus_going_down_doesnt_renew_the_restart() {
        let mut m = following();
        m.bus_started();
        let host = m.view.host.clone();
        {
            assert!(m.bus_ended(&end(true)));
            m.on_bus(&BusLine::Connected);
            m.on_bus(&BusLine::Alive {
                host: host.clone(),
                up: true,
            });
            m.on_bus(&BusLine::Alive {
                host: host.clone(),
                up: false,
            });
            m.on_bus(&BusLine::Waiting);
        }
        assert!(
            !m.bus_ended(&end(true)),
            "connect, bus down, close: no second restart"
        );
    }

    #[test]
    fn a_stream_that_delivered_events_may_restart_again() {
        let mut m = following();
        m.bus_started();
        let (host, agent) = first_agent(&m);
        for _ in 0..3 {
            assert!(m.bus_ended(&end(true)));
            m.on_bus(&BusLine::Connected);
            m.on_bus(&status(&host, &agent, "PreToolUse"));
        }
        // One that never connected isn't restarted at all.
        assert!(!m.bus_ended(&end(false)));
        assert!(matches!(m.following, Follow::Ended(_)));
        // Switched off: no restart, and not shown as stopped.
        m.bus_started();
        m.follow = false;
        assert!(!m.bus_ended(&end(true)));
        assert_eq!(m.following, Follow::Off);
    }

    #[test]
    fn waiting_for_the_bus_shows_until_it_connects() {
        let mut m = following();
        m.bus_started();
        assert_eq!(m.on_bus(&BusLine::Waiting), Effect::None);
        assert!(m.status_line().contains("waiting for the bus"));
        assert_eq!(m.on_bus(&BusLine::Connected), Effect::Refresh);
        assert!(!m.status_line().contains("waiting"));
        // Waiting proves nothing: a stream that only waited isn't restarted twice.
        assert!(m.bus_ended(&end(true)));
        m.on_bus(&BusLine::Waiting);
        assert!(!m.bus_ended(&end(true)));
    }

    #[test]
    fn not_following_ignores_the_bus() {
        let mut m = following();
        m.follow = false;
        assert_eq!(m.on_bus(&BusLine::Connected), Effect::None);
        assert_eq!(
            m.on_bus(&BusLine::Changed { host: "hub".into() }),
            Effect::None
        );
        assert!(m.status_line().contains("not following the bus"));
        m.follow = true;
        m.following =
            Follow::Ended("the stream ended; it last said: Error: bus: not running".into());
        assert!(m.status_line().contains(
            "stopped following the bus (the stream ended; it last said: Error: bus: not running); refresh to follow again"
        ));
    }

    fn line_of(m: &Model, name: &str) -> usize {
        m.agent_lines
            .iter()
            .position(|l| match l {
                AgentLine::Agent { host, agent, .. } => {
                    m.view.hosts[*host].agents[*agent].name == name
                }
                _ => false,
            })
            .unwrap()
    }

    fn ok(command: &Command, stdout: &str) -> Output {
        Output {
            command: command.clone(),
            code: Some(0),
            stdout: stdout.to_string(),
            stderr: String::new(),
            elapsed_ms: 5,
            error: String::new(),
        }
    }

    #[test]
    fn selecting_an_agent_reads_its_logs_and_cleanup_asks() {
        let mut m = model();
        let i = line_of(&m, "builder");
        let Effect::Run(job) = m.select_agent_line(i) else {
            panic!()
        };
        assert_eq!(job.command.line(), "agent logs builder --lines 40");
        assert_eq!(
            m.finished(job.clone(), ok(&job.command, "log line\n")),
            Effect::None
        );
        assert_eq!(m.agent_logs.as_ref().unwrap().1, "log line\n");
        assert!(
            m.running.is_none(),
            "logs don't count as the running action"
        );

        assert_eq!(m.cleanup(), Effect::None);
        let Some(Dialog::Confirm(c)) = &m.dialog else {
            panic!()
        };
        assert_eq!(c.command.line(), "agent cleanup builder");
        let Effect::Run(job) = m.confirmed() else {
            panic!()
        };
        assert!(m.dialog.is_none());
        assert_eq!(
            m.finished(job.clone(), ok(&job.command, "cleaned up")),
            Effect::Refresh
        );
        assert!(matches!(m.dialog, Some(Dialog::Result(_))));
        assert!(
            m.status_line()
                .contains("last: agent cleanup builder → exit 0")
        );
    }

    #[test]
    fn one_action_at_a_time_and_off_says_why() {
        let mut m = model();
        m.select_agent_line(line_of(&m, "lead-docs"));
        let Effect::Run(_) = m.resume() else { panic!() };
        assert_eq!(m.revive(), Effect::None);
        assert!(m.last_action.as_ref().unwrap().starts_with("wait:"));
        let mut m = model();
        m.select_agent_line(line_of(&m, "lead"));
        assert_eq!(m.resume(), Effect::None);
        assert_eq!(
            m.last_action.as_deref(),
            Some("it is idle: nothing to resume")
        );
    }

    #[test]
    fn selection_survives_a_reload_and_drops_gone_rows() {
        let mut m = model();
        m.toggle_session_line(0);
        m.toggle_session_line(1);
        m.toggle_session_line(1);
        assert_eq!(m.selected_sessions.len(), 1);
        let kept = m.selected_sessions.iter().next().unwrap().clone();
        let mut v = m.view.clone();
        m.set_view(v.clone(), fixture::default_now());
        assert!(m.selected_sessions.contains(&kept));
        for h in &mut v.hosts {
            h.sessions.retain(|s| s.key() != kept.key);
        }
        m.set_view(v, fixture::default_now());
        assert!(m.selected_sessions.is_empty());
    }

    #[test]
    fn untrack_not_running_asks_with_the_count() {
        let mut m = model();
        m.filter.state = Some(SessionState::Dormant);
        m.refilter();
        let n = m.not_running_count();
        assert!(n > 0);
        m.untrack_not_running();
        let Some(Dialog::Confirm(c)) = &m.dialog else {
            panic!()
        };
        assert_eq!(
            c.title,
            format!("Stop tracking all {n} shown that aren't running?")
        );
    }

    #[test]
    fn prune_dry_run_then_confirm() {
        let mut m = model();
        m.prune_days = "nope".into();
        assert_eq!(m.prune(), Effect::None);
        m.prune_days = "45".into();
        let Effect::Run(job) = m.prune() else {
            panic!()
        };
        assert_eq!(
            job.command.line(),
            "agent manage prune --older-than 45d --dry-run"
        );
        m.finished(
            job.clone(),
            ok(&job.command, "would delete 812 history rows\n"),
        );
        let Some(Dialog::Confirm(c)) = &m.dialog else {
            panic!()
        };
        assert!(c.body.contains("812 history rows"));
        let Effect::Run(job) = m.confirmed() else {
            panic!()
        };
        assert_eq!(job.command.line(), "agent manage prune --older-than 45d");
    }

    #[test]
    fn status_line_names_unreachable_and_pending() {
        let m = model();
        let s = m.status_line();
        assert!(s.contains("read "), "{s}");
        assert!(s.contains("unreachable: laptop"));
        assert!(s.contains("tokens not counted yet: 14 on phone"));
    }

    #[test]
    fn sorting_by_header_survives_a_reload_and_resets() {
        let mut m = model();
        let default_lines = m.session_lines.clone();
        // Column 9 is tokens; 4 is state.
        m.sort_click(SortList::Sessions, 9, false);
        assert_eq!(m.order(SortList::Sessions).header(9), "↓ tokens Σ+subs");
        assert_ne!(m.session_lines, default_lines);
        m.sort_click(SortList::Sessions, 4, true);
        assert_eq!(
            m.order(SortList::Sessions).words(),
            "tokens Σ+subs largest first, then state running first"
        );
        assert_eq!(m.order(SortList::Sessions).header(4), "2↑ state");
        let sorted = m.session_lines.clone();
        m.set_view(m.view.clone(), fixture::default_now());
        assert_eq!(m.session_lines, sorted);
        m.sort_remove(SortList::Sessions, 0);
        assert_eq!(m.order(SortList::Sessions).words(), "state running first");
        m.sort_reset(SortList::Sessions);
        assert!(m.order(SortList::Sessions).is_default());
        assert_eq!(m.session_lines, default_lines);
        // Each list keeps its own order.
        m.sort_click(SortList::History, 4, false);
        m.sort_click(SortList::Agents, 1, false);
        m.sort_click(SortList::Friction, 0, false);
        assert!(m.order(SortList::Sessions).is_default());
        for l in SortList::ALL {
            assert_eq!(m.order(l).is_default(), l == SortList::Sessions);
        }
        let first = m.history_lines[0];
        assert_ne!(m.view.hosts[first.host].history[first.index].exit_code, 0);
    }

    #[test]
    fn friction_resolve_with_links_asks() {
        let mut m = model();
        let i = m
            .friction_lines
            .iter()
            .position(|l| matches!(l, FrictionLine::Entry { host: 0, index } if m.view.hosts[0].friction[*index].id == 34))
            .unwrap();
        m.select_friction_line(i);
        assert!(m.resolve_offer("").why_off().is_some());
        assert_eq!(m.resolve("fixed"), Effect::None);
        assert!(matches!(m.dialog, Some(Dialog::Confirm(_))));
    }

    #[test]
    fn history_selection_toggles_and_survives_a_refresh() {
        let mut m = model();
        assert_eq!(m.history_line(), None);
        m.select_history_line(2);
        let l = m.history_line().unwrap();
        assert_eq!(l, m.history_lines[2]);
        m.set_view(
            fixture::view(fixture::default_now()),
            fixture::default_now(),
        );
        assert_eq!(m.history_line(), Some(l), "the same command after a read");
        m.select_history_line(2);
        assert_eq!(m.history_line(), None, "clicking it again hides it");
    }

    #[test]
    fn layout_is_part_of_the_model() {
        let mut m = model();
        m.layout.toggle_detail(Page::Friction);
        m.set_view(
            fixture::view(fixture::default_now()),
            fixture::default_now(),
        );
        assert!(
            !m.layout.detail_open(Page::Friction),
            "a read leaves it alone"
        );
    }
}
