//! [`Model`]: the manager's whole state, and what each thing a person does leads to.
//!
//! A UI draws from the model's fields and derived lines, calls a method when the person
//! does something, and carries out the [`Effect`] it returns: run a [`Job`] off the UI
//! thread (handing its [`Output`] back to [`Model::finished`]), or refresh the view.

use std::collections::{BTreeMap, BTreeSet};

use agent_manage::{
    AgentRow, DecisionDetail, HostView, MessageLine, SessionState, Slice, TaskDetail, View,
    canonical_slices, host_slices, is_all_host_slices, is_all_slices,
};
use chrono::{DateTime, Local, Utc};

use crate::agents::{self, AgentKey, AgentLine};
use crate::commands::{self, Command, Confirm, Offer, Output};
use crate::decisions::{self, DecisionLine};
use crate::follow::{
    BusLine, Ended, Follow, HostRead, ItemAnswer, ItemKind, ItemRead, MAX_IN_FLIGHT_ITEM_READS,
    Reads, ViewRead, is_valid_item_id, normalize_hosts,
};
use crate::friction::{self, FrictionKey, FrictionLine};
use crate::history::{self, HistoryKey, HistoryLine};
use crate::layout::Layout;
use crate::messages::{LiveIngest, MessageLog};
use crate::sessions::{self, Filter, SessionKey, SessionLine, Totals};
use crate::sort::Orders;
use crate::tasks::{self, TaskFilter, TaskLine};
use crate::text::clean_line;

/// A list a person can sort by its columns.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SortList {
    Agents,
    Tasks,
    Decisions,
    Sessions,
    Friction,
    History,
}

impl SortList {
    pub const ALL: [SortList; 6] = [
        SortList::Agents,
        SortList::Tasks,
        SortList::Decisions,
        SortList::Sessions,
        SortList::Friction,
        SortList::History,
    ];
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Page {
    #[default]
    Agents,
    Tasks,
    Decisions,
    Sessions,
    Friction,
    History,
    Data,
    Usage,
}

impl Page {
    pub const ALL: [Page; 8] = [
        Page::Agents,
        Page::Tasks,
        Page::Decisions,
        Page::Sessions,
        Page::Friction,
        Page::History,
        Page::Data,
        Page::Usage,
    ];
    pub fn label(&self) -> &'static str {
        match self {
            Page::Agents => "Agents",
            Page::Tasks => "Tasks",
            Page::Decisions => "Decisions",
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
    /// Read `slices` of the whole view (`agent manage view`); empty means all.
    /// `fresh` bypasses peers' reply cache (true for event-triggered reads, false for plain
    /// refreshes).
    Refresh {
        slices: Vec<Slice>,
        fresh: bool,
    },
    /// Read these hosts' views again (`agent manage view --host`), each on its own.
    ReadHosts(Vec<HostRead>),
    /// Re-read specific tasks or decisions (`agent task/decide show <id> --json`).
    ReadItems(Vec<ItemRead>),
    /// Restart the `agent events --all-kinds` stream with `hosts` (empty means `--all-hosts`).
    /// Emitted when [`Model::set_hosts`] changes the host filter, or when `view.tasks_host`
    /// or wanted fleet slices change while a host filter is active so fleet events stay subscribed.
    RestartFollow {
        hosts: Vec<String>,
    },
    /// Multiple effects to carry out together so neither is dropped or stranded.
    Batch(Vec<Effect>),
}

impl Effect {
    /// Combines two effects without dropping either, flattening `None` and nested `Batch`es.
    pub fn combine(self, other: Effect) -> Effect {
        match (self, other) {
            (Effect::None, e) | (e, Effect::None) => e,
            (a, b) => {
                fn push(out: &mut Vec<Effect>, e: Effect) {
                    match e {
                        Effect::None => {}
                        Effect::Batch(items) => {
                            for item in items {
                                push(out, item);
                            }
                        }
                        other => out.push(other),
                    }
                }
                let mut out = Vec::new();
                push(&mut out, a);
                push(&mut out, b);
                match out.len() {
                    0 => Effect::None,
                    1 => out.pop().unwrap(),
                    _ => Effect::Batch(out),
                }
            }
        }
    }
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
    /// The host's switch: follow the bus, reading a host again when it changes.
    /// Off by default; call [`Model::start_follow`] / [`Model::stop_follow`].
    pub follow: bool,
    /// Whether the bus stream runs.
    pub following: Follow,
    /// Which slices the host currently wants kept fresh (`[Slice::Agents]` by default).
    pub wanted_slices: BTreeSet<Slice>,
    /// Optional host filter (`agent_hosts` in the wall; empty means every host).
    /// When non-empty, [`Model::follow_hosts`] also includes `view.tasks_host` whenever a
    /// fleet slice (`Tasks` / `Decisions`) is wanted.
    pub hosts: Vec<String>,
    /// Which slices have been loaded since following started (or via [`Model::set_view`]).
    loaded_slices: BTreeSet<Slice>,
    /// Per-host message backlog (newest 50 per host) merged with live `message` events.
    pub messages: MessageLog,
    /// Which reads run, and which answer each `(host, slice)` shows.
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

    pub task_filter: TaskFilter,
    pub task_order: tasks::Order,
    pub task_lines: Vec<TaskLine>,
    /// Selected task ID (`<host>-t<n>`).
    pub selected_task: Option<String>,
    /// Cached full `agent task show <id> --json` details by task ID.
    pub task_details: BTreeMap<String, TaskDetail>,
    /// Last failed `agent task show` error by task ID.
    pub task_detail_errors: BTreeMap<String, String>,
    /// Draft block reason for the selected task; cleared when task selection changes.
    pub task_block_reason: String,

    pub decisions_show_answered: bool,
    pub decision_order: decisions::Order,
    pub decision_lines: Vec<DecisionLine>,
    /// Selected decision ID (`<host>-d<n>`).
    pub selected_decision: Option<String>,
    /// Cached full `agent decide show <id> --json` details by decision ID.
    pub decision_details: BTreeMap<String, DecisionDetail>,
    /// Last failed `agent decide show` error by decision ID.
    pub decision_detail_errors: BTreeMap<String, String>,
    /// Draft option key for the selected decision; cleared when decision selection changes.
    pub decision_option: String,
    /// Draft verbatim answer text for the selected decision; cleared when selection changes.
    pub decision_answer_text: String,

    /// The prune field, in days.
    pub prune_days: String,

    /// What is folded away: the sidebar, detail panes, sections.
    pub layout: Layout,
}

fn effective_host_slices(requested: &[Slice], reported: &[Slice]) -> Vec<Slice> {
    let rep = host_slices(reported);
    if !rep.is_empty() {
        rep
    } else if is_all_host_slices(requested) {
        Slice::HOST_ALL.to_vec()
    } else {
        host_slices(requested)
    }
}

fn merge_host_slices(
    slot: &mut HostView,
    hv: HostView,
    fresh_slices: &[Slice],
    replace_departed: bool,
) {
    let fresh_slices = host_slices(fresh_slices);
    if fresh_slices.is_empty() {
        return;
    }
    let mut merged: BTreeSet<Slice> = if slot.slices.is_empty() {
        Slice::HOST_ALL.into_iter().collect()
    } else {
        host_slices(&slot.slices).into_iter().collect()
    };
    for &s in &fresh_slices {
        merged.insert(s);
        match s {
            Slice::Agents => {
                if replace_departed {
                    slot.agents = hv.agents.clone();
                    slot.departed_omitted = hv.departed_omitted;
                } else {
                    let mut next = hv.agents.clone();
                    for prev in &slot.agents {
                        if !prev.live && !next.iter().any(|a| a.name == prev.name) {
                            next.push(prev.clone());
                        }
                    }
                    slot.agents = next;
                }
                slot.messages = hv.messages.clone();
            }
            Slice::Sessions => {
                slot.sessions = hv.sessions.clone();
                slot.sessions_omitted = hv.sessions_omitted;
                slot.usage_pending = hv.usage_pending;
            }
            Slice::Friction => slot.friction = hv.friction.clone(),
            Slice::History => slot.history = hv.history.clone(),
            Slice::Data => slot.data = hv.data.clone(),
            Slice::Usage => slot.llm_usage = hv.llm_usage.clone(),
            Slice::Practice => slot.practice = hv.practice.clone(),
            Slice::Roster => slot.roster = hv.roster.clone(),
            Slice::Tasks | Slice::Decisions => {}
        }
    }
    slot.reachable = hv.reachable;
    slot.error = hv.error;
    if hv.reachable {
        slot.practice_ver = hv.practice_ver;
        slot.practice_applied_ver = hv.practice_applied_ver;
        slot.practice_drift = hv.practice_drift;
    }
    if !hv.build.is_empty() {
        slot.build = hv.build;
    }
    if !hv.bus_instance.is_empty()
        && hv.host_ver > 0
        && (slot.bus_instance != hv.bus_instance || hv.host_ver > slot.host_ver)
    {
        slot.bus_instance = hv.bus_instance;
        slot.host_ver = hv.host_ver;
    }
    slot.slices = if merged.len() == Slice::HOST_ALL.len()
        && Slice::HOST_ALL.iter().all(|s| merged.contains(s))
    {
        Vec::new()
    } else {
        merged.into_iter().collect()
    };
}

impl Model {
    /// Creates an idle model: not following yet, wanting only the cheap [`Slice::Agents`]
    /// slice until the host adds more slices or calls [`Model::start_follow`].
    pub fn new() -> Model {
        Model {
            follow: false,
            wanted_slices: BTreeSet::from([Slice::Agents]),
            prune_days: "30".to_string(),
            ..Model::default()
        }
    }

    /// Creates an idle model configured with the given initial wanted slices.
    pub fn with_slices(slices: impl IntoIterator<Item = Slice>) -> Model {
        let mut m = Model::new();
        m.wanted_slices = slices.into_iter().collect();
        m
    }

    /// Configures the initial host filter (empty means every host).
    pub fn with_hosts<I, S>(mut self, hosts: I) -> Model
    where
        I: IntoIterator<Item = S>,
        S: AsRef<str>,
    {
        self.hosts = normalize_hosts(hosts);
        self
    }

    /// Whether `host` belongs to this model's configured host filter (true when unfiltered).
    pub fn allows_host(&self, host: &str) -> bool {
        self.hosts.is_empty() || self.hosts.iter().any(|h| h == host)
    }

    fn wants_fleet(&self) -> bool {
        self.wanted_slices.contains(&Slice::Tasks) || self.wanted_slices.contains(&Slice::Decisions)
    }

    /// The host list `agent events --all-kinds` should subscribe to: empty (`--all-hosts`)
    /// when unfiltered; otherwise `self.hosts` plus `view.tasks_host` whenever a fleet slice
    /// (`Tasks` / `Decisions`) is wanted so fleet `changed` events stay subscribed even when
    /// the task store host isn't in `self.hosts`.
    pub fn follow_hosts(&self) -> Vec<String> {
        if self.hosts.is_empty() {
            return Vec::new();
        }
        let mut out = self.hosts.clone();
        if self.wants_fleet() {
            for h in self.view.tasks_host.split(',').map(str::trim) {
                if !h.is_empty() && !out.iter().any(|x| x == h) {
                    out.push(h.to_string());
                }
            }
        }
        out
    }

    /// Updates the host filter (the wall calls this when `agent_hosts` changes; empty resets
    /// to every host). Prunes `view.hosts` and pending per-host read state to the new list so
    /// removed hosts disappear at once and in-flight per-host reads for them are dropped when
    /// they land; returns an effect that restarts the follow stream (when following) and
    /// refreshes the whole view.
    pub fn set_hosts<I, S>(&mut self, hosts: I) -> Effect
    where
        I: IntoIterator<Item = S>,
        S: AsRef<str>,
    {
        let next = normalize_hosts(hosts);
        if next == self.hosts {
            return Effect::None;
        }
        self.hosts = next;
        if !self.hosts.is_empty() {
            self.view
                .hosts
                .retain(|h| self.hosts.iter().any(|want| want == &h.host));
            self.reads
                .hosts
                .retain(|h, _| self.hosts.iter().any(|want| want == h));
            self.reads
                .stale
                .retain(|h, _| self.hosts.iter().any(|want| want == h));
            self.reads
                .stale_departed
                .retain(|h| self.hosts.iter().any(|want| want == h));
            self.reads
                .failed
                .retain(|h| self.hosts.iter().any(|want| want == h));
            self.reads
                .pending
                .retain(|h, _| self.hosts.iter().any(|want| want == h));
            let tasks_host = self.view.tasks_host.clone();
            self.reads.came_up.retain(|h| {
                self.hosts.iter().any(|want| want == h)
                    || tasks_host
                        .split(',')
                        .map(str::trim)
                        .any(|th| !th.is_empty() && th == h)
            });
        }
        self.loaded_slices.retain(|s| !s.is_host());
        self.reads.failed.clear();
        self.reindex();
        let restart_eff = if self.follow {
            Effect::RestartFollow {
                hosts: self.follow_hosts(),
            }
        } else {
            Effect::None
        };
        let refresh_eff = if self.follow || self.has_view {
            self.refresh_wanted(true)
        } else {
            Effect::None
        };
        Effect::combine(restart_eff, refresh_eff)
    }

    /// The wanted slices in canonical [`Slice::ALL`] order.
    pub fn wanted_slices_vec(&self) -> Vec<Slice> {
        self.wanted_slices.iter().copied().collect()
    }

    /// Sets which slices visible UI currently wants. Slices removed from the set stop being
    /// refreshed on bus events; slices newly added after a view is loaded trigger a targeted
    /// [`Effect::Refresh`] for only the missing slices.
    pub fn set_wanted_slices(&mut self, slices: impl IntoIterator<Item = Slice>) -> Effect {
        let follow_before = self.follow_hosts();
        let next: BTreeSet<Slice> = slices.into_iter().collect();
        for removed in self.wanted_slices.difference(&next) {
            self.loaded_slices.remove(removed);
            self.reads.full_again.remove(removed);
            for ss in self.reads.stale.values_mut() {
                ss.remove(removed);
            }
            self.reads.stale.retain(|_, ss| !ss.is_empty());
            if *removed == Slice::Agents {
                self.reads.stale_departed.clear();
            }
            if *removed == Slice::Sessions {
                self.reads.pending.clear();
            }
            if *removed == Slice::Tasks {
                self.reads.items_stale.retain(|(k, _)| *k != ItemKind::Task);
            }
            if *removed == Slice::Decisions {
                self.reads
                    .items_stale
                    .retain(|(k, _)| *k != ItemKind::Decision);
            }
        }
        let missing: Vec<Slice> = next
            .iter()
            .copied()
            .filter(|s| !self.loaded_slices.contains(s))
            .collect();
        self.wanted_slices = next;
        let restart_eff = if self.follow && self.follow_hosts() != follow_before {
            Effect::RestartFollow {
                hosts: self.follow_hosts(),
            }
        } else {
            Effect::None
        };
        if missing.is_empty() {
            return restart_eff;
        }
        // Tasks, decisions and usage missed their events while unwanted, and are cheap to
        // read (one store host's; a snapshot file): they bypass peers' reply cache. One of
        // them makes the whole combined read fresh, other slices with it included; other
        // slices alone take the cache (a tab opening on a phone's peers lists and counts
        // hundreds of sessions).
        let fresh_after_unwanted =
            |s: &Slice| matches!(s, Slice::Tasks | Slice::Decisions | Slice::Usage);
        let fresh = missing.iter().any(fresh_after_unwanted);
        if let Some(full) = &self.reads.full {
            let covering_all = is_all_slices(&full.slices);
            let full_fresh = full.fresh;
            for s in missing {
                let covered = covering_all || full.slices.contains(&s);
                // A covering read that may answer from peers' cache doesn't do for a slice
                // that must be read fresh: read it again, fresh, once that one is in.
                if !covered || (fresh_after_unwanted(&s) && !full_fresh) {
                    self.reads.full_again.insert(s);
                    self.reads.full_again_fresh |= fresh_after_unwanted(&s);
                }
            }
            return restart_eff;
        }
        let refresh_eff = if self.has_view {
            Effect::Refresh {
                slices: missing,
                fresh,
            }
        } else {
            Effect::None
        };
        Effect::combine(restart_eff, refresh_eff)
    }

    /// Marks `slice` as wanted, triggering a targeted refresh if a view is already loaded
    /// and `slice` hasn't been fetched yet.
    pub fn want_slice(&mut self, slice: Slice) -> Effect {
        let mut next = self.wanted_slices.clone();
        next.insert(slice);
        self.set_wanted_slices(next)
    }

    /// Marks `slice` as no longer wanted (bus events affecting only `slice` become no-ops,
    /// and re-enabling it later will fetch it fresh).
    pub fn unwant_slice(&mut self, slice: Slice) {
        let mut next = self.wanted_slices.clone();
        next.remove(&slice);
        let _ = self.set_wanted_slices(next);
    }

    /// Host starts following the bus: enables event handling and asks for a `Connected`-style
    /// full read of the active wanted slices (bypassing peers' reply cache).
    pub fn start_follow(&mut self) -> Effect {
        self.follow = true;
        self.may_restart = true;
        self.following = Follow::On;
        self.loaded_slices.clear();
        self.reads.failed.clear();
        self.refresh_wanted(true)
    }

    /// Host stops following the bus: ignores bus events and clears queued follow-ups so an
    /// in-flight read finishing later spawns no further reads.
    ///
    /// Any `agent manage view` subprocess already spawned before `stop_follow` finishes on
    /// its own without triggering follow-up reads; callers asserting zero child processes at
    /// idle should wait for in-flight view reads to join after calling `stop_follow`.
    pub fn stop_follow(&mut self) {
        self.follow = false;
        self.following = Follow::Off;
        self.loaded_slices.clear();
        self.reads.full_again.clear();
        self.reads.full_again_fresh = false;
        self.reads.stale.clear();
        self.reads.stale_departed.clear();
        self.reads.fleet_host_down.clear();
        self.reads.items_stale.clear();
        self.reads.came_up.clear();
        self.reads.pending.clear();
    }

    /// Messages seen for the first time since the last call, each paired with whether it
    /// arrived live (`true`) or in a snapshot backlog (`false`).
    pub fn take_messages(&mut self) -> Vec<(MessageLine, bool)> {
        self.messages.take_messages()
    }

    /// The deduplicated backlog for `host`, oldest first (at most 50).
    pub fn host_messages(&self, host: &str) -> Vec<MessageLine> {
        self.messages.host_messages(host)
    }

    fn refresh_wanted(&mut self, fresh: bool) -> Effect {
        let slices = self.wanted_slices_vec();
        self.refresh_slices_wanted(&slices, fresh)
    }

    fn refresh_slices_wanted(&mut self, slices: &[Slice], fresh: bool) -> Effect {
        let slices = canonical_slices(
            slices
                .iter()
                .copied()
                .filter(|s| self.wanted_slices.contains(s)),
        );
        if slices.is_empty() {
            return Effect::None;
        }
        if self.reads.full.is_some() {
            self.reads.full_again.extend(slices);
            self.reads.full_again_fresh |= fresh;
            Effect::None
        } else {
            Effect::Refresh { slices, fresh }
        }
    }

    // --- the view --------------------------------------------------------------------

    /// A whole view, as is (a fixture, a test): every host shows it.
    pub fn set_view(&mut self, view: View, now: DateTime<Utc>) {
        self.has_view = true;
        self.loaded_slices.clear();
        for hv in &view.hosts {
            if hv.slices.is_empty() {
                self.loaded_slices.extend(Slice::HOST_ALL);
            } else {
                self.loaded_slices.extend(host_slices(&hv.slices));
            }
            if hv.has_slice(Slice::Agents) {
                self.messages.ingest_backlog(&hv.host, &hv.messages);
            }
        }
        if !view.tasks_host.is_empty()
            || !view.tasks_error.is_empty()
            || !view.decisions_error.is_empty()
            || !view.tasks.is_empty()
            || !view.decisions.is_empty()
            || !view.hosts.is_empty()
        {
            self.loaded_slices.extend(Slice::FLEET_ALL);
        }
        self.task_details.clear();
        self.task_detail_errors.clear();
        self.decision_details.clear();
        self.decision_detail_errors.clear();
        self.view = view;
        self.read_at = Some(now);
        self.load_error = None;
        self.reindex();
    }

    /// Starts reading `slices` of the whole view (empty means all slices) using peers'
    /// reply cache (`fresh: false`) unless a whole read already runs.
    pub fn begin_refresh(&mut self, slices: &[Slice]) -> Option<ViewRead> {
        self.begin_refresh_with(slices, false)
    }

    /// Like [`Model::begin_refresh`], setting `fresh` to bypass peers' reply cache on
    /// event-triggered reads. Running host reads go on: their answers are kept only where
    /// newer than this one's.
    pub fn begin_refresh_with(&mut self, slices: &[Slice], fresh: bool) -> Option<ViewRead> {
        if self.reads.full.is_some() {
            return None;
        }
        let slices = if is_all_slices(slices) {
            Slice::ALL.to_vec()
        } else {
            canonical_slices(slices.iter().copied())
        };
        let seq = self.reads.next();
        let read = ViewRead { seq, slices, fresh };
        self.reads.full = Some(read.clone());
        // A person's refresh, an action or a new connection: hosts that failed get a chance.
        self.reads.failed.clear();
        Some(read)
    }

    /// The whole view read `read` is in. Each `(host, slice)` that a newer read (or a link
    /// drop) already answered keeps that answer; other slices merge cleanly. Hosts that
    /// changed meanwhile, came up unreachable, or are still counting tokens (when `sessions`
    /// is wanted) are read again, and a new connection or newly wanted slice reads again.
    pub fn full_read_done(
        &mut self,
        read: &ViewRead,
        answer: Result<View, String>,
        now: DateTime<Utc>,
    ) -> Effect {
        if self.reads.full.as_ref().is_some_and(|f| f.seq == read.seq) {
            self.reads.full = None;
        }
        let view = match answer {
            Ok(v) => v,
            Err(e) => {
                self.load_error = Some(e.clone());
                let wants_tasks =
                    is_all_slices(&read.slices) || read.slices.contains(&Slice::Tasks);
                let wants_decisions =
                    is_all_slices(&read.slices) || read.slices.contains(&Slice::Decisions);
                if self.has_view {
                    if wants_tasks {
                        self.view.tasks_error = e.clone();
                    }
                    if wants_decisions {
                        self.view.decisions_error = e;
                    }
                    if wants_tasks || wants_decisions {
                        self.reindex();
                    }
                }
                // What waited on this read waits for the next whole one. Queued items wait
                // on their own item reads, not on this one: they stay, unless a whole read
                // queued meanwhile covers them, and drain now if possible.
                self.reads.stale.clear();
                self.reads.came_up.clear();
                let again = self.full_again();
                let items = if self.has_view && self.follow {
                    if let Effect::Refresh { slices, .. } = &again {
                        let covered: BTreeSet<Slice> = if is_all_slices(slices) {
                            Slice::ALL.into_iter().collect()
                        } else {
                            slices.iter().copied().collect()
                        };
                        self.reads
                            .items_stale
                            .retain(|(kind, _)| !covered.contains(&kind.slice()));
                    }
                    self.drain_stale_items()
                } else {
                    Effect::None
                };
                return Effect::combine(again, items);
            }
        };
        let follow_before = self.follow_hosts();
        let had_view = self.has_view;
        let was_live_hosts: BTreeSet<String> = self
            .view
            .hosts
            .iter()
            .filter(|h| h.reachable)
            .map(|h| h.host.clone())
            .collect();
        let host_req = if is_all_slices(&read.slices) {
            Slice::HOST_ALL.to_vec()
        } else {
            host_slices(&read.slices)
        };
        let wants_tasks = is_all_slices(&read.slices) || read.slices.contains(&Slice::Tasks);
        let wants_decisions =
            is_all_slices(&read.slices) || read.slices.contains(&Slice::Decisions);

        let view_host_vers: BTreeMap<String, (String, u64)> = view
            .hosts
            .iter()
            .filter(|h| h.reachable && !h.bus_instance.is_empty() && h.host_ver > 0)
            .map(|h| (h.host.clone(), (h.bus_instance.clone(), h.host_ver)))
            .collect();

        let hosts = if !host_req.is_empty() {
            let mut hosts = Vec::with_capacity(view.hosts.len());
            for mut hv in view.hosts {
                if !self.allows_host(&hv.host) {
                    continue;
                }
                let slices = effective_host_slices(&host_req, &hv.slices);
                let fresh_slices: Vec<Slice> = slices
                    .iter()
                    .copied()
                    .filter(|&s| self.reads.fresh_slice(&hv.host, s, read.seq))
                    .collect();
                if let Some(existing) = self.view.hosts.iter().find(|h| h.host == hv.host) {
                    let mut slot = existing.clone();
                    if !fresh_slices.is_empty() {
                        merge_host_slices(&mut slot, hv, &fresh_slices, true);
                        self.reads
                            .mark_slices_shown(&slot.host, &fresh_slices, read.seq);
                        if slot.reachable {
                            self.reads.failed.remove(&slot.host);
                            self.record_shown_slice_vers(
                                &slot.host,
                                &fresh_slices,
                                &slot.bus_instance,
                                slot.host_ver,
                            );
                        }
                        if fresh_slices.contains(&Slice::Agents) {
                            self.messages.ingest_backlog(&slot.host, &slot.messages);
                        }
                    }
                    hosts.push(slot);
                } else if !fresh_slices.is_empty() {
                    if !is_all_host_slices(&fresh_slices) {
                        hv.retain_slices(&fresh_slices);
                    } else {
                        hv.slices.clear();
                    }
                    self.reads
                        .mark_slices_shown(&hv.host, &fresh_slices, read.seq);
                    if hv.reachable {
                        self.reads.failed.remove(&hv.host);
                        self.record_shown_slice_vers(
                            &hv.host,
                            &fresh_slices,
                            &hv.bus_instance,
                            hv.host_ver,
                        );
                    }
                    if fresh_slices.contains(&Slice::Agents) {
                        self.messages.ingest_backlog(&hv.host, &hv.messages);
                    }
                    hosts.push(hv);
                } else {
                    // Something newer said this host's link dropped before it was ever shown:
                    // show it, as that says.
                    hv.reachable = false;
                    hv.error = "its link dropped".to_string();
                    hosts.push(hv);
                }
            }
            // A host this read didn't name stays (if still allowed) when either
            // a newer answer already recorded it or this was an opt-in-only
            // refresh (such as `[Slice::Roster]` or `[Slice::Practice]`), where
            // peers lacking that capability are legitimately omitted from the
            // reply.
            //
            // Assumptions for opt-in-only refreshes (not authoritative for host
            // membership):
            // 1. Callers also want at least one non-opt-in host slice (such as
            //    `Slice::Agents`); a client wanting *only* opt-in slices never
            //    drops removed hosts.
            // 2. A host that later stops advertising an opt-in capability (or
            //    goes unreachable before a link-drop event) is omitted from
            //    opt-in-only replies and retains its previously loaded opt-in
            //    slice until a subsequent reply naming that slice, a non-opt-in
            //    refresh, or a link-drop event updates it.
            let opt_in_only = host_req.iter().all(|s| s.is_opt_in());
            for h in &self.view.hosts {
                if self.allows_host(&h.host)
                    && !hosts.iter().any(|k| k.host == h.host)
                    && (opt_in_only || !self.reads.fresh_all(&h.host, read.seq))
                {
                    hosts.push(h.clone());
                }
            }
            hosts
        } else {
            self.view.hosts.clone()
        };

        let mut tasks_host = self.view.tasks_host.clone();
        let mut tasks_error = self.view.tasks_error.clone();
        let mut decisions_error = self.view.decisions_error.clone();
        let mut tasks = self.view.tasks.clone();
        let mut decisions = self.view.decisions.clone();

        if wants_tasks && self.reads.fresh_fleet(Slice::Tasks, read.seq) {
            self.reads.fleet_shown.insert(Slice::Tasks, read.seq);
            if view.tasks_error.is_empty() {
                let mut merged = Vec::with_capacity(view.tasks.len());
                for row in view.tasks {
                    if self
                        .reads
                        .item_newer_than(ItemKind::Task, &row.id, read.seq)
                        && let Some(newer) = self.view.tasks.iter().find(|t| t.id == row.id)
                    {
                        merged.push(newer.clone());
                    } else {
                        merged.push(row);
                    }
                }
                // Preserve a newly created task whose single-item read landed newer than this read.
                for existing in &self.view.tasks {
                    if self
                        .reads
                        .item_newer_than(ItemKind::Task, &existing.id, read.seq)
                        && !merged.iter().any(|t| t.id == existing.id)
                    {
                        merged.push(existing.clone());
                    }
                }
                tasks = merged;
                tasks_error.clear();
                if !view.tasks_host.is_empty() || decisions_error.is_empty() {
                    tasks_host = view.tasks_host.clone();
                }
                for th in tasks_host
                    .split(',')
                    .map(str::trim)
                    .filter(|h| !h.is_empty())
                {
                    if let Some((inst, ver)) = view_host_vers.get(th) {
                        self.record_shown_slice_vers(th, &[Slice::Tasks], inst, *ver);
                    }
                }
                self.task_details
                    .retain(|id, d| tasks.iter().any(|t| t.id == *id && *t == d.item));
            } else {
                // Keep existing rows marked stale beside the error.
                tasks_error = view.tasks_error.clone();
                if !view.tasks_host.is_empty() {
                    tasks_host = view.tasks_host.clone();
                }
            }
        }
        if wants_decisions && self.reads.fresh_fleet(Slice::Decisions, read.seq) {
            self.reads.fleet_shown.insert(Slice::Decisions, read.seq);
            // An older agent binary may only populate `tasks_error` when the shared store fails.
            let dec_err = if !view.decisions_error.is_empty() {
                view.decisions_error.clone()
            } else if !wants_tasks && !view.tasks_error.is_empty() {
                view.tasks_error.clone()
            } else {
                String::new()
            };
            if dec_err.is_empty() {
                let mut merged = Vec::with_capacity(view.decisions.len());
                for row in view.decisions {
                    if self
                        .reads
                        .item_newer_than(ItemKind::Decision, &row.id, read.seq)
                        && let Some(newer) = self.view.decisions.iter().find(|d| d.id == row.id)
                    {
                        merged.push(newer.clone());
                    } else {
                        merged.push(row);
                    }
                }
                for existing in &self.view.decisions {
                    if self
                        .reads
                        .item_newer_than(ItemKind::Decision, &existing.id, read.seq)
                        && !merged.iter().any(|d| d.id == existing.id)
                    {
                        merged.push(existing.clone());
                    }
                }
                decisions = merged;
                decisions_error.clear();
                if !view.tasks_host.is_empty() || tasks_error.is_empty() {
                    tasks_host = view.tasks_host.clone();
                }
                for th in tasks_host
                    .split(',')
                    .map(str::trim)
                    .filter(|h| !h.is_empty())
                {
                    if let Some((inst, ver)) = view_host_vers.get(th) {
                        self.record_shown_slice_vers(th, &[Slice::Decisions], inst, *ver);
                    }
                }
                self.decision_details
                    .retain(|id, d| decisions.iter().any(|x| x.id == *id && *x == d.decision));
            } else {
                // Keep existing rows marked stale beside the error.
                decisions_error = dec_err;
                if !view.tasks_host.is_empty() {
                    tasks_host = view.tasks_host.clone();
                }
            }
        }

        let done_slices = if is_all_slices(&read.slices) {
            &Slice::ALL[..]
        } else {
            &read.slices
        };
        for &s in done_slices {
            if self.wanted_slices.contains(&s) {
                self.loaded_slices.insert(s);
            }
        }
        let stage_display = view.stage_display.or(self.view.stage_display);
        self.view = View {
            at: view.at,
            host: if view.host.is_empty() {
                self.view.host.clone()
            } else {
                view.host
            },
            hosts,
            tasks_host,
            tasks_error,
            decisions_error,
            stage_display,
            tasks,
            decisions,
        };
        self.has_view = true;
        self.read_at = Some(now);
        self.load_error = None;
        self.reindex();
        let restart_eff = if self.follow && self.follow_hosts() != follow_before {
            Effect::RestartFollow {
                hosts: self.follow_hosts(),
            }
        } else {
            Effect::None
        };
        if let Effect::Refresh {
            slices: next_slices,
            fresh,
        } = self.full_again()
        {
            let covered: BTreeSet<Slice> = if is_all_slices(&next_slices) {
                Slice::ALL.into_iter().collect()
            } else {
                next_slices.iter().copied().collect()
            };
            self.reads.stale.retain(|_, ss| {
                ss.retain(|s| !covered.contains(s));
                !ss.is_empty()
            });
            if covered.contains(&Slice::Agents) {
                self.reads.stale_departed.clear();
            }
            self.reads
                .items_stale
                .retain(|(kind, _)| !covered.contains(&kind.slice()));
            let fleet_needed = if self.follow {
                self.came_up_fleet_slices(&was_live_hosts, had_view, &read.slices)
            } else {
                Vec::new()
            };
            let host_covered = self
                .wanted_slices
                .iter()
                .filter(|s| s.is_host())
                .all(|s| covered.contains(s));
            let fleet_covered = fleet_needed.iter().all(|s| covered.contains(s));
            if host_covered && fleet_covered {
                self.reads.came_up.clear();
            }
            let items_eff = if self.follow {
                self.drain_stale_items()
            } else {
                Effect::None
            };
            return Effect::combine(
                restart_eff,
                Effect::combine(
                    Effect::Refresh {
                        slices: next_slices,
                        fresh,
                    },
                    items_eff,
                ),
            );
        }
        if !self.follow {
            return Effect::None;
        }
        let fleet_up = self.came_up_fleet_slices(&was_live_hosts, had_view, &read.slices);
        let mut again: BTreeMap<String, BTreeSet<Slice>> = std::mem::take(&mut self.reads.stale);
        let mut again_departed: BTreeSet<String> = std::mem::take(&mut self.reads.stale_departed);
        let wanted_host = host_slices(&self.wanted_slices_vec());
        for h in std::mem::take(&mut self.reads.came_up) {
            if self.allows_host(&h)
                && !self.view.hosts.iter().any(|v| v.host == h && v.reachable)
                && !wanted_host.is_empty()
            {
                again
                    .entry(h.clone())
                    .or_default()
                    .extend(wanted_host.iter().copied());
                if wanted_host.contains(&Slice::Agents) {
                    again_departed.insert(h);
                }
            }
        }
        let read_has_sessions =
            is_all_slices(&read.slices) || read.slices.contains(&Slice::Sessions);
        if self.wanted_slices.contains(&Slice::Sessions) && read_has_sessions {
            for h in &self.view.hosts {
                if h.reachable
                    && !self.reads.failed.contains(&h.host)
                    && self.reads.counting(&h.host, h.usage_pending)
                {
                    again
                        .entry(h.host.clone())
                        .or_default()
                        .insert(Slice::Sessions);
                }
            }
        }
        // Drain unsatisfied pending per-slice backstop refreshes (host slices
        // whose host already has an in-flight read remain queued for
        // `read_again`; fleet slices merge into `fleet_eff` below).
        let mut pending_by_host: BTreeMap<String, BTreeSet<Slice>> = BTreeMap::new();
        let host_pending_keys: Vec<(String, Slice)> = self
            .reads
            .pending_slice_vers
            .keys()
            .filter(|(_, s)| s.is_host())
            .cloned()
            .collect();
        for key in host_pending_keys {
            if let Some((inst, ver)) = self.reads.pending_slice_vers.remove(&key)
                && self.allows_host(&key.0)
                && !self.reads.failed.contains(&key.0)
                && self.wanted_slices.contains(&key.1)
                && !self.slice_ver_already_shown(&key.0, key.1, &inst, ver)
            {
                if self.reads.hosts.contains_key(&key.0) {
                    self.reads.pending_slice_vers.insert(key, (inst, ver));
                } else {
                    pending_by_host.entry(key.0).or_default().insert(key.1);
                }
            }
        }
        let mut fleet_pending = BTreeSet::new();
        let fleet_pending_keys: Vec<(String, Slice)> = self
            .reads
            .pending_slice_vers
            .keys()
            .filter(|(_, s)| !s.is_host())
            .cloned()
            .collect();
        for key in fleet_pending_keys {
            if let Some((inst, ver)) = self.reads.pending_slice_vers.remove(&key)
                && self.wanted_slices.contains(&key.1)
                && !self.slice_ver_already_shown(&key.0, key.1, &inst, ver)
            {
                fleet_pending.insert(key.1);
            }
        }
        let mut start = Vec::new();
        for (h, mut ss) in again {
            if !self.allows_host(&h) {
                continue;
            }
            if let Some(extra) = pending_by_host.remove(&h) {
                ss.extend(extra);
            }
            let ss: Vec<Slice> = ss
                .into_iter()
                .filter(|s| s.is_host() && self.wanted_slices.contains(s))
                .collect();
            if ss.is_empty() {
                continue;
            }
            let dep = ss.contains(&Slice::Agents) && again_departed.contains(&h);
            if self.reads.hosts.contains_key(&h) {
                // Its own read is running: read once more when that one's in.
                self.reads.mark_stale(&h, &ss);
                if dep {
                    self.reads.stale_departed.insert(h);
                }
            } else {
                start.push(self.start_host_read(&h, &ss, dep));
            }
        }
        for (h, ss) in pending_by_host {
            let slices = canonical_slices(ss);
            if slices.is_empty() {
                continue;
            }
            let mut r = self.start_host_read(&h, &slices, false);
            r.fresh = false;
            start.push(r);
        }
        let host_eff = if start.is_empty() {
            Effect::None
        } else {
            Effect::ReadHosts(start)
        };
        let fleet_fresh = !fleet_up.is_empty();
        let mut fleet_all: BTreeSet<Slice> = fleet_up.into_iter().collect();
        fleet_all.extend(fleet_pending);
        let fleet_slices: Vec<Slice> = fleet_all.into_iter().collect();
        let fleet_eff = if fleet_slices.is_empty() {
            Effect::None
        } else {
            let eff = self.refresh_slices_wanted(&fleet_slices, fleet_fresh);
            if let Effect::Refresh { slices, .. } = &eff {
                self.reads
                    .items_stale
                    .retain(|(kind, _)| !slices.contains(&kind.slice()));
            }
            eff
        };
        let item_eff = self.drain_stale_items();
        Effect::combine(
            restart_eff,
            Effect::combine(Effect::combine(host_eff, fleet_eff), item_eff),
        )
    }

    fn is_tasks_host(&self, host: &str) -> bool {
        self.view
            .tasks_host
            .split(',')
            .map(str::trim)
            .any(|h| !h.is_empty() && h == host)
    }

    fn needs_fleet_refresh_on_up(&self, host: &str, shown_live: bool) -> bool {
        if !self.has_view {
            return false;
        }
        if !self.view.tasks_error.is_empty()
            || !self.view.decisions_error.is_empty()
            || self.view.tasks_host.is_empty()
        {
            return true;
        }
        !shown_live && self.is_tasks_host(host)
    }

    fn came_up_fleet_slices(
        &self,
        was_live_hosts: &BTreeSet<String>,
        had_view: bool,
        just_read: &[Slice],
    ) -> Vec<Slice> {
        let mut need = BTreeSet::new();
        for h in &self.reads.came_up {
            if !self.view.tasks_error.is_empty()
                || !self.view.decisions_error.is_empty()
                || self.view.tasks_host.is_empty()
            {
                need.extend(Slice::FLEET_ALL);
                break;
            }
            if !self.is_tasks_host(h) {
                continue;
            }
            let shown_unreachable = self.view.hosts.iter().any(|v| v.host == *h && !v.reachable);
            let shown_live = self.view.hosts.iter().any(|v| v.host == *h && v.reachable);
            for fs in Slice::FLEET_ALL {
                let fs_just_read = is_all_slices(just_read) || just_read.contains(&fs);
                if shown_unreachable
                    || (!fs_just_read && (!shown_live || (had_view && !was_live_hosts.contains(h))))
                {
                    need.insert(fs);
                }
            }
        }
        need.into_iter()
            .filter(|s| self.wanted_slices.contains(s))
            .collect()
    }

    fn full_again(&mut self) -> Effect {
        let queued = std::mem::take(&mut self.reads.full_again);
        let fresh = std::mem::take(&mut self.reads.full_again_fresh);
        let slices: Vec<Slice> = queued
            .into_iter()
            .filter(|s| self.wanted_slices.contains(s))
            .collect();
        if slices.is_empty() {
            Effect::None
        } else {
            Effect::Refresh { slices, fresh }
        }
    }

    /// A host's own read is in: its fresh slices merge into that host's slot in the view,
    /// leaving other slices untouched. Before a whole view is in there is nothing to put it
    /// in (and no knowing which host is this one), so it waits for that.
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
        if !self.has_view || !self.allows_host(host) {
            return Effect::None;
        }
        match answer {
            Ok(view) => {
                let mut counting = false;
                let at = view.at;
                for mut hv in view.hosts.into_iter().filter(|h| h.host == host) {
                    let slices = effective_host_slices(&read.slices, &hv.slices);
                    let fresh_slices: Vec<Slice> = slices
                        .iter()
                        .copied()
                        .filter(|&s| self.reads.fresh_slice(host, s, read.seq))
                        .collect();
                    if fresh_slices.is_empty() {
                        continue;
                    }
                    self.reads.mark_slices_shown(host, &fresh_slices, read.seq);
                    self.reads.failed.remove(host);
                    self.record_shown_slice_vers(
                        host,
                        &fresh_slices,
                        &hv.bus_instance,
                        hv.host_ver,
                    );
                    if self.follow
                        && self.wanted_slices.contains(&Slice::Sessions)
                        && fresh_slices.contains(&Slice::Sessions)
                    {
                        counting = self.reads.counting(host, hv.usage_pending);
                    }
                    let messages_to_ingest = if fresh_slices.contains(&Slice::Agents) {
                        Some(hv.messages.clone())
                    } else {
                        None
                    };
                    let prev_rubbing = if fresh_slices.contains(&Slice::Practice) {
                        self.view
                            .hosts
                            .iter()
                            .find(|h| h.host == host)
                            .and_then(|h| h.practice.as_ref())
                            .map(|p| p.rubbing.clone())
                    } else {
                        None
                    };
                    match self.view.hosts.iter_mut().find(|h| h.host == host) {
                        Some(slot) => merge_host_slices(slot, hv, &fresh_slices, read.departed),
                        None => {
                            if !is_all_host_slices(&fresh_slices) {
                                hv.retain_slices(&fresh_slices);
                            } else {
                                hv.slices.clear();
                            }
                            self.view.hosts.push(hv);
                        }
                    }
                    if fresh_slices.contains(&Slice::Practice) {
                        self.refold_practice_rubbing(prev_rubbing.as_deref());
                    } else if fresh_slices.contains(&Slice::Friction) {
                        self.refold_host_friction_into_practice(host);
                    }
                    if let Some(msgs) = messages_to_ingest {
                        self.messages.ingest_backlog(host, &msgs);
                    }
                    // The Data page's "read … ago" and the status bar agree.
                    self.view.at = at.clone();
                    self.read_at = Some(now);
                    self.reindex();
                }
                if counting {
                    self.reads.mark_stale(host, &[Slice::Sessions]);
                }
                if !self.follow {
                    return Effect::None;
                }
                self.read_again(host)
            }
            Err(e) => {
                // This host's error, on this host: the rest of the view stands, and nothing
                // reads it again until its link comes up, the whole view is read, or a
                // person refreshes.
                if !self.reads.fresh_any(host, &read.slices, read.seq) {
                    // Something newer already answered: this failure says nothing now.
                    return if self.follow {
                        self.read_again(host)
                    } else {
                        Effect::None
                    };
                }
                if !is_all_host_slices(&read.slices) && !read.slices.contains(&Slice::Agents) {
                    // A read of a few slices without agents (usage, once a minute; friction;
                    // history) failing says little about the host's link: one transient
                    // timeout mustn't blank it. What it shows stays, and the next change
                    // (or one queued meanwhile) reads it again.
                    return if self.follow {
                        self.read_again(host)
                    } else {
                        Effect::None
                    };
                }
                self.reads.mark_slices_shown(host, &read.slices, read.seq);
                if let Some(h) = self.view.hosts.iter_mut().find(|h| h.host == host) {
                    h.reachable = false;
                    h.error = e;
                    self.reindex();
                }
                self.reads.failed.insert(host.to_string());
                self.reads.stale.remove(host);
                self.reads.stale_departed.remove(host);
                self.reads
                    .pending_slice_vers
                    .retain(|(h, s), _| !(h == host && s.is_host()));
                if self.follow {
                    self.drain_stale_items()
                } else {
                    Effect::None
                }
            }
        }
    }

    fn record_shown_slice_vers(
        &mut self,
        host: &str,
        slices: &[Slice],
        bus_instance: &str,
        host_ver: u64,
    ) {
        if bus_instance.is_empty() || host_ver == 0 {
            return;
        }
        for &slice in slices {
            let key = (host.to_string(), slice);
            match self.reads.slice_vers.get_mut(&key) {
                Some((inst, ver)) if inst == bus_instance => {
                    if host_ver > *ver {
                        *ver = host_ver;
                    }
                }
                _ => {
                    self.reads
                        .slice_vers
                        .insert(key.clone(), (bus_instance.to_string(), host_ver));
                }
            }
            if let Some((p_inst, p_ver)) = self.reads.pending_slice_vers.get(&key)
                && p_inst == bus_instance
                && *p_ver > 0
                && host_ver >= *p_ver
            {
                self.reads.pending_slice_vers.remove(&key);
            }
        }
    }

    fn slice_ver_already_shown(
        &self,
        host: &str,
        slice: Slice,
        bus_instance: &str,
        host_ver: u64,
    ) -> bool {
        if bus_instance.is_empty() || host_ver == 0 {
            return false;
        }
        self.reads
            .slice_vers
            .get(&(host.to_string(), slice))
            .is_some_and(|(inst, shown)| inst == bus_instance && *shown >= host_ver)
    }

    fn record_pending_slice_ver(
        &mut self,
        host: &str,
        slice: Slice,
        bus_instance: &str,
        host_ver: u64,
    ) {
        let key = (host.to_string(), slice);
        let entry = self
            .reads
            .pending_slice_vers
            .entry(key)
            .or_insert_with(|| (bus_instance.to_string(), host_ver));
        if entry.0 != bus_instance || host_ver > entry.1 {
            *entry = (bus_instance.to_string(), host_ver);
        }
    }

    /// Preserves or recomputes non-store-host rubbing cites inside the store
    /// host's `PracticeView.rubbing` after a single-host `Slice::Practice`
    /// refresh so leaf-host friction counts are never overwritten by a hub-only
    /// reply (Neon M1).
    fn refold_practice_rubbing(&mut self, prev_rubbing: Option<&[agent_manage::PracticeRubbing]>) {
        let Some(store_idx) = self.view.hosts.iter().position(|h| h.practice.is_some()) else {
            return;
        };
        let store_host = self.view.hosts[store_idx].host.clone();
        let mut by_path: std::collections::BTreeMap<String, Vec<agent_manage::FrictionCite>> =
            std::collections::BTreeMap::new();

        // Keep all cites from the incoming reply first (always fresh for store_host;
        // also fresh for peers if this came from a fleet-assembled view).
        let incoming_hosts: BTreeSet<String> = {
            let mut hs = BTreeSet::new();
            if let Some(p) = self.view.hosts[store_idx].practice.as_ref() {
                for r in &p.rubbing {
                    for c in &r.items {
                        hs.insert(c.host.to_ascii_lowercase());
                        by_path.entry(r.path.clone()).or_default().push(c.clone());
                    }
                }
            }
            hs
        };

        // For every peer host: if we already have its Friction slice loaded,
        // replace its cites with its exact current open friction; otherwise
        // preserve any previous cites for that peer if the incoming reply didn't
        // include peer cites.
        let mut loaded_peers: BTreeSet<String> = BTreeSet::new();
        let mut loaded_cites: Vec<(String, agent_manage::FrictionCite)> = Vec::new();
        for h in &self.view.hosts {
            if h.host.eq_ignore_ascii_case(&store_host) || !h.has_slice(Slice::Friction) {
                continue;
            }
            loaded_peers.insert(h.host.to_ascii_lowercase());
            for f in &h.friction {
                let path = f.practice_path.trim();
                if path.is_empty() || !matches!(f.status.as_str(), "open" | "accepted") {
                    continue;
                }
                loaded_cites.push((
                    path.to_string(),
                    agent_manage::FrictionCite {
                        id: f.id,
                        host: h.host.clone(),
                        summary: f.summary.clone(),
                        status: f.status.clone(),
                        votes: f.votes,
                    },
                ));
            }
        }
        if !loaded_peers.is_empty() {
            for items in by_path.values_mut() {
                items.retain(|c| !loaded_peers.contains(&c.host.to_ascii_lowercase()));
            }
            for (path, cite) in loaded_cites {
                by_path.entry(path).or_default().push(cite);
            }
        }
        if let Some(prev) = prev_rubbing {
            for r in prev {
                for c in &r.items {
                    let h_low = c.host.to_ascii_lowercase();
                    if c.host.eq_ignore_ascii_case(&store_host)
                        || loaded_peers.contains(&h_low)
                        || incoming_hosts.contains(&h_low)
                    {
                        continue;
                    }
                    let list = by_path.entry(r.path.clone()).or_default();
                    if !list
                        .iter()
                        .any(|x| x.id == c.id && x.host.eq_ignore_ascii_case(&c.host))
                    {
                        list.push(c.clone());
                    }
                }
            }
        }

        if let Some(p) = self.view.hosts[store_idx].practice.as_mut() {
            p.rubbing = by_path
                .into_iter()
                .filter_map(|(path, mut items)| {
                    if items.is_empty() {
                        return None;
                    }
                    items.sort_by(|a, b| b.votes.cmp(&a.votes).then_with(|| b.id.cmp(&a.id)));
                    Some(agent_manage::PracticeRubbing {
                        path,
                        open: items.len() as u64,
                        items,
                    })
                })
                .collect();
        }
    }

    /// Updates `host`'s friction contribution inside the store host's
    /// `PracticeView.rubbing` after a single-host `Slice::Friction` merge.
    fn refold_host_friction_into_practice(&mut self, host: &str) {
        let Some(store_idx) = self.view.hosts.iter().position(|h| h.practice.is_some()) else {
            return;
        };
        let Some(src_idx) = self
            .view
            .hosts
            .iter()
            .position(|h| h.host.eq_ignore_ascii_case(host))
        else {
            return;
        };
        if !self.view.hosts[src_idx].has_slice(Slice::Friction) {
            return;
        }
        let fresh_cites: Vec<(String, agent_manage::FrictionCite)> = self.view.hosts[src_idx]
            .friction
            .iter()
            .filter_map(|f| {
                let path = f.practice_path.trim();
                if path.is_empty() || !matches!(f.status.as_str(), "open" | "accepted") {
                    return None;
                }
                Some((
                    path.to_string(),
                    agent_manage::FrictionCite {
                        id: f.id,
                        host: self.view.hosts[src_idx].host.clone(),
                        summary: f.summary.clone(),
                        status: f.status.clone(),
                        votes: f.votes,
                    },
                ))
            })
            .collect();

        let Some(p) = self.view.hosts[store_idx].practice.as_mut() else {
            return;
        };
        let mut by_path: std::collections::BTreeMap<String, Vec<agent_manage::FrictionCite>> =
            std::collections::BTreeMap::new();
        for r in std::mem::take(&mut p.rubbing) {
            let kept: Vec<_> = r
                .items
                .into_iter()
                .filter(|c| !c.host.eq_ignore_ascii_case(host))
                .collect();
            if !kept.is_empty() {
                by_path.insert(r.path, kept);
            }
        }
        for (path, cite) in fresh_cites {
            by_path.entry(path).or_default().push(cite);
        }
        p.rubbing = by_path
            .into_iter()
            .map(|(path, mut items)| {
                items.sort_by(|a, b| b.votes.cmp(&a.votes).then_with(|| b.id.cmp(&a.id)));
                agent_manage::PracticeRubbing {
                    path,
                    open: items.len() as u64,
                    items,
                }
            })
            .collect();
    }

    fn read_host_versioned(
        &mut self,
        host: &str,
        slices: &[Slice],
        bus_instance: &str,
        host_ver: u64,
    ) -> Effect {
        if !self.has_view || !self.allows_host(host) || self.reads.failed.contains(host) {
            return Effect::None;
        }
        let stamped = !bus_instance.is_empty() && host_ver > 0;
        let wanted: Vec<Slice> = canonical_slices(slices.iter().copied().filter(|s| {
            s.is_host()
                && self.wanted_slices.contains(s)
                && (!stamped || !self.slice_ver_already_shown(host, *s, bus_instance, host_ver))
        }));
        if wanted.is_empty() {
            return Effect::None;
        }
        if self.reads.full.is_some() || self.reads.hosts.contains_key(host) {
            if stamped {
                for &s in &wanted {
                    self.record_pending_slice_ver(host, s, bus_instance, host_ver);
                }
            } else {
                self.reads.mark_stale(host, &wanted);
            }
            return Effect::None;
        }
        let mut read = self.start_host_read(host, &wanted, false);
        if stamped {
            // Own-host version-funnel bumps already invalidated OP_MANAGE's
            // reply cache before emitting the stamped event; keep `fresh = false`
            // so coalesced reads can reuse cached replies instead of forcing
            // redundant rebuilds.
            read.fresh = false;
        }
        Effect::ReadHosts(vec![read])
    }

    fn refresh_fleet_slices_versioned(
        &mut self,
        host: &str,
        slices: &[Slice],
        bus_instance: &str,
        host_ver: u64,
    ) -> Effect {
        if !self.has_view {
            return Effect::None;
        }
        let stamped = !bus_instance.is_empty() && host_ver > 0;
        let needed: Vec<Slice> = canonical_slices(slices.iter().copied().filter(|s| {
            !s.is_host()
                && self.wanted_slices.contains(s)
                && (!stamped || !self.slice_ver_already_shown(host, *s, bus_instance, host_ver))
        }));
        if needed.is_empty() {
            return Effect::None;
        }
        if stamped && self.reads.full.is_some() {
            for &s in &needed {
                self.record_pending_slice_ver(host, s, bus_instance, host_ver);
            }
            return Effect::None;
        }
        self.refresh_slices_wanted(&needed, !stamped)
    }

    fn take_unsatisfied_pending_host_slices(&mut self, host: &str) -> Vec<Slice> {
        let keys: Vec<(String, Slice)> = self
            .reads
            .pending_slice_vers
            .keys()
            .filter(|(h, s)| h == host && s.is_host())
            .cloned()
            .collect();
        let mut out = Vec::new();
        for key in keys {
            if let Some((inst, ver)) = self.reads.pending_slice_vers.remove(&key)
                && self.wanted_slices.contains(&key.1)
                && !self.slice_ver_already_shown(host, key.1, &inst, ver)
            {
                out.push(key.1);
            }
        }
        canonical_slices(out)
    }

    fn read_again(&mut self, host: &str) -> Effect {
        let stale = self.reads.stale.remove(host);
        let dep = self.reads.stale_departed.remove(host);
        let pending = self.take_unsatisfied_pending_host_slices(host);

        let host_eff =
            if !self.has_view || !self.allows_host(host) || self.reads.failed.contains(host) {
                Effect::None
            } else {
                let mut merged = BTreeSet::new();
                let mut has_stale = false;
                if let Some(ss) = stale {
                    for s in ss {
                        if s.is_host() && self.wanted_slices.contains(&s) {
                            merged.insert(s);
                            has_stale = true;
                        }
                    }
                }
                for s in pending {
                    merged.insert(s);
                }
                if merged.is_empty() {
                    Effect::None
                } else {
                    let slices = canonical_slices(merged);
                    let dep = dep && slices.contains(&Slice::Agents);
                    let mut read = self.start_host_read(host, &slices, dep);
                    if !has_stale {
                        read.fresh = false;
                    }
                    Effect::ReadHosts(vec![read])
                }
            };
        Effect::combine(host_eff, self.drain_stale_items())
    }

    fn start_host_read(&mut self, host: &str, slices: &[Slice], departed: bool) -> HostRead {
        let slices = if is_all_host_slices(slices) {
            Slice::HOST_ALL.to_vec()
        } else {
            host_slices(slices)
        };
        let seq = self.reads.next();
        self.reads.hosts.insert(host.to_string(), seq);
        HostRead {
            host: host.to_string(),
            seq,
            slices,
            fresh: true,
            departed,
        }
    }

    /// Reads the wanted host-level subset of `slices` from `host` now, or once the read
    /// already covering it is in; not a host outside `self.hosts` or whose own read failed.
    fn read_host(&mut self, host: &str, slices: &[Slice]) -> Effect {
        self.read_host_opts(host, slices, false)
    }

    fn read_host_opts(&mut self, host: &str, slices: &[Slice], departed: bool) -> Effect {
        // Before any whole view (the first read failed) a host's answer has nowhere to go:
        // a person's refresh reads everything.
        if !self.has_view || !self.allows_host(host) || self.reads.failed.contains(host) {
            return Effect::None;
        }
        let wanted: Vec<Slice> = if slices.is_empty() {
            host_slices(&self.wanted_slices_vec())
        } else {
            canonical_slices(
                slices
                    .iter()
                    .copied()
                    .filter(|s| s.is_host() && self.wanted_slices.contains(s)),
            )
        };
        if wanted.is_empty() {
            return Effect::None;
        }
        let dep = departed && wanted.contains(&Slice::Agents);
        if self.reads.full.is_some() || self.reads.hosts.contains_key(host) {
            self.reads.mark_stale(host, &wanted);
            if dep {
                self.reads.stale_departed.insert(host.to_string());
            }
            return Effect::None;
        }
        Effect::ReadHosts(vec![self.start_host_read(host, &wanted, dep)])
    }

    fn start_item_read(&mut self, kind: ItemKind, id: &str) -> ItemRead {
        let seq = self.reads.next();
        self.reads
            .items_in_flight
            .insert((kind, id.to_string()), seq);
        ItemRead {
            seq,
            kind,
            id: id.to_string(),
        }
    }

    /// Re-reads one task or decision (`agent task/decide show --json -- <id>`), or queues it
    /// in `items_stale` if a read of that same item is already running. Rejects malformed ids
    /// and falls back to one fleet slice refresh when concurrent or queued item reads exceed
    /// [`MAX_IN_FLIGHT_ITEM_READS`].
    ///
    /// A whole-view read running meanwhile doesn't hold it: that read waits for its slowest
    /// host, and the item comes from the task store alone. Their answers can land in either
    /// order: the newer read wins ([`Reads::fresh_item`] drops an item read older than the
    /// slice's last whole read, and a whole read keeps rows an item read answered after it
    /// started).
    fn read_item(&mut self, kind: ItemKind, id: &str) -> Effect {
        let id = id.trim();
        if !is_valid_item_id(kind, id) {
            return Effect::None;
        }
        let key = (kind, id.to_string());
        if self.reads.items_in_flight.contains_key(&key) {
            if !self.reads.items_stale.contains(&key) {
                let queued_for_kind = self
                    .reads
                    .items_stale
                    .iter()
                    .filter(|(k, _)| *k == kind)
                    .count();
                if queued_for_kind >= MAX_IN_FLIGHT_ITEM_READS {
                    self.reads.items_stale.retain(|(k, _)| *k != kind);
                    return self.refresh_slices_wanted(&[kind.slice()], true);
                }
                self.reads.items_stale.insert(key);
            }
            return Effect::None;
        }
        if self.reads.items_in_flight.len() >= MAX_IN_FLIGHT_ITEM_READS {
            self.reads.items_stale.retain(|(k, _)| *k != kind);
            return self.refresh_slices_wanted(&[kind.slice()], true);
        }
        Effect::ReadItems(vec![self.start_item_read(kind, id)])
    }

    fn drain_stale_items(&mut self) -> Effect {
        if !self.follow || self.reads.items_stale.is_empty() {
            return Effect::None;
        }
        let queued: Vec<(ItemKind, String)> = std::mem::take(&mut self.reads.items_stale)
            .into_iter()
            .collect();
        let mut by_kind: BTreeMap<ItemKind, Vec<String>> = BTreeMap::new();
        for (kind, id) in queued {
            if !self.wanted_slices.contains(&kind.slice()) || !is_valid_item_id(kind, &id) {
                continue;
            }
            if self.reads.items_in_flight.contains_key(&(kind, id.clone())) {
                self.reads.items_stale.insert((kind, id));
                continue;
            }
            by_kind.entry(kind).or_default().push(id);
        }
        let mut start = Vec::new();
        let mut fallback_slices = Vec::new();
        for (kind, ids) in by_kind {
            let remaining =
                MAX_IN_FLIGHT_ITEM_READS.saturating_sub(self.reads.items_in_flight.len());
            if ids.len() > remaining {
                self.reads.items_stale.retain(|(k, _)| *k != kind);
                fallback_slices.push(kind.slice());
            } else {
                for id in ids {
                    start.push(self.start_item_read(kind, &id));
                }
            }
        }
        let items_eff = if start.is_empty() {
            Effect::None
        } else {
            Effect::ReadItems(start)
        };
        let refresh_eff = if fallback_slices.is_empty() {
            Effect::None
        } else {
            self.refresh_slices_wanted(&fallback_slices, true)
        };
        Effect::combine(items_eff, refresh_eff)
    }

    /// A single-item read (`agent task show` / `agent decide show`) finished: upserts the
    /// row into `View::tasks` / `View::decisions` and caches its full detail unless a newer
    /// full-slice or item read already landed, or the returned `row.id` does not match the
    /// requested id. Never clears fleet-level `tasks_error` / `decisions_error`.
    pub fn item_read_done(
        &mut self,
        read: &ItemRead,
        answer: Result<ItemAnswer, String>,
        now: DateTime<Utc>,
    ) -> Effect {
        let key = (read.kind, read.id.clone());
        if self.reads.items_in_flight.get(&key) == Some(&read.seq) {
            self.reads.items_in_flight.remove(&key);
        }
        match (read.kind, answer) {
            (ItemKind::Task, Ok(ItemAnswer::Task(detail))) => {
                if detail.item.id == read.id
                    && self.reads.fresh_item(ItemKind::Task, &read.id, read.seq)
                {
                    self.reads.items_shown.insert(key.clone(), read.seq);
                    let row = detail.item.clone();
                    match self.view.tasks.iter_mut().find(|t| t.id == row.id) {
                        Some(slot) => *slot = row,
                        None => self.view.tasks.push(row),
                    }
                    self.task_details.insert(read.id.clone(), *detail);
                    self.task_detail_errors.remove(&read.id);
                    self.read_at = Some(now);
                    self.reindex();
                }
            }
            (ItemKind::Decision, Ok(ItemAnswer::Decision(detail))) => {
                if detail.decision.id == read.id
                    && self
                        .reads
                        .fresh_item(ItemKind::Decision, &read.id, read.seq)
                {
                    self.reads.items_shown.insert(key.clone(), read.seq);
                    let row = detail.decision.clone();
                    match self.view.decisions.iter_mut().find(|d| d.id == row.id) {
                        Some(slot) => *slot = row,
                        None => self.view.decisions.push(row),
                    }
                    self.decision_details.insert(read.id.clone(), *detail);
                    self.decision_detail_errors.remove(&read.id);
                    self.read_at = Some(now);
                    self.reindex();
                }
            }
            (_, Ok(_)) => {
                // Cross-kind mismatch: drop silently.
            }
            (_, Err(e)) => {
                if self.reads.fresh_item(read.kind, &read.id, read.seq) {
                    let msg = clean_line(&e);
                    match read.kind {
                        ItemKind::Task => {
                            self.task_detail_errors.insert(read.id.clone(), msg);
                        }
                        ItemKind::Decision => {
                            self.decision_detail_errors.insert(read.id.clone(), msg);
                        }
                    }
                }
                // Keep existing rows on transient errors and don't spin on stale retries
                // for this id, while still draining any other queued item refreshes.
                self.reads.items_stale.remove(&key);
                return if self.follow {
                    self.drain_stale_items()
                } else {
                    Effect::None
                };
            }
        }
        if !self.follow {
            return Effect::None;
        }
        self.drain_stale_items()
    }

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
            BusLine::Message(m) => {
                if !self.allows_host(m.host()) {
                    return Effect::None;
                }
                let delta: i64 = match self.messages.ingest_live(m.clone()) {
                    LiveIngest::Ignored => 0,
                    LiveIngest::Applied { prev_state } => match m.state.as_str() {
                        "held" if prev_state.is_none() => 1,
                        "delivered" | "unsent"
                            if matches!(prev_state.as_deref(), None | Some("held")) =>
                        {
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
                        && let Some(a) =
                            h.agents.iter_mut().find(|a| a.live && a.name == agent_name)
                    {
                        a.held = (a.held + delta).max(0);
                        self.agent_lines = agents::lines(&self.view, &self.agent_order);
                    }
                }
                Effect::None
            }
            BusLine::Status(e) => {
                if !self.allows_host(&e.host) {
                    return Effect::None;
                }
                let agents_wanted = self.wanted_slices.contains(&Slice::Agents);
                let mut reachable = false;
                let mut still_missing_session = false;
                let mut was_ended = false;
                let mut known = false;
                let mut session_updated = false;
                if let Some(host) = self.view.hosts.iter_mut().find(|h| h.host == e.host) {
                    reachable = host.reachable;
                    let mut sid = e.session_id.clone();
                    if let Some(a) = host.agents.iter_mut().find(|a| a.live && a.name == e.agent) {
                        was_ended = a.status == "ended";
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
                        if a.harness.is_empty()
                            && matches!(a.backend.as_str(), "claude" | "agy" | "kimi")
                        {
                            a.harness = a.backend.clone();
                        }
                        still_missing_session = a.session_id.is_empty();
                        if sid.is_empty() {
                            sid = a.session_id.clone();
                        }
                        known = true;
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
                            session_updated = true;
                        }
                    }
                }
                if known {
                    self.agent_lines = agents::lines(&self.view, &self.agent_order);
                }
                if session_updated {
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
                    if reachable && (e.in_place() || e.status == "waiting") {
                        return Effect::None;
                    }
                    return self.read_host(&e.host, &[Slice::Sessions]);
                }
                if known && reachable && !still_missing_session && !was_ended {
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
            } => {
                if !self.allows_host(host) || !self.wanted_slices.contains(&Slice::Sessions) {
                    return Effect::None;
                }
                if !session_id.is_empty()
                    && status != "ended"
                    && status != "waiting"
                    && matches!(event.as_str(), "UserPromptSubmit" | "Notification")
                    && let Some(h) = self
                        .view
                        .hosts
                        .iter_mut()
                        .find(|h| h.host == *host && h.reachable)
                    && let Some(s) = h
                        .sessions
                        .iter_mut()
                        .find(|s| s.session_id == *session_id && s.status != "ended")
                {
                    if !status.is_empty() {
                        s.status = status.clone();
                        s.end_reason.clear();
                        s.state = SessionState::Running;
                    }
                    self.refilter();
                    return Effect::None;
                }
                self.read_host(host, &[Slice::Sessions])
            }
            BusLine::Alive { host, up: false } => {
                if !self.allows_host(host) {
                    if self.is_tasks_host(host) {
                        self.reads.fleet_host_down.insert(host.clone());
                    }
                    return Effect::None;
                }
                // Outranks any read already running: its answer predates the drop.
                let seq = self.reads.next();
                self.reads.mark_slices_shown(host, &Slice::HOST_ALL, seq);
                self.reads
                    .mark_slices_shown(host, &[Slice::Practice, Slice::Roster], seq);
                self.reads.stale.remove(host);
                self.reads.stale_departed.remove(host);
                self.reads.came_up.remove(host);
                self.reads.slice_vers.retain(|(h, _), _| h != host);
                self.reads.pending_slice_vers.retain(|(h, _), _| h != host);
                if let Some(h) = self.view.hosts.iter_mut().find(|h| &h.host == host) {
                    h.reachable = false;
                    h.error = "its link dropped".to_string();
                    self.reindex();
                }
                Effect::None
            }
            BusLine::Alive { host, up: true } => {
                let allowed = self.allows_host(host);
                self.reads.failed.remove(host);
                if self.reads.full.is_some() {
                    if allowed
                        || self.is_tasks_host(host)
                        || !self.view.tasks_error.is_empty()
                        || !self.view.decisions_error.is_empty()
                        || self.view.tasks_host.is_empty()
                    {
                        self.reads.came_up.insert(host.clone());
                    }
                    return Effect::None;
                }
                let was_fleet_down = self.reads.fleet_host_down.remove(host);
                let shown_live = if allowed {
                    self.view
                        .hosts
                        .iter()
                        .any(|h| &h.host == host && h.reachable)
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
                    let eff = self.refresh_slices_wanted(&Slice::FLEET_ALL, true);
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
            BusLine::Agent {
                host,
                agent,
                change,
                ..
            } => {
                if !self.allows_host(host) {
                    return Effect::None;
                }
                if change == "removed"
                    && let Some(h) = self.view.hosts.iter_mut().find(|h| &h.host == host)
                    && let Some(a) = h.agents.iter_mut().find(|a| a.live && &a.name == agent)
                {
                    a.live = false;
                    a.attached = Some(false);
                    a.resumable = false;
                    self.agent_lines = agents::lines(&self.view, &self.agent_order);
                    if self
                        .selected_agent
                        .as_ref()
                        .is_some_and(|k| k.host == *host && k.name == *agent)
                    {
                        self.selected_agent = None;
                    }
                }
                self.read_host_opts(host, &[Slice::Agents, Slice::Sessions], change == "removed")
            }
            BusLine::Changed { host, what, id } => match what.as_str() {
                "agents" | "state" => {
                    self.read_host_versioned(host, &[Slice::Agents], bus_instance, host_ver)
                }
                "sessions" => {
                    self.read_host_versioned(host, &[Slice::Sessions], bus_instance, host_ver)
                }
                "friction" => {
                    if self.wanted_slices.contains(&Slice::Practice) {
                        let store_host = self
                            .view
                            .hosts
                            .iter()
                            .find(|h| h.practice.is_some())
                            .map(|h| h.host.clone());
                        if let Some(sh) = store_host
                            && !sh.eq_ignore_ascii_case(host)
                        {
                            if self.wanted_slices.contains(&Slice::Friction) {
                                // Reading `host`'s Friction slice refolds its cites into
                                // `store_host.practice.rubbing` in `host_read_done` without
                                // clobbering peer rubbing via a hub-only Practice read.
                                self.read_host_versioned(
                                    host,
                                    &[Slice::Friction],
                                    bus_instance,
                                    host_ver,
                                )
                            } else {
                                // Friction slice itself is not wanted: run a fleet Practice
                                // refresh so the server folds all hosts' friction into rubbing.
                                self.refresh_slices_wanted(&[Slice::Practice], true)
                            }
                        } else {
                            self.read_host_versioned(
                                host,
                                &[Slice::Friction, Slice::Practice],
                                bus_instance,
                                host_ver,
                            )
                        }
                    } else {
                        self.read_host_versioned(host, &[Slice::Friction], bus_instance, host_ver)
                    }
                }
                "practice" => {
                    let store_host = self
                        .view
                        .hosts
                        .iter()
                        .find(|h| h.practice.is_some())
                        .map(|h| h.host.clone());
                    if let Some(sh) = store_host
                        && !sh.eq_ignore_ascii_case(host)
                    {
                        // Two-host split (task store != practice store): a proposal event
                        // emitted by the task store host refreshes Slice::Practice on the
                        // practice store host.
                        self.read_host(&sh, &[Slice::Practice])
                    } else {
                        self.read_host_versioned(host, &[Slice::Practice], bus_instance, host_ver)
                    }
                }
                "roster" => {
                    self.read_host_versioned(host, &[Slice::Roster], bus_instance, host_ver)
                }
                "history" => self.read_host(host, &[Slice::History]),
                // llm-exp's usage widget rewrote that host's snapshot (`agent bus announce
                // usage`): read its usage slice alone, never the fleet.
                "usage" => self.read_host(host, &[Slice::Usage]),
                "tasks" => {
                    if !self.has_view || !self.wanted_slices.contains(&Slice::Tasks) {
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
                    }
                }
                "decisions" => {
                    if !self.has_view || !self.wanted_slices.contains(&Slice::Decisions) {
                        Effect::None
                    } else if id.is_empty() {
                        self.refresh_fleet_slices_versioned(
                            host,
                            &[Slice::Decisions],
                            bus_instance,
                            host_ver,
                        )
                    } else {
                        self.read_item(ItemKind::Decision, id)
                    }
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
                            &Slice::FLEET_ALL,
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
            },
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
        self.task_detail_errors
            .retain(|id, _| self.view.tasks.iter().any(|t| t.id == *id));
        self.decision_detail_errors
            .retain(|id, _| self.view.decisions.iter().any(|d| d.id == *id));
        if let Some(id) = &self.selected_task
            && tasks::find(&self.view, id).is_none()
        {
            self.selected_task = None;
            self.task_block_reason.clear();
        }
        if let Some(id) = &self.selected_decision
            && decisions::find(&self.view, id).is_none()
        {
            self.selected_decision = None;
            self.decision_option.clear();
            self.decision_answer_text.clear();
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
        self.redecisions();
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

    fn redecisions(&mut self) {
        self.decision_lines = decisions::lines(
            &self.view,
            self.decisions_show_answered,
            &self.decision_order,
        );
    }

    // --- sorting ---------------------------------------------------------------------

    /// A list's order, by column index (the header's left to right).
    pub fn order(&self, list: SortList) -> &dyn Orders {
        match list {
            SortList::Agents => &self.agent_order,
            SortList::Tasks => &self.task_order,
            SortList::Decisions => &self.decision_order,
            SortList::Sessions => &self.session_order,
            SortList::Friction => &self.friction_order,
            SortList::History => &self.history_order,
        }
    }

    fn order_mut(&mut self, list: SortList) -> &mut dyn Orders {
        match list {
            SortList::Agents => &mut self.agent_order,
            SortList::Tasks => &mut self.task_order,
            SortList::Decisions => &mut self.decision_order,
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
            SortList::Decisions => self.redecisions(),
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

    pub fn update_task_state(&mut self, target: &str, note: &str) -> Effect {
        let Some(i) = self.task() else {
            return Effect::None;
        };
        if target.trim() == "cancelled"
            && let Some(c) = commands::task_cancel_confirm(&self.view, i, note)
        {
            self.dialog = Some(Dialog::Confirm(c));
            return Effect::None;
        }
        self.action(commands::task_update_state(&self.view, i, target, note))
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

    // --- decisions -------------------------------------------------------------------

    pub fn set_decisions_show_answered(&mut self, on: bool) {
        self.decisions_show_answered = on;
        self.redecisions();
    }

    pub fn set_decision_option(&mut self, option: &str) {
        self.decision_option = option.to_string();
    }

    pub fn set_decision_answer_text(&mut self, text: &str) {
        self.decision_answer_text = text.to_string();
    }

    /// Selects the decision on line `i` and requests its full detail
    /// (`agent decide show --json`) if not cached yet. Clears any draft option and answer
    /// text when the selection changes.
    pub fn select_decision_line(&mut self, i: usize) -> Effect {
        let Some(&DecisionLine::Item { index }) = self.decision_lines.get(i) else {
            return Effect::None;
        };
        let id = self.view.decisions[index].id.clone();
        if self.selected_decision.as_deref() != Some(id.as_str()) {
            self.decision_option.clear();
            self.decision_answer_text.clear();
        }
        self.selected_decision = Some(id.clone());
        if self.decision_details.contains_key(&id) {
            return Effect::None;
        }
        self.read_item(ItemKind::Decision, &id)
    }

    /// The selected decision's index in `View::decisions`.
    pub fn decision(&self) -> Option<usize> {
        decisions::find(&self.view, self.selected_decision.as_deref()?)
    }

    /// Cached full `DecisionDetail` for the selected decision, if loaded.
    pub fn decision_detail(&self) -> Option<&DecisionDetail> {
        self.decision_details
            .get(self.selected_decision.as_deref()?)
    }

    /// Last failed `agent decide show` error for the selected decision, if any.
    pub fn decision_detail_error(&self) -> Option<&str> {
        self.decision_detail_errors
            .get(self.selected_decision.as_deref()?)
            .map(String::as_str)
    }

    pub fn decide_answer_offer(&self, option: &str, text: &str) -> Offer {
        match self.decision() {
            Some(i) => commands::decide_answer(&self.view, i, option, text),
            None => Offer::Off("select a decision".to_string()),
        }
    }

    /// Opens the CLI person-path confirmation dialog for answering the selected decision.
    pub fn answer_decision(&mut self, option: &str, text: &str) -> Effect {
        let Some(i) = self.decision() else {
            return Effect::None;
        };
        match commands::decide_answer(&self.view, i, option, text) {
            Offer::Ready(_) => {
                if let Some(c) = commands::decide_answer_confirm(&self.view, i, option, text) {
                    self.dialog = Some(Dialog::Confirm(c));
                }
                Effect::None
            }
            off => self.action(off),
        }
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
                if job.command.args.first().map(String::as_str) == Some("stage") {
                    if out.ok() {
                        self.view.stage_display = Some(true);
                    } else if out.text().contains("no_display") {
                        self.view.stage_display = Some(false);
                    }
                }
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
    use agent_manage::{FrictionRow, HostView, MessageLine, SessionState};

    fn model() -> Model {
        let mut m = Model::with_slices(Slice::ALL);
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
            tool: "Bash".into(),
            at: "2026-12-03T15:00:00-06:00".into(),
            ..Default::default()
        })
    }

    fn changed(host: &str, what: &str) -> BusLine {
        BusLine::Changed {
            host: host.into(),
            what: what.into(),
            id: String::new(),
        }
    }

    fn now() -> DateTime<Utc> {
        fixture::default_now()
    }

    /// A model whose whole view came in through a read, following all slices.
    fn following() -> Model {
        let mut m = Model::with_slices(Slice::ALL);
        let Effect::Refresh { slices, fresh } = m.start_follow() else {
            panic!("start_follow should request a refresh");
        };
        assert!(fresh, "start_follow refresh should bypass cache");
        let read = m.begin_refresh_with(&slices, fresh).expect("a read");
        assert_eq!(
            m.full_read_done(&read, Ok(quiet_view()), now()),
            Effect::None
        );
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
            Effect::Batch(items) => items.iter().flat_map(read_hosts).collect(),
            _ => Vec::new(),
        }
    }

    fn read_items(e: &Effect) -> Vec<ItemRead> {
        match e {
            Effect::ReadItems(r) => r.clone(),
            Effect::Batch(items) => items.iter().flat_map(read_items).collect(),
            _ => Vec::new(),
        }
    }

    fn refresh_effects(e: &Effect) -> Vec<(Vec<Slice>, bool)> {
        match e {
            Effect::Refresh { slices, fresh } => vec![(slices.clone(), *fresh)],
            Effect::Batch(items) => items.iter().flat_map(refresh_effects).collect(),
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
            (a.status.as_str(), a.detail.as_str(), a.tool.as_str()),
            ("processing", "Bash: ls", "Bash")
        );
        assert_eq!(
            a.end_reason, "",
            "an agent back at work is no longer ended (quit)"
        );
        assert_eq!(a.since, "2026-12-03T15:00:00-06:00");
        assert_eq!(a.status_at, "2026-12-03T15:00:00-06:00");
        assert_eq!(a.event, "PreToolUse");
        assert!(!m.reads.busy());
    }

    #[test]
    fn stop_and_session_start_read_wanted_slices_fresh_while_user_prompt_stays_in_place() {
        let mut m = following();
        let (host, agent) = first_agent(&m);
        let sid = agent_row(&m, &host, &agent).session_id.clone();
        assert!(!sid.is_empty());

        // UserPromptSubmit moves agent and session to processing in place without a host read.
        let prompt = BusLine::Status(crate::follow::StatusEvent {
            host: host.clone(),
            agent: agent.clone(),
            status: "processing".into(),
            event: "UserPromptSubmit".into(),
            at: "2026-12-04T10:01:00Z".into(),
            ..Default::default()
        });
        assert_eq!(m.on_bus(&prompt), Effect::None);
        assert_eq!(agent_row(&m, &host, &agent).status, "processing");
        assert_eq!(
            m.view
                .hosts
                .iter()
                .find(|h| h.host == host)
                .unwrap()
                .sessions
                .iter()
                .find(|s| s.session_id == sid)
                .unwrap()
                .status,
            "processing"
        );
        assert!(!m.reads.busy());

        // Stop updates agent/session status immediately AND triggers a fresh read of wanted slices
        // so turn-end token counts stay fresh.
        let stop = BusLine::Status(crate::follow::StatusEvent {
            host: host.clone(),
            agent: agent.clone(),
            status: "idle".into(),
            event: "Stop".into(),
            at: "2026-12-04T10:02:00Z".into(),
            ..Default::default()
        });
        let read = one_read(m.on_bus(&stop));
        assert_eq!(read.host, host);
        assert_eq!(read.slices, Slice::HOST_ALL.to_vec());
        assert!(read.fresh, "Stop read must bypass manage cache");
        let a = agent_row(&m, &host, &agent);
        assert_eq!((a.status.as_str(), a.event.as_str()), ("idle", "Stop"));
        assert_eq!(a.tool_input, "");
        assert_eq!(
            m.view
                .hosts
                .iter()
                .find(|h| h.host == host)
                .unwrap()
                .sessions
                .iter()
                .find(|s| s.session_id == sid)
                .unwrap()
                .status,
            "idle"
        );
        assert_eq!(
            m.host_read_done(&read, Ok(host_view(&host)), now()),
            Effect::None
        );

        // SessionStart updates session_id/transcript in place and reads only wanted slices (fresh).
        m.set_wanted_slices([Slice::Agents]);
        let start = BusLine::Status(crate::follow::StatusEvent {
            host: host.clone(),
            agent: agent.clone(),
            status: "idle".into(),
            event: "SessionStart".into(),
            session_id: "sess-fresh-1".into(),
            transcript: "/home/user/.claude/projects/shop/sess-fresh-1.jsonl".into(),
            at: "2026-12-04T10:03:00Z".into(),
            ..Default::default()
        });
        let read = one_read(m.on_bus(&start));
        assert_eq!(read.host, host);
        assert_eq!(read.slices, vec![Slice::Agents]);
        assert!(read.fresh, "SessionStart read must bypass manage cache");
        let a = agent_row(&m, &host, &agent);
        assert_eq!(a.session_id, "sess-fresh-1");
        assert_eq!(
            a.transcript,
            "/home/user/.claude/projects/shop/sess-fresh-1.jsonl"
        );
        assert_eq!(a.harness, "claude");
    }

    #[test]
    fn waiting_status_reads_agents_slice_fresh_and_leaving_waiting_clears_tool_input() {
        let mut m = following();
        let (host, agent) = first_agent(&m);
        let sid = agent_row(&m, &host, &agent).session_id.clone();

        // PermissionRequest / waiting reads only Slice::Agents (fresh) for redacted tool_input.
        let waiting = BusLine::Status(crate::follow::StatusEvent {
            host: host.clone(),
            agent: agent.clone(),
            status: "waiting".into(),
            event: "PermissionRequest".into(),
            tool: "Bash".into(),
            detail: "permission: Bash".into(),
            at: "2026-12-04T10:00:00Z".into(),
            ..Default::default()
        });
        let read = one_read(m.on_bus(&waiting));
        assert_eq!(read.host, host);
        assert_eq!(read.slices, vec![Slice::Agents]);
        assert!(read.fresh);
        assert_eq!(agent_row(&m, &host, &agent).status, "waiting");
        assert_eq!(
            m.view
                .hosts
                .iter()
                .find(|h| h.host == host)
                .unwrap()
                .sessions
                .iter()
                .find(|s| s.session_id == sid)
                .unwrap()
                .status,
            "waiting"
        );

        let mut hv = host_view(&host);
        hv.hosts[0].retain_slices(&[Slice::Agents]);
        hv.hosts[0]
            .agents
            .iter_mut()
            .find(|a| a.name == agent)
            .unwrap()
            .tool_input = r#"{"command":"echo [redacted: token]"}"#.into();
        assert_eq!(m.host_read_done(&read, Ok(hv), now()), Effect::None);
        assert!(
            agent_row(&m, &host, &agent)
                .tool_input
                .contains("[redacted:")
        );

        // Moving back to processing clears tool_input in place without another read.
        assert_eq!(m.on_bus(&status(&host, &agent, "PreToolUse")), Effect::None);
        assert_eq!(agent_row(&m, &host, &agent).tool_input, "");
    }

    #[test]
    fn held_count_follows_message_events_in_place() {
        let mut m = following();
        let (host, agent) = first_agent(&m);
        {
            let h = m.view.hosts.iter_mut().find(|h| h.host == host).unwrap();
            h.agents.iter_mut().find(|a| a.name == agent).unwrap().held = 0;
        }
        let mk = |id: i64, n: i64, state: &str, at: &str| {
            BusLine::Message(MessageLine {
                r#type: String::new(),
                id,
                msg: format!("{host}:{n}"),
                origin: host.clone(),
                from: format!("lead@{host}"),
                to: format!("{agent}@{host}"),
                at: agent_manage::Time::parse_rfc3339(at).unwrap(),
                state: state.into(),
                via: "local".into(),
                preview: "hi".into(),
            })
        };

        assert_eq!(
            m.on_bus(&mk(10, 1, "held", "2026-12-04T10:00:00Z")),
            Effect::None
        );
        assert_eq!(agent_row(&m, &host, &agent).held, 1);
        // Duplicate held event for the same msg does not double-count.
        assert_eq!(
            m.on_bus(&mk(10, 1, "held", "2026-12-04T10:00:00Z")),
            Effect::None
        );
        assert_eq!(agent_row(&m, &host, &agent).held, 1);

        assert_eq!(
            m.on_bus(&mk(11, 2, "held", "2026-12-04T10:00:01Z")),
            Effect::None
        );
        assert_eq!(agent_row(&m, &host, &agent).held, 2);

        // Delivering msg 1 decrements held; replaying delivered or older held does not change it.
        assert_eq!(
            m.on_bus(&mk(12, 1, "delivered", "2026-12-04T10:00:02Z")),
            Effect::None
        );
        assert_eq!(agent_row(&m, &host, &agent).held, 1);
        assert_eq!(
            m.on_bus(&mk(12, 1, "delivered", "2026-12-04T10:00:02Z")),
            Effect::None
        );
        assert_eq!(agent_row(&m, &host, &agent).held, 1);
        assert_eq!(
            m.on_bus(&mk(10, 1, "held", "2026-12-04T10:00:00Z")),
            Effect::None
        );
        assert_eq!(agent_row(&m, &host, &agent).held, 1);

        // Unsending msg 2 drops held to 0; extra unsent/delivered clamps at 0.
        assert_eq!(
            m.on_bus(&mk(13, 2, "unsent", "2026-12-04T10:00:03Z")),
            Effect::None
        );
        assert_eq!(agent_row(&m, &host, &agent).held, 0);
        assert_eq!(
            m.on_bus(&mk(14, 99, "delivered", "2026-12-04T10:00:04Z")),
            Effect::None
        );
        assert_eq!(agent_row(&m, &host, &agent).held, 0);
    }

    #[test]
    fn session_or_transcript_change_in_place_zeroes_size_and_mtime() {
        let mut m = following();
        let (host, agent) = first_agent(&m);
        {
            let h = m.view.hosts.iter_mut().find(|h| h.host == host).unwrap();
            let a = h.agents.iter_mut().find(|a| a.name == agent).unwrap();
            a.session_id = "s-old".into();
            a.transcript = "/tmp/s-old.jsonl".into();
            a.transcript_size = 8192;
            a.transcript_mtime = "2026-12-04T09:00:00Z".into();
        }
        // Unchanged session/transcript keeps existing size and mtime.
        let same = BusLine::Status(crate::follow::StatusEvent {
            host: host.clone(),
            agent: agent.clone(),
            status: "processing".into(),
            event: "PreToolUse".into(),
            session_id: "s-old".into(),
            transcript: "/tmp/s-old.jsonl".into(),
            at: "2026-12-04T10:00:00Z".into(),
            ..Default::default()
        });
        assert_eq!(m.on_bus(&same), Effect::None);
        assert_eq!(agent_row(&m, &host, &agent).transcript_size, 8192);
        assert_eq!(
            agent_row(&m, &host, &agent).transcript_mtime,
            "2026-12-04T09:00:00Z"
        );

        // Changing session_id zeroes transcript_size and clears transcript_mtime.
        let new_session = BusLine::Status(crate::follow::StatusEvent {
            host: host.clone(),
            agent: agent.clone(),
            status: "processing".into(),
            event: "PreToolUse".into(),
            session_id: "s-new".into(),
            transcript: "/tmp/s-new.jsonl".into(),
            at: "2026-12-04T10:01:00Z".into(),
            ..Default::default()
        });
        assert_eq!(m.on_bus(&new_session), Effect::None);
        let a = agent_row(&m, &host, &agent);
        assert_eq!(a.session_id, "s-new");
        assert_eq!(a.transcript, "/tmp/s-new.jsonl");
        assert_eq!(a.transcript_size, 0);
        assert_eq!(a.transcript_mtime, "");

        // Changing only transcript path also zeroes size and mtime.
        {
            let h = m.view.hosts.iter_mut().find(|h| h.host == host).unwrap();
            let a = h.agents.iter_mut().find(|a| a.name == agent).unwrap();
            a.transcript_size = 4096;
            a.transcript_mtime = "2026-12-04T10:02:00Z".into();
        }
        let moved_transcript = BusLine::Status(crate::follow::StatusEvent {
            host: host.clone(),
            agent: agent.clone(),
            status: "processing".into(),
            event: "PostToolUse".into(),
            session_id: "s-new".into(),
            transcript: "/tmp/s-new-2.jsonl".into(),
            at: "2026-12-04T10:03:00Z".into(),
            ..Default::default()
        });
        assert_eq!(m.on_bus(&moved_transcript), Effect::None);
        let a = agent_row(&m, &host, &agent);
        assert_eq!(a.transcript, "/tmp/s-new-2.jsonl");
        assert_eq!(a.transcript_size, 0);
        assert_eq!(a.transcript_mtime, "");
    }

    #[test]
    fn sessions_wanted_without_agents_updates_in_place_without_heavy_read() {
        let mut m = Model::with_slices([Slice::Sessions]);
        let Effect::Refresh { slices, fresh } = m.start_follow() else {
            panic!("expected refresh");
        };
        assert_eq!(slices, vec![Slice::Sessions]);
        assert!(fresh);
        let read = m.begin_refresh_with(&slices, fresh).unwrap();
        let mut v = quiet_view();
        for h in &mut v.hosts {
            h.retain_slices(&[Slice::Sessions]);
        }
        assert_eq!(m.full_read_done(&read, Ok(v), now()), Effect::None);

        // Pick an owned live session from the loaded sessions-only view.
        let (host, agent, sid) = {
            let h = m
                .view
                .hosts
                .iter()
                .find(|h| h.reachable && !h.sessions.is_empty())
                .unwrap();
            assert!(h.agents.is_empty(), "agents slice was not loaded");
            let s = h
                .sessions
                .iter()
                .find(|s| !s.agent.is_empty() && !s.session_id.is_empty())
                .unwrap();
            (h.host.clone(), s.agent.clone(), s.session_id.clone())
        };

        // Tool-level hooks and UserPromptSubmit update the SessionRow by session_id in place.
        let hook = BusLine::Status(crate::follow::StatusEvent {
            host: host.clone(),
            agent: agent.clone(),
            status: "processing".into(),
            event: "PreToolUse".into(),
            session_id: sid.clone(),
            at: "2026-12-04T10:00:00Z".into(),
            ..Default::default()
        });
        assert_eq!(m.on_bus(&hook), Effect::None);
        let s = m
            .view
            .hosts
            .iter()
            .find(|h| h.host == host)
            .unwrap()
            .sessions
            .iter()
            .find(|s| s.session_id == sid)
            .unwrap();
        assert_eq!(s.status, "processing");
        assert!(!m.reads.busy());

        // Stop still refreshes only Slice::Sessions (fresh) for turn-end token counts.
        let stop = BusLine::Status(crate::follow::StatusEvent {
            host: host.clone(),
            agent,
            status: "idle".into(),
            event: "Stop".into(),
            session_id: sid,
            at: "2026-12-04T10:01:00Z".into(),
            ..Default::default()
        });
        let hr = one_read(m.on_bus(&stop));
        assert_eq!(hr.host, host);
        assert_eq!(hr.slices, vec![Slice::Sessions]);
        assert!(hr.fresh);
    }

    #[test]
    fn status_events_never_clear_live_only_agent_removed_does() {
        let mut m = following();
        let (host, agent) = first_agent(&m);
        {
            let h = m.view.hosts.iter_mut().find(|h| h.host == host).unwrap();
            h.agents.iter_mut().find(|a| a.name == agent).unwrap().live = true;
        }
        // SessionEnd / status="ended" must not flip live to false.
        let end = BusLine::Status(crate::follow::StatusEvent {
            host: host.clone(),
            agent: agent.clone(),
            status: "ended".into(),
            end_reason: "quit".into(),
            event: "SessionEnd".into(),
            at: "2026-12-04T10:00:00Z".into(),
            ..Default::default()
        });
        let read = one_read(m.on_bus(&end));
        assert!(
            agent_row(&m, &host, &agent).live,
            "status event must never clear live"
        );
        let mut hv = host_view(&host);
        hv.hosts[0]
            .agents
            .iter_mut()
            .find(|a| a.name == agent)
            .unwrap()
            .live = true;
        assert_eq!(m.host_read_done(&read, Ok(hv), now()), Effect::None);

        // Agent removed clears live immediately.
        let removed = BusLine::Agent {
            host: host.clone(),
            agent: agent.clone(),
            change: "removed".into(),
            reason: "cleanup".into(),
        };
        let read = one_read(m.on_bus(&removed));
        assert_eq!(read.host, host);
        assert!(
            !agent_row(&m, &host, &agent).live,
            "agent removed clears live"
        );
    }

    #[test]
    fn selective_refresh_on_changed_event() {
        let mut m = following();
        let orig_agents = m.view.hosts[0].agents.clone();
        let orig_sessions = m.view.hosts[0].sessions.clone();
        let orig_history = m.view.hosts[0].history.clone();

        // friction change refreshes ONLY Slice::Friction on hub.
        let r = one_read(m.on_bus(&changed("hub", "friction")));
        assert_eq!(r.host, "hub");
        assert_eq!(r.slices, vec![Slice::Friction]);

        let mut partial = host_view("hub");
        partial.hosts[0].retain_slices(&[Slice::Friction]);
        partial.hosts[0].friction = vec![FrictionRow {
            id: 99,
            kind: "bug".into(),
            status: "open".into(),
            summary: "new friction".into(),
            ..FrictionRow::default()
        }];
        assert_eq!(m.host_read_done(&r, Ok(partial), now()), Effect::None);
        assert_eq!(m.view.hosts[0].friction.len(), 1);
        assert_eq!(m.view.hosts[0].friction[0].id, 99);
        assert_eq!(m.view.hosts[0].agents, orig_agents, "agents preserved");
        assert_eq!(
            m.view.hosts[0].sessions, orig_sessions,
            "sessions preserved"
        );
        assert_eq!(m.view.hosts[0].history, orig_history, "history preserved");

        // history change refreshes ONLY Slice::History.
        let r = one_read(m.on_bus(&changed("hub", "history")));
        assert_eq!(r.slices, vec![Slice::History]);
        m.host_read_done(&r, Ok(host_view("hub")), now());

        // tasks / decisions with empty id fall back to refreshing ONLY that fleet slice (fresh).
        assert_eq!(
            m.on_bus(&changed("hub", "tasks")),
            Effect::Refresh {
                slices: vec![Slice::Tasks],
                fresh: true,
            }
        );
        assert_eq!(
            m.on_bus(&changed("hub", "decisions")),
            Effect::Refresh {
                slices: vec![Slice::Decisions],
                fresh: true,
            }
        );

        // roster is opt-in (ignored until wanted), and unknown kinds trigger no read.
        for what in ["roster", "future_kind"] {
            assert_eq!(m.on_bus(&changed("hub", what)), Effect::None, "{what}");
        }
        // Once Slice::Roster is wanted, changed(roster) triggers a host read for Roster.
        assert_eq!(
            m.want_slice(Slice::Roster),
            Effect::Refresh {
                slices: vec![Slice::Roster],
                fresh: false,
            }
        );
        let roster_read = one_read(m.on_bus(&changed("hub", "roster")));
        assert_eq!(roster_read.host, "hub");
        assert_eq!(roster_read.slices, vec![Slice::Roster]);
        // Merging a Roster read updates hv.roster without dropping existing agents.
        let before_agents = m.view.hosts[0].agents.len();
        m.host_read_done(
            &roster_read,
            Ok(View {
                host: "hub".to_string(),
                hosts: vec![HostView {
                    host: "hub".to_string(),
                    reachable: true,
                    slices: vec![Slice::Roster],
                    roster: Some(agent_manage::RosterView {
                        harnesses: vec!["claude".to_string(), "shell".to_string()],
                        ..Default::default()
                    }),
                    bus_instance: "bus-r1".to_string(),
                    host_ver: 50,
                    ..HostView::default()
                }],
                ..View::default()
            }),
            now(),
        );
        assert_eq!(m.view.hosts[0].agents.len(), before_agents);
        assert_eq!(
            m.view.hosts[0]
                .roster
                .as_ref()
                .map(|r| r.harnesses.as_slice()),
            Some(&["claude".to_string(), "shell".to_string()][..])
        );
        // Versioned changed(roster) at <= 50 is skipped; at 51 triggers a Roster read.
        let ev_stale = agent_wire::KindedEvent::Changed(agent_wire::ChangedEvent {
            host: "hub".to_string(),
            what: "roster".to_string(),
            id: "config".to_string(),
            at: agent_wire::Time::default(),
        });
        assert_eq!(m.on_event_at(&ev_stale, "bus-r1", 50), Effect::None);
        let r_next = one_read(m.on_event_at(&ev_stale, "bus-r1", 51));
        assert_eq!(r_next.host, "hub");
        assert_eq!(r_next.slices, vec![Slice::Roster]);
        // Clear pending read before subsequent checks.
        m.host_read_done(&r_next, Err("cancelled".to_string()), now());

        // When only Agents is wanted (wall default), friction, history, tasks, and decisions
        // changes do nothing.
        m.set_wanted_slices([Slice::Agents]);
        assert_eq!(m.on_bus(&changed("hub", "friction")), Effect::None);
        assert_eq!(m.on_bus(&changed("hub", "history")), Effect::None);
        assert_eq!(m.on_bus(&changed("hub", "tasks")), Effect::None);
        assert_eq!(m.on_bus(&changed("hub", "decisions")), Effect::None);
        assert_eq!(
            m.on_bus(&BusLine::Changed {
                host: "hub".into(),
                what: "tasks".into(),
                id: "hub-t1".into(),
            }),
            Effect::None
        );
        assert_eq!(
            m.on_bus(&BusLine::Changed {
                host: "hub".into(),
                what: "decisions".into(),
                id: "hub-d1".into(),
            }),
            Effect::None
        );
        let r = one_read(m.on_bus(&BusLine::Agent {
            host: "hub".into(),
            agent: "new-helper".into(),
            change: "spawned".into(),
            reason: String::new(),
        }));
        assert_eq!(r.slices, vec![Slice::Agents]);
    }

    #[test]
    fn start_follow_and_stop_follow_control_reads_and_slices() {
        let mut m = Model::new();
        assert!(!m.follow);
        assert_eq!(m.following, Follow::Off);
        assert_eq!(m.wanted_slices_vec(), vec![Slice::Agents]);
        assert_eq!(m.on_bus(&BusLine::Connected), Effect::None);

        // Starting follow requests a fresh Connected-style read of only active slices.
        assert_eq!(
            m.start_follow(),
            Effect::Refresh {
                slices: vec![Slice::Agents],
                fresh: true,
            }
        );
        assert!(m.follow);
        assert_eq!(m.following, Follow::On);
        let read = m.begin_refresh_with(&[Slice::Agents], true).unwrap();
        assert!(read.fresh);
        let mut agents_only = quiet_view();
        for h in &mut agents_only.hosts {
            h.retain_slices(&[Slice::Agents]);
        }
        assert_eq!(
            m.full_read_done(&read, Ok(agents_only), now()),
            Effect::None
        );

        // Opening the Sessions tab adds Slice::Sessions and fetches only Sessions (cached OK).
        assert_eq!(
            m.want_slice(Slice::Sessions),
            Effect::Refresh {
                slices: vec![Slice::Sessions],
                fresh: false,
            }
        );
        let s_read = m.begin_refresh(&[Slice::Sessions]).unwrap();
        assert!(!s_read.fresh, "plain refresh uses reply cache");
        let mut sess_only = quiet_view();
        for h in &mut sess_only.hosts {
            h.retain_slices(&[Slice::Sessions]);
        }
        assert_eq!(
            m.full_read_done(&s_read, Ok(sess_only), now()),
            Effect::None
        );
        assert!(!m.view.hosts[0].agents.is_empty(), "agents kept");
        assert!(!m.view.hosts[0].sessions.is_empty(), "sessions merged");
        // Wanting an already-loaded slice is a no-op.
        assert_eq!(m.want_slice(Slice::Sessions), Effect::None);

        // Closing the Sessions tab drops it; re-opening it refreshes it.
        m.unwant_slice(Slice::Sessions);
        assert_eq!(
            m.on_bus(&BusLine::Session {
                host: "hub".into(),
                agent: None,
                harness: "claude".into(),
                session_id: "brand-new".into(),
                event: "SessionStart".into(),
                status: "idle".into(),
            }),
            Effect::None
        );
        assert_eq!(
            m.want_slice(Slice::Sessions),
            Effect::Refresh {
                slices: vec![Slice::Sessions],
                fresh: false,
            }
        );

        // Stopping follow prevents an in-flight read from cascading follow-up reads.
        let inflight = m.begin_refresh(&[Slice::Agents]).unwrap();
        assert_eq!(m.on_bus(&BusLine::Connected), Effect::None);
        m.stop_follow();
        assert!(!m.follow);
        assert_eq!(m.following, Follow::Off);
        assert_eq!(
            m.full_read_done(&inflight, Ok(quiet_view()), now()),
            Effect::None
        );
        assert_eq!(m.on_bus(&changed("hub", "")), Effect::None);
    }

    #[test]
    fn older_peer_reply_merges_only_requested_slice_and_respects_per_slice_seq() {
        let mut m = following();
        let orig_agents = m.view.hosts[0].agents.clone();

        // Raw older-peer reply (hv.slices == []) to a Friction-only read touches only Friction.
        let r = one_read(m.on_bus(&changed("hub", "friction")));
        assert_eq!(r.slices, vec![Slice::Friction]);
        let mut older_peer = host_view("hub");
        older_peer.hosts[0].slices.clear(); // older peer ignored Request.only
        older_peer.hosts[0].agents.clear();
        older_peer.hosts[0].friction = vec![FrictionRow {
            id: 77,
            summary: "from older peer".into(),
            ..FrictionRow::default()
        }];
        assert_eq!(m.host_read_done(&r, Ok(older_peer), now()), Effect::None);
        assert_eq!(m.view.hosts[0].friction.len(), 1);
        assert_eq!(m.view.hosts[0].friction[0].id, 77);
        assert_eq!(
            m.view.hosts[0].agents, orig_agents,
            "older peer's unrequested agents slice must not clobber"
        );

        // Overlapping full read (seq N) and newer friction read (seq N+1):
        // full read landing later updates Agents but keeps the newer Friction.
        let full = m.begin_refresh(&Slice::ALL).unwrap();
        let f_read = m.start_host_read("hub", &[Slice::Friction], false);
        let mut f_view = host_view("hub");
        f_view.hosts[0].retain_slices(&[Slice::Friction]);
        f_view.hosts[0].friction = vec![FrictionRow {
            id: 88,
            summary: "newer friction".into(),
            ..FrictionRow::default()
        }];
        assert_eq!(m.host_read_done(&f_read, Ok(f_view), now()), Effect::None);

        let mut full_v = quiet_view();
        full_v.hosts[0].agents.truncate(1);
        full_v.hosts[0].friction.clear();
        assert_eq!(m.full_read_done(&full, Ok(full_v), now()), Effect::None);
        assert_eq!(
            m.view.hosts[0].agents.len(),
            1,
            "agents updated from full read"
        );
        assert_eq!(
            m.view.hosts[0].friction.len(),
            1,
            "newer friction preserved"
        );
        assert_eq!(m.view.hosts[0].friction[0].id, 88);
    }

    #[test]
    fn message_backlog_and_live_events_deduplicate_by_msg_key() {
        let mut m = Model::with_slices([Slice::Agents]);
        let _ = m.start_follow();
        let read = m.begin_refresh(&[Slice::Agents]).unwrap();
        let mut v = quiet_view();
        v.hosts[0].messages = vec![
            MessageLine {
                r#type: String::new(),
                id: 1,
                msg: "hub:1".into(),
                origin: "hub".into(),
                from: "lead@hub".into(),
                to: "builder@hub".into(),
                at: agent_manage::Time::parse_rfc3339("2026-12-04T10:00:00Z").unwrap(),
                state: "held".into(),
                via: "local".into(),
                preview: "build it".into(),
            },
            MessageLine {
                r#type: String::new(),
                id: 2,
                msg: "hub:1".into(),
                origin: "hub".into(),
                from: "lead@hub".into(),
                to: "builder@hub".into(),
                at: agent_manage::Time::parse_rfc3339("2026-12-04T10:00:05Z").unwrap(),
                state: "delivered".into(),
                via: "local".into(),
                preview: "build it".into(),
            },
        ];
        assert_eq!(m.full_read_done(&read, Ok(v), now()), Effect::None);
        assert_eq!(m.host_messages("hub").len(), 1);
        assert_eq!(m.host_messages("hub")[0].state, "delivered");
        assert_eq!(m.host_messages("phone").len(), 1);
        let first = m.take_messages();
        assert_eq!(
            first.len(),
            2,
            "one deduplicated hub msg plus one phone msg"
        );
        assert_eq!((first[0].0.msg.as_str(), first[0].1), ("hub:1", false));
        assert_eq!((first[1].0.msg.as_str(), first[1].1), ("phone:1", false));

        // Live message arrives, followed by its delivered step and a repeat in a refresh.
        let held = MessageLine {
            r#type: String::new(),
            id: 3,
            msg: "hub:2".into(),
            origin: "phone".into(),
            from: "phone-shell@phone".into(),
            to: "lead@hub".into(),
            at: agent_manage::Time::parse_rfc3339("2026-12-04T10:01:00Z").unwrap(),
            state: "held".into(),
            via: "bus".into(),
            preview: "ping".into(),
        };
        let delivered = MessageLine {
            id: 4,
            state: "delivered".into(),
            at: agent_manage::Time::parse_rfc3339("2026-12-04T10:01:02Z").unwrap(),
            ..held.clone()
        };
        assert_eq!(m.on_bus(&BusLine::Message(held)), Effect::None);
        assert_eq!(m.on_bus(&BusLine::Message(delivered.clone())), Effect::None);
        assert!(!m.reads.busy());
        assert_eq!(m.host_messages("hub").len(), 2);
        assert_eq!(m.host_messages("hub")[1].state, "delivered");

        let live = m.take_messages();
        assert_eq!(live.len(), 1);
        assert_eq!((live[0].0.msg.as_str(), live[0].1), ("hub:2", true));

        // A subsequent host read repeating hub:2 produces no duplicate emission.
        let r = m.start_host_read("hub", &[Slice::Agents], false);
        let mut hv = host_view("hub");
        hv.hosts[0].retain_slices(&[Slice::Agents]);
        hv.hosts[0].messages = vec![delivered];
        assert_eq!(m.host_read_done(&r, Ok(hv), now()), Effect::None);
        assert!(m.take_messages().is_empty());
    }

    #[test]
    fn a_non_in_place_event_or_unknown_agent_reads_that_host_once_more_at_most() {
        let mut m = following();
        let (host, agent) = first_agent(&m);
        let first = one_read(m.on_bus(&status(&host, &agent, "SessionEnd")));
        assert_eq!(first.slices, vec![Slice::Agents, Slice::Sessions]);
        // More changes while it runs wait for it, then one more read covers them all.
        assert_eq!(
            m.on_bus(&status(&host, "newcomer", "PreToolUse")),
            Effect::None
        );
        assert_eq!(m.on_bus(&changed(&host, "friction")), Effect::None);
        let second = one_read(m.host_read_done(&first, Ok(host_view(&host)), now()));
        assert!(second.seq > first.seq);
        assert!(second.fresh);
        assert_eq!(
            second.slices,
            vec![Slice::Agents, Slice::Sessions, Slice::Friction]
        );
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
        let old = one_read(m.on_bus(&status(&host, &agent, "SessionEnd")));
        // A person refreshes while that host read runs; the host changes again meanwhile.
        let full = m.begin_refresh(&Slice::ALL).expect("a whole read");
        assert_eq!(m.on_bus(&status(&host, &agent, "SessionEnd")), Effect::None);
        let mut newer = quiet_view();
        newer
            .hosts
            .iter_mut()
            .find(|h| h.host == host)
            .unwrap()
            .agents
            .clear();
        // The whole view comes first: the host whose own read still runs waits for it.
        assert_eq!(m.full_read_done(&full, Ok(newer), now()), Effect::None);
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
        assert!(again.seq > full.seq);
    }

    #[test]
    fn a_whole_view_older_than_a_host_answer_keeps_that_answer() {
        let mut m = following();
        let (host, _) = first_agent(&m);
        let full = m.begin_refresh(&Slice::ALL).unwrap();
        // The host changes after the whole read started; that read runs once it's in…
        assert_eq!(m.on_bus(&changed(&host, "")), Effect::None);
        // …so drive one directly: a host read numbered after the whole one lands first.
        let read = m.start_host_read(&host, &Slice::ALL, false);
        m.reads.stale.remove(&host);
        let mut fresh = host_view(&host);
        fresh.hosts[0].agents.clear();
        assert_eq!(m.host_read_done(&read, Ok(fresh), now()), Effect::None);
        m.full_read_done(&full, Ok(quiet_view()), now());
        let h = m.view.hosts.iter().find(|h| h.host == host).unwrap();
        assert!(
            h.agents.is_empty(),
            "the older whole view didn't put the old rows back"
        );
    }

    #[test]
    fn a_new_connection_during_a_whole_read_reads_everything_after_it() {
        let mut m = Model::with_slices(Slice::ALL);
        let _ = m.start_follow();
        let read = m.begin_refresh(&Slice::ALL).unwrap();
        assert_eq!(m.on_bus(&BusLine::Connected), Effect::None);
        assert_eq!(
            m.full_read_done(&read, Ok(quiet_view()), now()),
            Effect::Refresh {
                slices: Slice::ALL.to_vec(),
                fresh: true,
            }
        );
        assert_eq!(
            m.on_bus(&BusLine::Connected),
            Effect::Refresh {
                slices: Slice::ALL.to_vec(),
                fresh: true,
            }
        );
    }

    #[test]
    fn a_link_up_reads_only_a_host_not_shown_live() {
        let mut m = Model::with_slices(Slice::ALL);
        let _ = m.start_follow();
        let read = m.begin_refresh(&Slice::ALL).unwrap();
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
        assert_eq!(read_hosts(&m.full_read_done(&read, Ok(v), now())), want);
        // After it, a live host coming up (again) missed nothing.
        let (host, _) = first_agent(&m);
        assert_eq!(m.on_bus(&BusLine::Alive { host, up: true }), Effect::None);
    }

    #[test]
    fn a_link_drop_marks_the_host_everywhere_and_outranks_a_running_read() {
        let mut m = following();
        let (host, agent) = first_agent(&m);
        let running = one_read(m.on_bus(&status(&host, &agent, "SessionEnd")));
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
    fn a_session_line_updates_known_sessions_in_place_and_reads_only_sessions_when_new() {
        let mut m = following();
        let (host, agent) = first_agent(&m);
        let owned = BusLine::Session {
            host: host.clone(),
            agent: Some(agent),
            harness: "claude".into(),
            session_id: String::new(),
            event: "Stop".into(),
            status: "idle".into(),
        };
        assert_eq!(
            m.on_bus(&owned),
            Effect::None,
            "its own status line decides"
        );

        // An unowned session already in the view updates in place on Stop/UserPromptSubmit.
        let known_sid = m
            .view
            .hosts
            .iter()
            .find(|h| h.host == host)
            .unwrap()
            .sessions
            .iter()
            .find(|s| s.agent.is_empty() && s.status != "ended")
            .unwrap()
            .session_id
            .clone();
        let known_unowned = BusLine::Session {
            host: host.clone(),
            agent: None,
            harness: "claude".into(),
            session_id: known_sid.clone(),
            event: "UserPromptSubmit".into(),
            status: "processing".into(),
        };
        assert_eq!(m.on_bus(&known_unowned), Effect::None);
        assert_eq!(
            m.view
                .hosts
                .iter()
                .find(|h| h.host == host)
                .unwrap()
                .sessions
                .iter()
                .find(|s| s.session_id == known_sid)
                .unwrap()
                .status,
            "processing"
        );

        // A brand-new unowned session reads ONLY Slice::Sessions for that host.
        let new_unowned = BusLine::Session {
            host: host.clone(),
            agent: None,
            harness: "claude".into(),
            session_id: "brand-new-sess".into(),
            event: "SessionStart".into(),
            status: "idle".into(),
        };
        let r = one_read(m.on_bus(&new_unowned));
        assert_eq!(r.host, host);
        assert_eq!(r.slices, vec![Slice::Sessions]);
    }

    #[test]
    fn a_host_whose_read_fails_shows_why_and_is_not_read_on_every_line() {
        let mut m = following();
        let (host, agent) = first_agent(&m);
        let read = one_read(m.on_bus(&status(&host, &agent, "SessionEnd")));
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
        let r = one_read(m.on_bus(&changed(&other, "friction")));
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
        let mut m = Model::with_slices(Slice::ALL);
        let _ = m.start_follow();
        let read = m.begin_refresh(&Slice::ALL).unwrap();
        assert_eq!(
            m.full_read_done(&read, Err("bus: not running".into()), now()),
            Effect::None
        );
        // No host's answer has anywhere to go yet (and none may stand in for this host).
        for line in [
            changed("phone", "friction"),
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
        assert!(m.begin_refresh(&Slice::ALL).is_some());
    }

    #[test]
    fn an_old_failure_mutes_nothing_and_a_whole_read_unmutes() {
        let mut m = following();
        let (host, agent) = first_agent(&m);
        // A host read starts, then a whole read; the host changes during the whole read.
        let old = one_read(m.on_bus(&status(&host, &agent, "SessionEnd")));
        let full = m.begin_refresh(&Slice::ALL).unwrap();
        assert_eq!(m.on_bus(&status(&host, &agent, "SessionEnd")), Effect::None);
        m.full_read_done(&full, Ok(quiet_view()), now());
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
            m.on_bus(&status(&host, &agent, "SessionEnd")),
            Effect::None,
            "muted"
        );
        let full = m.begin_refresh(&Slice::ALL).unwrap();
        m.full_read_done(&full, Ok(quiet_view()), now());
        assert_eq!(
            read_hosts(&m.on_bus(&status(&host, &agent, "SessionEnd"))),
            vec![host]
        );
    }

    #[test]
    fn a_link_drop_before_a_host_is_shown_shows_it_dropped() {
        let mut m = Model::with_slices(Slice::ALL);
        let _ = m.start_follow();
        let read = m.begin_refresh(&Slice::ALL).unwrap();
        let v = quiet_view();
        let host = v.hosts.iter().find(|h| h.reachable).unwrap().host.clone();
        m.on_bus(&BusLine::Alive {
            host: host.clone(),
            up: false,
        });
        m.full_read_done(&read, Ok(v.clone()), now());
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
        let full = m.begin_refresh(&Slice::ALL).unwrap();
        assert_eq!(m.on_bus(&status(&host, &agent, "SessionEnd")), Effect::None);
        assert_eq!(m.on_bus(&BusLine::Connected), Effect::None);
        assert_eq!(
            m.full_read_done(&full, Ok(quiet_view()), now()),
            Effect::Refresh {
                slices: Slice::ALL.to_vec(),
                fresh: true,
            }
        );
        let full = m.begin_refresh(&Slice::ALL).unwrap();
        assert_eq!(
            m.full_read_done(&full, Ok(quiet_view()), now()),
            Effect::None
        );
    }

    #[test]
    fn tokens_on_an_unreachable_host_are_not_read_again() {
        let mut m = Model::with_slices(Slice::ALL);
        let _ = m.start_follow();
        let read = m.begin_refresh(&Slice::ALL).unwrap();
        let mut v = quiet_view();
        let i = v
            .hosts
            .iter()
            .position(|h| !h.reachable)
            .expect("an unreachable host");
        v.hosts[i].usage_pending = 5;
        assert_eq!(m.full_read_done(&read, Ok(v), now()), Effect::None);
    }

    #[test]
    fn tokens_still_counting_are_read_again_only_for_sessions_slice() {
        let mut m = Model::with_slices(Slice::ALL);
        let _ = m.start_follow();
        let read = m.begin_refresh(&Slice::ALL).unwrap();
        let mut v = quiet_view();
        let host = v.hosts[0].host.clone();
        v.hosts[0].usage_pending = 9;
        let hr = one_read(m.full_read_done(&read, Ok(v), now()));
        assert_eq!(hr.host, host);
        assert_eq!(hr.slices, vec![Slice::Sessions]);
        let mut fewer = host_view(&host);
        fewer.hosts[0].retain_slices(&[Slice::Sessions]);
        fewer.hosts[0].usage_pending = 4;
        let hr = one_read(m.host_read_done(&hr, Ok(fewer.clone()), now()));
        assert_eq!(hr.slices, vec![Slice::Sessions]);
        assert_eq!(
            m.host_read_done(&hr, Ok(fewer), now()),
            Effect::None,
            "stuck: stop"
        );
    }

    fn end(connected: bool) -> Ended {
        Ended {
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
        m.stop_follow();
        assert!(!m.bus_ended(&end(true)));
        assert_eq!(m.following, Follow::Off);
    }

    #[test]
    fn waiting_for_the_bus_shows_until_it_connects() {
        let mut m = following();
        m.bus_started();
        assert_eq!(m.on_bus(&BusLine::Waiting), Effect::None);
        assert!(m.status_line().contains("waiting for the bus"));
        assert_eq!(
            m.on_bus(&BusLine::Connected),
            Effect::Refresh {
                slices: Slice::ALL.to_vec(),
                fresh: true,
            }
        );
        assert!(!m.status_line().contains("waiting"));
        // Waiting proves nothing: a stream that only waited isn't restarted twice.
        assert!(m.bus_ended(&end(true)));
        m.on_bus(&BusLine::Waiting);
        assert!(!m.bus_ended(&end(true)));
    }

    #[test]
    fn not_following_ignores_the_bus() {
        let mut m = following();
        m.stop_follow();
        assert_eq!(m.on_bus(&BusLine::Connected), Effect::None);
        assert_eq!(m.on_bus(&changed("hub", "friction")), Effect::None);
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
            Effect::Refresh {
                slices: Slice::ALL.to_vec(),
                fresh: true,
            }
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
        m.sort_click(SortList::Tasks, 1, false);
        m.sort_click(SortList::Decisions, 1, false);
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

    fn one_item_read(e: Effect) -> ItemRead {
        match e {
            Effect::ReadItems(mut r) if r.len() == 1 => r.remove(0),
            other => panic!("expected one item read, got {other:?}"),
        }
    }

    fn changed_id(host: &str, what: &str, id: &str) -> BusLine {
        BusLine::Changed {
            host: host.into(),
            what: what.into(),
            id: id.into(),
        }
    }

    #[test]
    fn changed_tasks_and_decisions_with_id_re_read_only_that_item() {
        let mut m = following();
        let orig_hosts = m.view.hosts.clone();
        let orig_t1 = m
            .view
            .tasks
            .iter()
            .find(|t| t.id == "hub-t1")
            .unwrap()
            .clone();

        // Changed{what: "tasks", id: "hub-t2"} requests a single-item read for hub-t2 only.
        let r = one_item_read(m.on_bus(&changed_id("hub", "tasks", "hub-t2")));
        assert_eq!(r.kind, ItemKind::Task);
        assert_eq!(r.id, "hub-t2");
        assert!(m.reads.busy());

        let mut updated_t2 = m
            .view
            .tasks
            .iter()
            .find(|t| t.id == "hub-t2")
            .unwrap()
            .clone();
        updated_t2.state = "in_progress".into();
        updated_t2.owner = "builder@hub".into();
        updated_t2.version += 1;
        let detail = TaskDetail {
            item: updated_t2.clone(),
            notes: vec![agent_manage::TaskNoteRow {
                id: 1,
                item_id: "hub-t2".into(),
                kind: "progress".into(),
                created_at: "2026-12-04T10:15:00Z".into(),
                author: "builder@hub".into(),
                body: "claimed and started".into(),
            }],
            ..TaskDetail::default()
        };
        assert_eq!(
            m.item_read_done(&r, Ok(ItemAnswer::Task(Box::new(detail))), now()),
            Effect::None
        );
        assert!(!m.reads.busy());
        assert_eq!(m.view.hosts, orig_hosts, "hosts untouched");
        assert_eq!(
            m.view.tasks.iter().find(|t| t.id == "hub-t1").unwrap(),
            &orig_t1,
            "other tasks untouched"
        );
        let t2 = m.view.tasks.iter().find(|t| t.id == "hub-t2").unwrap();
        assert_eq!(t2.state, "in_progress");
        assert_eq!(t2.owner, "builder@hub");
        assert_eq!(
            m.task_details.get("hub-t2").unwrap().notes[0].body,
            "claimed and started"
        );

        // Brand-new task id upserts cleanly into view.tasks.
        let r_new = one_item_read(m.on_bus(&changed_id("hub", "tasks", "hub-t99")));
        assert_eq!(r_new.id, "hub-t99");
        let new_task = TaskDetail {
            item: agent_manage::TaskRow {
                id: "hub-t99".into(),
                title: "Newly created task".into(),
                state: "open".into(),
                source: "rmuxai".into(),
                version: 1,
                ..agent_manage::TaskRow::default()
            },
            ..TaskDetail::default()
        };
        assert_eq!(
            m.item_read_done(&r_new, Ok(ItemAnswer::Task(Box::new(new_task))), now()),
            Effect::None
        );
        assert!(m.view.tasks.iter().any(|t| t.id == "hub-t99"));

        // Changed{what: "decisions", id: "hub-d1"} updates only that decision and caches detail.
        let rd = one_item_read(m.on_bus(&changed_id("hub", "decisions", "hub-d1")));
        assert_eq!(rd.kind, ItemKind::Decision);
        assert_eq!(rd.id, "hub-d1");
        let mut answered_d1 = m
            .view
            .decisions
            .iter()
            .find(|d| d.id == "hub-d1")
            .unwrap()
            .clone();
        answered_d1.status = "answered".into();
        answered_d1.chosen_option = "a".into();
        answered_d1.answer_verbatim = "Keep one path".into();
        answered_d1.answer_kind = "verbatim".into();
        answered_d1.proof_kind = "tty".into();
        let d_detail = DecisionDetail {
            decision: answered_d1,
            ..DecisionDetail::default()
        };
        assert_eq!(
            m.item_read_done(&rd, Ok(ItemAnswer::Decision(Box::new(d_detail))), now()),
            Effect::None
        );
        let d1 = m.view.decisions.iter().find(|d| d.id == "hub-d1").unwrap();
        assert_eq!(d1.status, "answered");
        assert_eq!(d1.proof_kind, "tty");
        assert!(m.decision_details.contains_key("hub-d1"));
    }

    #[test]
    fn single_item_and_full_fleet_read_sequence_ordering() {
        let mut m = following();
        let orig_hosts = m.view.hosts.clone();

        // Fleet-only refresh preserves existing hosts untouched.
        let fleet = m.begin_refresh_with(&[Slice::Tasks], true).unwrap();
        let v_tasks = View {
            tasks_host: "hub".into(),
            tasks: quiet_view().tasks,
            ..View::default()
        };
        assert_eq!(m.full_read_done(&fleet, Ok(v_tasks), now()), Effect::None);
        assert_eq!(m.view.hosts, orig_hosts, "fleet read kept hosts");

        // Second event for the same task while the first item read is in flight queues one
        // follow-up item read when the first completes.
        let first = one_item_read(m.on_bus(&changed_id("hub", "tasks", "hub-t2")));
        assert_eq!(
            m.on_bus(&changed_id("hub", "tasks", "hub-t2")),
            Effect::None
        );
        let t2_row = m
            .view
            .tasks
            .iter()
            .find(|t| t.id == "hub-t2")
            .unwrap()
            .clone();
        let follow_up = one_item_read(m.item_read_done(
            &first,
            Ok(ItemAnswer::Task(Box::new(TaskDetail {
                item: t2_row.clone(),
                ..TaskDetail::default()
            }))),
            now(),
        ));
        assert!(follow_up.seq > first.seq);
        assert_eq!(follow_up.id, "hub-t2");
        assert_eq!(
            m.item_read_done(
                &follow_up,
                Ok(ItemAnswer::Task(Box::new(TaskDetail {
                    item: t2_row,
                    ..TaskDetail::default()
                }))),
                now(),
            ),
            Effect::None
        );

        // Overlapping full read (older seq) and single-item read (newer seq):
        // full read landing later keeps the newer single-item update (and brand-new task).
        let old_full = m.begin_refresh(&Slice::ALL).unwrap();
        let newer_existing = m.start_item_read(ItemKind::Task, "hub-t2");
        let newer_created = m.start_item_read(ItemKind::Task, "hub-t77");

        let mut new_t2 = m
            .view
            .tasks
            .iter()
            .find(|t| t.id == "hub-t2")
            .unwrap()
            .clone();
        new_t2.state = "done".into();
        new_t2.version = 99;
        assert_eq!(
            m.item_read_done(
                &newer_existing,
                Ok(ItemAnswer::Task(Box::new(TaskDetail {
                    item: new_t2,
                    ..TaskDetail::default()
                }))),
                now(),
            ),
            Effect::None
        );
        let new_t77 = agent_manage::TaskRow {
            id: "hub-t77".into(),
            title: "Created during full read".into(),
            state: "open".into(),
            version: 1,
            ..agent_manage::TaskRow::default()
        };
        assert_eq!(
            m.item_read_done(
                &newer_created,
                Ok(ItemAnswer::Task(Box::new(TaskDetail {
                    item: new_t77,
                    ..TaskDetail::default()
                }))),
                now(),
            ),
            Effect::None
        );

        // Older full read lands now: hub-t2 keeps state="done" and hub-t77 is preserved.
        assert_eq!(
            m.full_read_done(&old_full, Ok(quiet_view()), now()),
            Effect::None
        );
        assert_eq!(
            m.view
                .tasks
                .iter()
                .find(|t| t.id == "hub-t2")
                .unwrap()
                .state,
            "done"
        );
        assert!(m.view.tasks.iter().any(|t| t.id == "hub-t77"));

        // Older single-item read landing after a newer full read is dropped.
        let stale_item = m.start_item_read(ItemKind::Task, "hub-t1");
        let newer_full = m.begin_refresh(&Slice::ALL).unwrap();
        assert_eq!(
            m.full_read_done(&newer_full, Ok(quiet_view()), now()),
            Effect::None
        );
        let mut stale_t1 = m
            .view
            .tasks
            .iter()
            .find(|t| t.id == "hub-t1")
            .unwrap()
            .clone();
        stale_t1.title = "STALE OVERWRITE".into();
        assert_eq!(
            m.item_read_done(
                &stale_item,
                Ok(ItemAnswer::Task(Box::new(TaskDetail {
                    item: stale_t1,
                    ..TaskDetail::default()
                }))),
                now(),
            ),
            Effect::None
        );
        assert_ne!(
            m.view
                .tasks
                .iter()
                .find(|t| t.id == "hub-t1")
                .unwrap()
                .title,
            "STALE OVERWRITE"
        );
    }

    #[test]
    fn task_and_decision_page_actions_and_cli_person_confirm() {
        let mut m = model();

        // Selecting an open task (hub-t3) emits one ItemRead when uncached, None once cached.
        let t3_line = m
            .task_lines
            .iter()
            .position(
                |l| matches!(l, TaskLine::Item { index } if m.view.tasks[*index].id == "hub-t3"),
            )
            .unwrap();
        let read = one_item_read(m.select_task_line(t3_line));
        assert_eq!((read.kind, read.id.as_str()), (ItemKind::Task, "hub-t3"));
        let t3_row = m
            .view
            .tasks
            .iter()
            .find(|t| t.id == "hub-t3")
            .unwrap()
            .clone();
        assert_eq!(
            m.item_read_done(
                &read,
                Ok(ItemAnswer::Task(Box::new(TaskDetail {
                    item: t3_row,
                    ..TaskDetail::default()
                }))),
                now(),
            ),
            Effect::None
        );
        assert_eq!(m.select_task_line(t3_line), Effect::None, "detail cached");

        // Claim open task hub-t3.
        let Effect::Run(job) = m.claim_task("builder@hub") else {
            panic!("expected claim job");
        };
        assert_eq!(
            job.command.line(),
            "agent task claim --as=builder@hub -- hub-t3"
        );
        let _ = m.finished(job.clone(), ok(&job.command, "claimed"));
        m.dismiss();

        // Block hub-t3 with reason.
        let Effect::Run(job) = m.block_task("waiting on hub-d1") else {
            panic!("expected block job");
        };
        assert_eq!(
            job.command.line(),
            "agent task block '--reason=waiting on hub-d1' -- hub-t3"
        );
        let _ = m.finished(job.clone(), ok(&job.command, "blocked"));
        m.dismiss();

        // Cancel asks for confirmation first.
        assert_eq!(m.update_task_state("cancelled", "superseded"), Effect::None);
        let Some(Dialog::Confirm(c)) = &m.dialog else {
            panic!("expected cancel confirm");
        };
        assert_eq!(
            c.command.line(),
            "agent task update --state=cancelled --note=superseded -- hub-t3"
        );
        m.dismiss();

        // Selecting in_progress task hub-t1 allows release and review update.
        let t1_line = m
            .task_lines
            .iter()
            .position(
                |l| matches!(l, TaskLine::Item { index } if m.view.tasks[*index].id == "hub-t1"),
            )
            .unwrap();
        let _ = m.select_task_line(t1_line);
        let Effect::Run(job) = m.release_task("") else {
            panic!("expected release job");
        };
        assert_eq!(job.command.line(), "agent task update --release -- hub-t1");
        let _ = m.finished(job.clone(), ok(&job.command, "released"));
        m.dismiss();

        let Effect::Run(job) = m.update_task_state("review", "ready") else {
            panic!("expected review state update");
        };
        assert_eq!(
            job.command.line(),
            "agent task update --state=review --note=ready -- hub-t1"
        );
        let _ = m.finished(job.clone(), ok(&job.command, "updated"));
        m.dismiss();

        // Selecting an open decision emits one ItemRead, and answering opens the terminal
        // staging confirmation (never ui_direct).
        let d1_line = m
            .decision_lines
            .iter()
            .position(|l| {
                matches!(l, DecisionLine::Item { index } if m.view.decisions[*index].id == "hub-d1")
            })
            .unwrap();
        let dread = one_item_read(m.select_decision_line(d1_line));
        assert_eq!(
            (dread.kind, dread.id.as_str()),
            (ItemKind::Decision, "hub-d1")
        );
        assert_eq!(m.answer_decision("A", "Edges first"), Effect::None);
        let Some(Dialog::Confirm(dc)) = &m.dialog else {
            panic!("expected decide answer confirm");
        };
        assert!(dc.body.contains("clean terminal"), "{}", dc.body);
        assert!(dc.body.contains("not ui_direct"), "{}", dc.body);
        assert_eq!(dc.yes, "Stage in terminal");
        assert_eq!(
            dc.command.args,
            vec![
                "stage",
                "--",
                "agent decide answer --option=A -- hub-d1 'Edges first'"
            ]
        );
        let expected = dc.command.line();
        let Effect::Run(job) = m.confirmed() else {
            panic!("expected stage job");
        };
        assert_eq!(job.command.line(), expected);
        // If staging fails with no_display, the model flips stage_display off.
        let mut no_disp = ok(&job.command, "");
        no_disp.code = Some(1);
        no_disp.stderr = "Error: no_display: no active display namespace".into();
        let _ = m.finished(job, no_disp);
        assert_eq!(m.view.stage_display, Some(false));
        assert!(
            m.decide_answer_offer("A", "Edges first")
                .why_off()
                .unwrap()
                .contains("no_display")
        );
    }

    #[test]
    fn store_host_alive_up_and_came_up_refresh_fleet_slices_and_keep_stale_rows_on_error() {
        let mut m = following();
        assert_eq!(m.view.tasks_host, "hub");
        let orig_tasks = m.view.tasks.clone();
        let orig_decisions = m.view.decisions.clone();

        // 1) Store host drops and comes back: both host read and fleet refresh fire.
        assert_eq!(
            m.on_bus(&BusLine::Alive {
                host: "hub".into(),
                up: false
            }),
            Effect::None
        );
        let up_eff = m.on_bus(&BusLine::Alive {
            host: "hub".into(),
            up: true,
        });
        assert_eq!(read_hosts(&up_eff), vec!["hub"]);
        assert_eq!(
            refresh_effects(&up_eff),
            vec![(vec![Slice::Tasks, Slice::Decisions], true)]
        );

        // 2) Failed fleet read keeps existing rows marked stale and separates tasks_error
        // from decisions_error.
        let fleet_read = m
            .begin_refresh_with(&[Slice::Tasks, Slice::Decisions], true)
            .unwrap();
        let err_view = View {
            tasks_host: "hub".into(),
            tasks_error: "task store unreachable".into(),
            decisions_error: String::new(),
            tasks: Vec::new(),
            decisions: orig_decisions.clone(),
            ..View::default()
        };
        assert_eq!(
            m.full_read_done(&fleet_read, Ok(err_view), now()),
            Effect::None
        );
        assert_eq!(
            m.view.tasks, orig_tasks,
            "existing task rows must stay visible beside stale error"
        );
        assert_eq!(m.view.tasks_error, "task store unreachable");
        assert_eq!(m.view.decisions_error, "");
        assert!(matches!(
            m.task_lines.first(),
            Some(TaskLine::Note { text }) if text.contains("stale") && text.contains("task store unreachable")
        ));
        assert!(!matches!(
            m.decision_lines.first(),
            Some(DecisionLine::Note { text }) if text.contains("stale")
        ));

        // 3) Single-item read succeeding MUST NOT clear tasks_error over the stale list.
        let item_r = one_item_read(m.on_bus(&changed_id("hub", "tasks", "hub-t2")));
        let t2 = orig_tasks
            .iter()
            .find(|t| t.id == "hub-t2")
            .unwrap()
            .clone();
        assert_eq!(
            m.item_read_done(
                &item_r,
                Ok(ItemAnswer::Task(Box::new(TaskDetail {
                    item: t2,
                    ..TaskDetail::default()
                }))),
                now(),
            ),
            Effect::None
        );
        assert_eq!(
            m.view.tasks_error, "task store unreachable",
            "item read must never clear fleet slice error"
        );

        // 4) Alive up while a fleet slice holds an error refreshes FLEET_ALL even for a
        // host already shown live.
        let err_up = m.on_bus(&BusLine::Alive {
            host: "phone".into(),
            up: true,
        });
        assert_eq!(
            refresh_effects(&err_up),
            vec![(vec![Slice::Tasks, Slice::Decisions], true)]
        );

        // 5) came_up during a full read when tasks_host is empty refreshes FLEET_ALL too.
        let read2 = m
            .begin_refresh_with(&[Slice::Tasks, Slice::Decisions], true)
            .unwrap();
        assert_eq!(
            m.on_bus(&BusLine::Alive {
                host: "hub".into(),
                up: true
            }),
            Effect::None
        );
        let empty_store = View {
            tasks_host: String::new(),
            tasks_error: String::new(),
            decisions_error: "decisions store unreachable".into(),
            tasks: orig_tasks.clone(),
            decisions: Vec::new(),
            ..View::default()
        };
        let came_up_eff = m.full_read_done(&read2, Ok(empty_store), now());
        assert_eq!(
            refresh_effects(&came_up_eff),
            vec![(vec![Slice::Tasks, Slice::Decisions], true)]
        );
        assert_eq!(
            m.view.decisions, orig_decisions,
            "existing decision rows kept on decisions_error"
        );
        assert_eq!(m.view.decisions_error, "decisions store unreachable");
        assert_eq!(m.view.tasks_error, "");
    }

    #[test]
    fn queued_item_refreshes_drain_on_host_error_and_skip_the_full_read() {
        let mut m = following();

        // 1) A full read runs while BOTH a host slice (friction) and a task item (hub-t2)
        // change. The host slice waits for the full read; the item is read at once, and the
        // full read finishing starts only the host read.
        let full = m.begin_refresh(&Slice::ALL).unwrap();
        assert_eq!(m.on_bus(&changed("hub", "friction")), Effect::None);
        let item = one_item_read(m.on_bus(&changed_id("hub", "tasks", "hub-t2")));
        assert_eq!((item.kind, item.id.as_str()), (ItemKind::Task, "hub-t2"));
        let eff = m.full_read_done(&full, Ok(quiet_view()), now());
        assert_eq!(read_hosts(&eff), vec!["hub"]);
        assert!(read_items(&eff).is_empty());
        assert!(m.reads.items_stale.is_empty());

        // Complete the in-flight item read before testing the host-error drain path.
        let t2 = m
            .view
            .tasks
            .iter()
            .find(|t| t.id == "hub-t2")
            .unwrap()
            .clone();
        assert_eq!(
            m.item_read_done(
                &item,
                Ok(ItemAnswer::Task(Box::new(TaskDetail {
                    item: t2,
                    ..TaskDetail::default()
                }))),
                now(),
            ),
            Effect::None
        );

        // 2) If items_stale has a queued item and an in-flight host read FAILS, the error
        // path drains items_stale instead of returning Effect::None and stranding it.
        let hr = one_read(eff);
        m.reads
            .items_stale
            .insert((ItemKind::Decision, "hub-d1".into()));
        let err_drain = m.host_read_done(&hr, Err("peer timeout".into()), now());
        let drained = read_items(&err_drain);
        assert_eq!(drained.len(), 1);
        assert_eq!(
            (drained[0].kind, drained[0].id.as_str()),
            (ItemKind::Decision, "hub-d1")
        );
    }

    #[test]
    fn item_read_isnt_held_by_another_hosts_slow_full_read() {
        let mut m = following();

        // A whole read runs (waiting on its slowest host) when hub-t2 changes: its item read
        // starts at once, and answers first.
        let full = m.begin_refresh(&Slice::ALL).unwrap();
        let item = one_item_read(m.on_bus(&changed_id("hub", "tasks", "hub-t2")));
        assert_eq!((item.kind, item.id.as_str()), (ItemKind::Task, "hub-t2"));
        let mut t2 = m
            .view
            .tasks
            .iter()
            .find(|t| t.id == "hub-t2")
            .unwrap()
            .clone();
        let old_state = t2.state.clone();
        t2.state = "done".into();
        assert_ne!(old_state, "done");
        assert_eq!(
            m.item_read_done(
                &item,
                Ok(ItemAnswer::Task(Box::new(TaskDetail {
                    item: t2,
                    ..TaskDetail::default()
                }))),
                now(),
            ),
            Effect::None
        );
        let state = |m: &Model| {
            m.view
                .tasks
                .iter()
                .find(|t| t.id == "hub-t2")
                .unwrap()
                .state
                .clone()
        };
        assert_eq!(state(&m), "done");

        // The whole read lands later, with the row as it was when it started: the item
        // read's newer answer stays.
        assert_eq!(
            m.full_read_done(&full, Ok(quiet_view()), now()),
            Effect::None
        );
        assert_eq!(state(&m), "done");

        // A second change while the item's own read runs waits for that read, not for a
        // whole read; a whole read failing meanwhile doesn't drop it.
        let full = m.begin_refresh(&Slice::ALL).unwrap();
        let first = one_item_read(m.on_bus(&changed_id("hub", "tasks", "hub-t2")));
        assert_eq!(
            m.on_bus(&changed_id("hub", "tasks", "hub-t2")),
            Effect::None
        );
        assert_eq!(
            m.full_read_done(&full, Err("phone timed out".into()), now()),
            Effect::None
        );
        let t2 = m
            .view
            .tasks
            .iter()
            .find(|t| t.id == "hub-t2")
            .unwrap()
            .clone();
        let again = one_item_read(m.item_read_done(
            &first,
            Ok(ItemAnswer::Task(Box::new(TaskDetail {
                item: t2,
                ..TaskDetail::default()
            }))),
            now(),
        ));
        assert_eq!(again.id, "hub-t2");
        assert!(again.seq > first.seq);
    }

    #[test]
    fn changed_usage_reads_that_hosts_usage_fresh_only_while_wanted() {
        let mut m = following();

        // Wanted: one read, of that host's usage alone, bypassing peers' reply cache.
        let read = one_read(m.on_bus(&changed("phone", "usage")));
        assert_eq!(read.host, "phone");
        assert_eq!(read.slices, vec![Slice::Usage]);
        assert!(read.fresh);
        assert!(!read.departed);
        assert_eq!(
            m.host_read_done(&read, Ok(host_view("phone")), now()),
            Effect::None
        );

        // A turn ending reads that host's wanted slices, usage among them: the fallback for
        // a host whose widget doesn't announce.
        let turn = one_read(m.on_bus(&status("phone", "phone-shell", "Stop")));
        assert_eq!(turn.slices, Slice::HOST_ALL.to_vec());
        assert_eq!(
            m.host_read_done(&turn, Ok(host_view("phone")), now()),
            Effect::None
        );

        // A usage read failing (a transient timeout) leaves the host as it was: reachable,
        // not given up on, and read again on the next change.
        let read = one_read(m.on_bus(&changed("phone", "usage")));
        assert_eq!(
            m.host_read_done(&read, Err("peer timeout".into()), now()),
            Effect::None
        );
        let phone = m.view.hosts.iter().find(|h| h.host == "phone").unwrap();
        assert!(phone.reachable, "{phone:?}");
        assert_eq!(phone.error, "");
        assert!(!m.reads.failed.contains("phone"));
        let again = one_read(m.on_bus(&changed("phone", "usage")));
        assert_eq!(again.slices, vec![Slice::Usage]);
        assert_eq!(
            m.host_read_done(&again, Ok(host_view("phone")), now()),
            Effect::None
        );

        // A read with agents failing still marks the host unreachable.
        let turn = one_read(m.on_bus(&status("phone", "phone-shell", "Stop")));
        assert_eq!(
            m.host_read_done(&turn, Err("peer timeout".into()), now()),
            Effect::None
        );
        let phone = m.view.hosts.iter().find(|h| h.host == "phone").unwrap();
        assert!(!phone.reachable);
        assert!(m.reads.failed.contains("phone"));

        // Unwanted: no read; the slice is no longer loaded, so wanting it again reads it,
        // past peers' reply cache.
        m.unwant_slice(Slice::Usage);
        assert_eq!(m.on_bus(&changed("phone", "usage")), Effect::None);
        assert!(!m.reads.busy());
        assert_eq!(
            m.want_slice(Slice::Usage),
            Effect::Refresh {
                slices: vec![Slice::Usage],
                fresh: true,
            }
        );
    }

    #[test]
    fn rewanted_tasks_and_decisions_read_fresh() {
        let mut m = following();

        m.unwant_slice(Slice::Tasks);
        assert_eq!(
            m.want_slice(Slice::Tasks),
            Effect::Refresh {
                slices: vec![Slice::Tasks],
                fresh: true,
            }
        );
        let read = m.begin_refresh_with(&[Slice::Tasks], true).unwrap();
        assert_eq!(
            m.full_read_done(&read, Ok(quiet_view()), now()),
            Effect::None
        );

        // Wanted again while a whole read without it runs: the read queued after it is
        // fresh too.
        m.unwant_slice(Slice::Decisions);
        let agents = m.begin_refresh(&[Slice::Agents]).unwrap();
        assert_eq!(m.want_slice(Slice::Decisions), Effect::None);
        assert_eq!(
            refresh_effects(&m.full_read_done(&agents, Ok(quiet_view()), now())),
            vec![(vec![Slice::Decisions], true)]
        );
        let read = m.begin_refresh_with(&[Slice::Decisions], true).unwrap();
        assert_eq!(
            m.full_read_done(&read, Ok(quiet_view()), now()),
            Effect::None
        );

        // Wanted again while a whole read covering it runs: one that may answer from peers'
        // cache is followed by a fresh read of it; a fresh one does.
        m.unwant_slice(Slice::Tasks);
        let cached = m.begin_refresh(&Slice::ALL).unwrap();
        assert_eq!(m.want_slice(Slice::Tasks), Effect::None);
        assert_eq!(
            refresh_effects(&m.full_read_done(&cached, Ok(quiet_view()), now())),
            vec![(vec![Slice::Tasks], true)]
        );
        let read = m.begin_refresh_with(&[Slice::Tasks], true).unwrap();
        assert_eq!(
            m.full_read_done(&read, Ok(quiet_view()), now()),
            Effect::None
        );
        m.unwant_slice(Slice::Tasks);
        let fresh = m.begin_refresh_with(&Slice::ALL, true).unwrap();
        assert_eq!(m.want_slice(Slice::Tasks), Effect::None);
        assert_eq!(
            m.full_read_done(&fresh, Ok(quiet_view()), now()),
            Effect::None
        );

        // A host slice wanted again alone still takes peers' reply cache.
        m.unwant_slice(Slice::Friction);
        assert_eq!(
            m.want_slice(Slice::Friction),
            Effect::Refresh {
                slices: vec![Slice::Friction],
                fresh: false,
            }
        );
    }

    #[test]
    fn changed_item_id_validation_concurrency_cap_and_mismatched_reply_drop() {
        let mut m = following();

        // 1) Invalid ChangedEvent.id shapes are ignored (never spawn item reads).
        for bad in [
            "--help",
            "--json",
            "../hub-t1",
            "hub-d1", // decision id on tasks event
            "hub-t0",
            "hub-tabc",
            "hub-t1 extra",
        ] {
            assert_eq!(
                m.on_bus(&changed_id("hub", "tasks", bad)),
                Effect::None,
                "bad task id {bad:?} must be rejected"
            );
        }
        assert_eq!(
            m.on_bus(&changed_id("hub", "decisions", "hub-t1")),
            Effect::None,
            "task id on decisions event must be rejected"
        );
        assert!(m.reads.items_in_flight.is_empty());

        // 2) Concurrent item reads are capped at MAX_IN_FLIGHT_ITEM_READS; the next falls
        // back to a single slice refresh.
        let mut in_flight = Vec::new();
        for n in 1..=MAX_IN_FLIGHT_ITEM_READS {
            let id = format!("hub-t{n}");
            let r = one_item_read(m.on_bus(&changed_id("hub", "tasks", &id)));
            assert_eq!(r.id, id);
            in_flight.push(r);
        }
        assert_eq!(m.reads.items_in_flight.len(), MAX_IN_FLIGHT_ITEM_READS);
        let overflow = m.on_bus(&changed_id(
            "hub",
            "tasks",
            &format!("hub-t{}", MAX_IN_FLIGHT_ITEM_READS + 1),
        ));
        assert_eq!(
            overflow,
            Effect::Refresh {
                slices: vec![Slice::Tasks],
                fresh: true,
            }
        );

        // 3) Reply whose row.id differs from requested read.id is dropped cleanly.
        let req = &in_flight[0]; // requested hub-t1
        let orig_t2 = m
            .view
            .tasks
            .iter()
            .find(|t| t.id == "hub-t2")
            .unwrap()
            .clone();
        let mut wrong = orig_t2.clone();
        wrong.title = "SPOOFED OVERWRITE".into();
        assert_eq!(
            m.item_read_done(
                req,
                Ok(ItemAnswer::Task(Box::new(TaskDetail {
                    item: wrong,
                    ..TaskDetail::default()
                }))),
                now(),
            ),
            Effect::None
        );
        assert_eq!(
            m.view.tasks.iter().find(|t| t.id == "hub-t2").unwrap(),
            &orig_t2,
            "mismatched reply must not mutate hub-t2"
        );
        assert!(!m.task_details.contains_key("hub-t1"));
        assert!(!m.task_details.contains_key("hub-t2"));
    }

    #[test]
    fn failed_item_read_surfaces_reason_on_selected_row() {
        let mut m = model();
        let t1_line = m
            .task_lines
            .iter()
            .position(
                |l| matches!(l, TaskLine::Item { index } if m.view.tasks[*index].id == "hub-t1"),
            )
            .unwrap();
        let read = one_item_read(m.select_task_line(t1_line));
        assert_eq!(
            m.item_read_done(&read, Err("store bus timeout\nsecond line".into()), now()),
            Effect::None
        );
        assert_eq!(m.task_detail_error(), Some("store bus timeout second line"));
        let i = m.task().unwrap();
        let detail = tasks::detail(&m.view, i, m.task_detail(), m.task_detail_error(), now());
        assert!(
            detail.contains("unavailable: store bus timeout second line"),
            "{detail}"
        );

        // A subsequent successful detail read clears the row error.
        let read2 = one_item_read(m.select_task_line(t1_line));
        let row = m.view.tasks[i].clone();
        assert_eq!(
            m.item_read_done(
                &read2,
                Ok(ItemAnswer::Task(Box::new(TaskDetail {
                    item: row,
                    ..TaskDetail::default()
                }))),
                now(),
            ),
            Effect::None
        );
        assert_eq!(m.task_detail_error(), None);
    }

    #[test]
    fn task_and_decision_draft_inputs_clear_when_selection_changes() {
        let mut m = model();

        let t1_line = m
            .task_lines
            .iter()
            .position(
                |l| matches!(l, TaskLine::Item { index } if m.view.tasks[*index].id == "hub-t1"),
            )
            .unwrap();
        let t2_line = m
            .task_lines
            .iter()
            .position(
                |l| matches!(l, TaskLine::Item { index } if m.view.tasks[*index].id == "hub-t2"),
            )
            .unwrap();
        let _ = m.select_task_line(t1_line);
        m.set_task_block_reason("waiting on review");
        // Re-selecting the same task keeps the draft.
        let _ = m.select_task_line(t1_line);
        assert_eq!(m.task_block_reason, "waiting on review");
        // Selecting a different task clears the draft.
        let _ = m.select_task_line(t2_line);
        assert_eq!(m.task_block_reason, "");

        let d1_line = m
            .decision_lines
            .iter()
            .position(|l| {
                matches!(l, DecisionLine::Item { index } if m.view.decisions[*index].id == "hub-d1")
            })
            .unwrap();
        let d2_line = m
            .decision_lines
            .iter()
            .position(|l| {
                matches!(l, DecisionLine::Item { index } if m.view.decisions[*index].id == "hub-d2")
            })
            .unwrap();
        let _ = m.select_decision_line(d1_line);
        m.set_decision_option("A");
        m.set_decision_answer_text("Ship edges first");
        // Re-selecting the same decision keeps the drafts.
        let _ = m.select_decision_line(d1_line);
        assert_eq!(m.decision_option, "A");
        assert_eq!(m.decision_answer_text, "Ship edges first");
        // Selecting a different decision clears both drafts.
        let _ = m.select_decision_line(d2_line);
        assert_eq!(m.decision_option, "");
        assert_eq!(m.decision_answer_text, "");

        // If the selected task or decision vanishes on reload, drafts clear too.
        m.set_task_block_reason("temporary");
        m.set_decision_option("B");
        m.set_decision_answer_text("do B");
        let mut gone = m.view.clone();
        gone.tasks.clear();
        gone.decisions.clear();
        m.set_view(gone, now());
        assert_eq!(m.selected_task, None);
        assert_eq!(m.task_block_reason, "");
        assert_eq!(m.selected_decision, None);
        assert_eq!(m.decision_option, "");
        assert_eq!(m.decision_answer_text, "");
    }

    #[test]
    fn model_keeps_departed_rows_apart_from_live_rows_and_running_counts() {
        let mut m = following();
        let running_before = m.running_agents_count();
        let live_before = m.live_agents("hub").len();
        assert!(m.departed_agents("hub").is_empty());

        // Inject a departed row (including one with non-ended status) into hub's view.
        let mut v = m.view.clone();
        v.hosts[0].agents.push(AgentRow {
            name: "gone".into(),
            backend: "claude".into(),
            status: "ended".into(),
            end_reason: "closed".into(),
            ended_at: "2026-12-04T10:00:00Z".into(),
            live: false,
            attached: Some(false),
            resumable: false,
            ..Default::default()
        });
        v.hosts[0].agents.push(AgentRow {
            name: "gone-stale-status".into(),
            backend: "agy".into(),
            status: "processing".into(),
            ended_at: "2026-12-04T10:05:00Z".into(),
            live: false,
            attached: Some(false),
            resumable: false,
            ..Default::default()
        });
        m.set_view(v, now());

        assert_eq!(m.live_agents("hub").len(), live_before);
        assert_eq!(m.departed_agents("hub").len(), 2);
        assert_eq!(
            m.running_agents_count(),
            running_before,
            "departed rows must never count as running"
        );
        assert!(
            !m.agent_lines.iter().any(|l| matches!(
                l,
                AgentLine::Agent { host, agent, .. }
                    if matches!(m.view.hosts[*host].agents[*agent].name.as_str(), "gone" | "gone-stale-status")
            )),
            "departed rows must not appear in agent_lines"
        );
        let gone = m.find_departed_agent("hub", "gone").unwrap();
        assert!(!gone.live && !gone.ended_at.is_empty() && !gone.resumable);
        // Recorded-ended agent (`builder`) stays live, NOT departed.
        assert!(m.find_departed_agent("hub", "builder").is_none());
        assert!(
            m.live_agents("hub")
                .iter()
                .any(|a| a.name == "builder" && a.live && a.status == "ended")
        );

        // Late status event or message event for a departed agent must NOT mutate or revive it.
        let _ = m.on_bus(&status("hub", "gone", "PreToolUse"));
        let gone_after = m.find_departed_agent("hub", "gone").unwrap();
        assert!(!gone_after.live && gone_after.status == "ended");

        let late_msg = BusLine::Message(MessageLine {
            r#type: String::new(),
            id: 999,
            msg: "hub:999".into(),
            origin: "hub".into(),
            from: "lead@hub".into(),
            to: "gone@hub".into(),
            at: agent_manage::Time::parse_rfc3339("2026-12-04T10:10:00Z").unwrap(),
            state: "held".into(),
            via: "local".into(),
            preview: "too late".into(),
        });
        assert_eq!(m.on_bus(&late_msg), Effect::None);
        assert_eq!(m.find_departed_agent("hub", "gone").unwrap().held, 0);

        // Removing a selected live agent flips it to departed, removes it from agent_lines,
        // and clears selected_agent.
        let lead_line = m
            .agent_lines
            .iter()
            .position(|l| {
                matches!(l, AgentLine::Agent { host, agent, .. } if m.view.hosts[*host].agents[*agent].name == "lead")
            })
            .unwrap();
        let _ = m.select_agent_line(lead_line);
        assert_eq!(
            m.selected_agent.as_ref().map(|k| k.name.as_str()),
            Some("lead")
        );
        let removed = BusLine::Agent {
            host: "hub".into(),
            agent: "lead".into(),
            change: "removed".into(),
            reason: "cleanup".into(),
        };
        let _ = m.on_bus(&removed);
        assert_eq!(m.selected_agent, None);
        assert!(!m.live_agents("hub").iter().any(|a| a.name == "lead"));
        let dep_lead = m.find_departed_agent("hub", "lead").unwrap();
        assert!(!dep_lead.live && dep_lead.attached == Some(false) && !dep_lead.resumable);
    }

    #[test]
    fn departed_reads_run_only_on_full_and_removed_and_routine_reads_keep_departed() {
        let mut m = following();
        let mut v = m.view.clone();
        v.hosts[0].agents.push(AgentRow {
            name: "gone".into(),
            backend: "claude".into(),
            status: "ended".into(),
            end_reason: "closed".into(),
            ended_at: "2026-12-04T10:00:00Z".into(),
            live: false,
            attached: Some(false),
            resumable: false,
            ..Default::default()
        });
        v.hosts[0].departed_omitted = 4;
        m.set_view(v, now());

        // 1. Stop, SessionStart, and waiting status reads all have departed == false,
        //    and merging their live-only replies preserves existing departed rows and omitted count.
        for ev in [
            status("hub", "lead", "Stop"),
            status("hub", "lead", "SessionStart"),
            BusLine::Status(crate::follow::StatusEvent {
                host: "hub".into(),
                agent: "lead".into(),
                status: "waiting".into(),
                event: "PermissionRequest".into(),
                ..Default::default()
            }),
        ] {
            let r = one_read(m.on_bus(&ev));
            assert!(
                !r.departed,
                "routine status/turn read must not ask for --departed: {ev:?} -> {r:?}"
            );
            let mut reply = m.view.clone();
            reply.hosts[0].agents.retain(|a| a.live);
            reply.hosts[0].departed_omitted = 0;
            let _ = m.host_read_done(&r, Ok(reply), now());
            assert!(
                m.find_departed_agent("hub", "gone").is_some(),
                "routine read must keep existing departed rows"
            );
            assert_eq!(m.view.hosts[0].departed_omitted, 4);
        }

        // 2. Spawning an agent whose name was departed has departed == false and drops the
        //    stale departed row for that name once the live agent appears.
        let spawn_read = one_read(m.on_bus(&BusLine::Agent {
            host: "hub".into(),
            agent: "gone".into(),
            change: "spawned".into(),
            reason: String::new(),
        }));
        assert!(!spawn_read.departed);
        let mut live_again = m.view.clone();
        live_again.hosts[0].agents.retain(|a| a.live);
        live_again.hosts[0].agents.push(AgentRow {
            name: "gone".into(),
            backend: "claude".into(),
            status: "idle".into(),
            live: true,
            attached: Some(true),
            ..Default::default()
        });
        let _ = m.host_read_done(&spawn_read, Ok(live_again), now());
        assert!(m.find_departed_agent("hub", "gone").is_none());
        assert!(
            m.live_agents("hub")
                .iter()
                .any(|a| a.name == "gone" && a.live)
        );

        // 3. `removed` asks with departed == true and replaces departed rows + omitted count.
        let rem_read = one_read(m.on_bus(&BusLine::Agent {
            host: "hub".into(),
            agent: "gone".into(),
            change: "removed".into(),
            reason: "cleanup".into(),
        }));
        assert!(rem_read.departed, "removed event must set departed = true");
        let mut dep_reply = m.view.clone();
        dep_reply.hosts[0].agents.retain(|a| a.name != "gone");
        dep_reply.hosts[0].agents.push(AgentRow {
            name: "gone".into(),
            backend: "claude".into(),
            status: "ended".into(),
            end_reason: "closed".into(),
            ended_at: "2026-12-05T01:00:00Z".into(),
            live: false,
            attached: Some(false),
            resumable: false,
            ..Default::default()
        });
        dep_reply.hosts[0].departed_omitted = 6;
        let _ = m.host_read_done(&rem_read, Ok(dep_reply), now());
        assert_eq!(
            m.find_departed_agent("hub", "gone")
                .unwrap()
                .ended_at
                .as_str(),
            "2026-12-05T01:00:00Z"
        );
        assert_eq!(m.view.hosts[0].departed_omitted, 6);

        // 4. `removed` arriving while a routine read is in flight queues stale_departed, so the
        //    drained follow-up HostRead asks with departed == true.
        let in_flight = one_read(m.on_bus(&status("hub", "lead", "Stop")));
        assert!(!in_flight.departed);
        assert_eq!(
            m.on_bus(&BusLine::Agent {
                host: "hub".into(),
                agent: "lead".into(),
                change: "removed".into(),
                reason: "cleanup".into(),
            }),
            Effect::None
        );
        let mut live_only = m.view.clone();
        live_only.hosts[0].agents.retain(|a| a.live);
        let follow_up = one_read(m.host_read_done(&in_flight, Ok(live_only), now()));
        assert!(
            follow_up.departed,
            "follow-up after queued removed must set departed = true"
        );
    }

    #[test]
    fn hosts_filter_follows_tasks_host_for_fleet_slices_and_restarts_on_change() {
        let mut m = Model::with_slices([Slice::Agents, Slice::Tasks, Slice::Decisions])
            .with_hosts(["laptop"]);
        assert_eq!(m.follow_hosts(), vec!["laptop"]);

        let _ = m.start_follow();
        let read = m
            .begin_refresh_with(&[Slice::Agents, Slice::Tasks, Slice::Decisions], true)
            .unwrap();

        // First full read returns only laptop as a host row, with tasks_host = "hub".
        let mut initial = fixture::view(now());
        initial.hosts.retain(|h| h.host == "laptop");
        initial.tasks_host = "hub".into();
        let eff = m.full_read_done(&read, Ok(initial.clone()), now());
        assert_eq!(m.follow_hosts(), vec!["laptop", "hub"]);
        assert!(
            matches!(&eff, Effect::RestartFollow { hosts } if hosts == &vec!["laptop".to_string(), "hub".to_string()]),
            "discovering tasks_host outside hosts must restart follow: {eff:?}"
        );

        // Re-reading with the same tasks_host must NOT restart follow again.
        let read2 = m
            .begin_refresh_with(&[Slice::Agents, Slice::Tasks, Slice::Decisions], true)
            .unwrap();
        let eff2 = m.full_read_done(&read2, Ok(initial.clone()), now());
        assert_eq!(eff2, Effect::None);

        // A `changed tasks` event from hub (store host) still refreshes tasks!
        let item_eff = m.on_bus(&BusLine::Changed {
            host: "hub".into(),
            what: "tasks".into(),
            id: "hub-t9".into(),
        });
        assert!(
            matches!(item_eff, Effect::ReadItems(ref items) if items.len() == 1 && items[0].id == "hub-t9"),
            "changed tasks on store host must refresh task: {item_eff:?}"
        );
        let fleet_eff = m.on_bus(&BusLine::Changed {
            host: "hub".into(),
            what: "tasks".into(),
            id: String::new(),
        });
        assert_eq!(
            fleet_eff,
            Effect::Refresh {
                slices: vec![Slice::Tasks],
                fresh: true,
            }
        );

        // Non-fleet events from hub (status, agent, alive up) must NOT add hub or read hub's host slices.
        assert_eq!(m.on_bus(&status("hub", "lead", "Stop")), Effect::None);
        assert_eq!(
            m.on_bus(&BusLine::Agent {
                host: "hub".into(),
                agent: "lead".into(),
                change: "spawned".into(),
                reason: String::new(),
            }),
            Effect::None
        );
        assert_eq!(
            m.on_bus(&BusLine::Alive {
                host: "hub".into(),
                up: true,
            }),
            Effect::None
        );
        assert_eq!(m.host_names(), vec!["laptop"]);

        // Dropping fleet slices removes hub from follow_hosts and restarts follow.
        let drop_fleet = m.set_wanted_slices([Slice::Agents]);
        assert_eq!(m.follow_hosts(), vec!["laptop"]);
        assert_eq!(
            drop_fleet,
            Effect::RestartFollow {
                hosts: vec!["laptop".into()],
            }
        );

        // Re-enabling Tasks adds hub back and restarts follow + refreshes Tasks.
        let add_tasks = m.set_wanted_slices([Slice::Agents, Slice::Tasks]);
        assert_eq!(m.follow_hosts(), vec!["laptop", "hub"]);
        let has_restart = matches!(
            &add_tasks,
            Effect::Batch(es) if es.contains(&Effect::RestartFollow { hosts: vec!["laptop".into(), "hub".into()] })
        );
        assert!(has_restart, "expected RestartFollow in {add_tasks:?}");
        assert!(
            !refresh_effects(&add_tasks).is_empty(),
            "expected Refresh for Tasks in {add_tasks:?}"
        );

        // Changing tasks_host to hub2 restarts follow with [laptop, hub2].
        let read3 = m.begin_refresh_with(&[Slice::Tasks], false).unwrap();
        let mut moved = initial;
        moved.tasks_host = "hub2".into();
        let eff3 = m.full_read_done(&read3, Ok(moved), now());
        assert_eq!(m.follow_hosts(), vec!["laptop", "hub2"]);
        assert_eq!(
            eff3,
            Effect::RestartFollow {
                hosts: vec!["laptop".into(), "hub2".into()],
            }
        );
    }

    #[test]
    fn set_hosts_prunes_view_drops_in_flight_reads_and_restarts_follow() {
        let mut m = following();
        assert!(m.host_names().contains(&"hub".to_string()));
        assert!(m.host_names().contains(&"laptop".to_string()));
        assert!(m.host_names().contains(&"phone".to_string()));

        // Select an agent on phone and start an in-flight per-host read for phone.
        let phone_line = m
            .agent_lines
            .iter()
            .position(|l| {
                matches!(l, AgentLine::Agent { host, .. } if m.view.hosts[*host].host == "phone")
            })
            .unwrap();
        let _ = m.select_agent_line(phone_line);
        assert_eq!(
            m.selected_agent.as_ref().map(|k| k.host.as_str()),
            Some("phone")
        );
        let phone_read = one_read(m.on_bus(&status("phone", "phone-shell", "Stop")));
        assert_eq!(phone_read.host, "phone");

        // Switch host filter to ["laptop"] only: prunes view.hosts immediately, clears
        // phone's selection, and returns RestartFollow + Refresh.
        let eff = m.set_hosts(["laptop"]);
        assert_eq!(m.host_names(), vec!["laptop"]);
        assert_eq!(m.selected_agent, None);
        let has_restart = matches!(
            &eff,
            Effect::Batch(es) if es.iter().any(|e| matches!(e, Effect::RestartFollow { hosts } if hosts.first().map(String::as_str) == Some("laptop")))
        );
        assert!(has_restart, "expected RestartFollow in {eff:?}");
        assert!(
            !refresh_effects(&eff).is_empty(),
            "expected Refresh in {eff:?}"
        );

        // No-op when called again with the same host list.
        assert_eq!(m.set_hosts(["laptop"]), Effect::None);

        // In-flight per-host read for removed host "phone" is dropped when it lands.
        let full_fix = fixture::view(now());
        assert_eq!(
            m.host_read_done(&phone_read, Ok(full_fix.clone()), now()),
            Effect::None
        );
        assert_eq!(
            m.host_names(),
            vec!["laptop"],
            "removed host must not reappear from in-flight HostRead"
        );

        // Even an older full read containing all hosts is pruned to ["laptop"].
        let r = m.begin_refresh_with(&Slice::ALL, true).unwrap();
        let _ = m.full_read_done(&r, Ok(full_fix), now());
        assert_eq!(m.host_names(), vec!["laptop"]);
    }

    #[test]
    fn per_slice_backstop_refreshes_exact_slices_and_gates_per_slice_on_host_ver() {
        let mut m = following();
        m.set_wanted_slices([
            Slice::Agents,
            Slice::Sessions,
            Slice::Friction,
            Slice::Data,
            Slice::Tasks,
            Slice::Decisions,
        ]);

        // Seed all wanted slices on hub at ("inst-1", 10) via a completed full read.
        let r0 = m.begin_refresh(&Slice::ALL).unwrap();
        let mut init = quiet_view();
        init.tasks_host = "hub".into();
        for h in &mut init.hosts {
            if h.host == "hub" {
                h.bus_instance = "inst-1".into();
                h.host_ver = 10;
            }
        }
        assert_eq!(m.full_read_done(&r0, Ok(init), now()), Effect::None);

        // 1. Every host slice (`agents`, `sessions`, `friction`) refreshes ONLY its
        //    own slice with `fresh = false` when newer, and skips when `<= shown`.
        for (what, slice) in [
            ("agents", Slice::Agents),
            ("sessions", Slice::Sessions),
            ("friction", Slice::Friction),
        ] {
            let ev = changed("hub", what);
            assert_eq!(m.on_bus_at(&ev, "inst-1", 9), Effect::None);
            assert_eq!(m.on_bus_at(&ev, "inst-1", 10), Effect::None);

            let r1 = one_read(m.on_bus_at(&ev, "inst-1", 11));
            assert_eq!(r1.host, "hub");
            assert_eq!(r1.slices, vec![slice]);
            assert!(!r1.fresh, "stamped {what} backstop must keep fresh=false");
            assert!(!r1.departed);

            // Coalesce while in flight: answer landing at >= pending emits zero follow-up.
            assert_eq!(m.on_bus_at(&ev, "inst-1", 12), Effect::None);
            let mut hv1 = host_view("hub");
            hv1.hosts[0].slices = vec![slice];
            hv1.hosts[0].bus_instance = "inst-1".into();
            hv1.hosts[0].host_ver = 12;
            assert_eq!(
                m.host_read_done(&r1, Ok(hv1), now()),
                Effect::None,
                "in-flight {what} read landing at >= pending must coalesce"
            );

            // In-flight answer landing OLDER than pending emits one follow-up for that slice.
            let r2 = one_read(m.on_bus_at(&ev, "inst-1", 13));
            assert_eq!(m.on_bus_at(&ev, "inst-1", 14), Effect::None);
            let mut hv2 = host_view("hub");
            hv2.hosts[0].slices = vec![slice];
            hv2.hosts[0].bus_instance = "inst-1".into();
            hv2.hosts[0].host_ver = 13;
            let follow = one_read(m.host_read_done(&r2, Ok(hv2), now()));
            assert_eq!(follow.slices, vec![slice]);
            assert!(!follow.fresh);
            let mut hv3 = host_view("hub");
            hv3.hosts[0].slices = vec![slice];
            hv3.hosts[0].bus_instance = "inst-1".into();
            hv3.hosts[0].host_ver = 14;
            assert_eq!(m.host_read_done(&follow, Ok(hv3), now()), Effect::None);
        }

        // 2. `changed(state)` refreshes `Slice::Agents` (per-slice `host_ver`-gated),
        //    while OP_FLEET-only backstop slices (`jobs`, `findings`, `fleet`) emit
        //    no unnecessary `Slice::Agents` reads.
        assert_eq!(
            m.on_bus_at(&changed("hub", "state"), "inst-1", 14),
            Effect::None
        );
        let r_state = one_read(m.on_bus_at(&changed("hub", "state"), "inst-1", 15));
        assert_eq!(r_state.slices, vec![Slice::Agents]);
        assert!(!r_state.fresh);
        let mut hv_state = host_view("hub");
        hv_state.hosts[0].slices = vec![Slice::Agents];
        hv_state.hosts[0].bus_instance = "inst-1".into();
        hv_state.hosts[0].host_ver = 15;
        assert_eq!(
            m.host_read_done(&r_state, Ok(hv_state), now()),
            Effect::None
        );
        for fleet_only in ["jobs", "findings", "fleet"] {
            assert_eq!(
                m.on_bus_at(&changed("hub", fleet_only), "inst-1", 16),
                Effect::None,
                "OP_FLEET-only changed({fleet_only}) must not trigger Slice::Agents read"
            );
        }

        // 3. Fleet slices (`tasks`, `decisions`) gate per slice on `host_ver` and
        //    refresh ONLY their exact fleet slice (`fresh = false`).
        for (what, slice) in [("tasks", Slice::Tasks), ("decisions", Slice::Decisions)] {
            let ev = changed("hub", what);
            assert_eq!(m.on_bus_at(&ev, "inst-1", 10), Effect::None);
            assert_eq!(
                m.on_bus_at(&ev, "inst-1", 11),
                Effect::Refresh {
                    slices: vec![slice],
                    fresh: false,
                }
            );
        }

        // 3. Fresh bus_instance (after bus restart) with lower host_ver is NOT skipped.
        let r_restart = one_read(m.on_bus_at(&changed("hub", "agents"), "inst-2", 2));
        assert_eq!(r_restart.slices, vec![Slice::Agents]);
        assert!(!r_restart.fresh);
        let mut hv_restart = host_view("hub");
        hv_restart.hosts[0].slices = vec![Slice::Agents];
        hv_restart.hosts[0].bus_instance = "inst-2".into();
        hv_restart.hosts[0].host_ver = 2;
        assert_eq!(
            m.host_read_done(&r_restart, Ok(hv_restart), now()),
            Effect::None
        );

        // 4. Fallback `changed(store)` refreshes non-Agents wanted views too (never blind).
        let mut sessions_only = following();
        sessions_only.set_wanted_slices([Slice::Sessions]);
        let r_sess = one_read(sessions_only.on_bus_at(&changed("hub", "store"), "inst-1", 5));
        assert_eq!(r_sess.slices, vec![Slice::Sessions]);
        assert!(!r_sess.fresh);

        let mut tasks_only = following();
        tasks_only.set_wanted_slices([Slice::Tasks]);
        tasks_only.view.tasks_host = "hub".into();
        assert_eq!(
            tasks_only.on_bus_at(&changed("hub", "store"), "inst-1", 5),
            Effect::Refresh {
                slices: vec![Slice::Tasks],
                fresh: false,
            }
        );
    }

    #[test]
    fn per_slice_gating_avoids_cross_slice_suppression_preserves_read_again_and_clears_on_err() {
        let mut m = following();
        m.set_wanted_slices([Slice::Agents, Slice::Friction, Slice::Sessions]);

        // Seed all 3 host slices at ("inst-1", 10).
        let r0 = m
            .begin_refresh(&[Slice::Agents, Slice::Friction, Slice::Sessions])
            .unwrap();
        let mut init = quiet_view();
        for h in &mut init.hosts {
            if h.host == "hub" {
                h.bus_instance = "inst-1".into();
                h.host_ver = 10;
            }
        }
        assert_eq!(m.full_read_done(&r0, Ok(init), now()), Effect::None);

        // 1. No cross-slice suppression: an in-flight `Friction` read landing at
        //    `host_ver = 12` must NOT suppress a pending `Agents` refresh at `12`!
        let r_fric = one_read(m.on_bus(&changed("hub", "friction")));
        assert_eq!(r_fric.slices, vec![Slice::Friction]);
        assert_eq!(
            m.on_bus_at(&changed("hub", "agents"), "inst-1", 12),
            Effect::None
        );
        let mut hv_fric = host_view("hub");
        hv_fric.hosts[0].slices = vec![Slice::Friction];
        hv_fric.hosts[0].bus_instance = "inst-1".into();
        hv_fric.hosts[0].host_ver = 12;
        let r_agents = one_read(m.host_read_done(&r_fric, Ok(hv_fric), now()));
        assert_eq!(
            r_agents.slices,
            vec![Slice::Agents],
            "Friction landing at v12 must not suppress pending Agents at v12"
        );
        assert!(!r_agents.fresh);

        // 2. `read_again` merges BOTH `stale` (Friction) AND unsatisfied
        //    `pending_slice_vers` (Sessions at v15) without dropping either!
        assert_eq!(m.on_bus(&changed("hub", "friction")), Effect::None);
        assert_eq!(
            m.on_bus_at(&changed("hub", "sessions"), "inst-1", 15),
            Effect::None
        );
        let mut hv_agents = host_view("hub");
        hv_agents.hosts[0].slices = vec![Slice::Agents];
        hv_agents.hosts[0].bus_instance = "inst-1".into();
        hv_agents.hosts[0].host_ver = 12;
        let merged = one_read(m.host_read_done(&r_agents, Ok(hv_agents), now()));
        assert_eq!(
            merged.slices,
            vec![Slice::Sessions, Slice::Friction],
            "read_again must merge stale slices with pending version-gated slices"
        );
        assert!(
            merged.fresh,
            "merged read including unstamped stale stays fresh=true"
        );
        let mut hv_merged = host_view("hub");
        hv_merged.hosts[0].slices = vec![Slice::Sessions, Slice::Friction];
        hv_merged.hosts[0].bus_instance = "inst-1".into();
        hv_merged.hosts[0].host_ver = 15;
        assert_eq!(
            m.host_read_done(&merged, Ok(hv_merged), now()),
            Effect::None
        );

        // 3. Low #4: `host_read_done` Err path clears pending host-slice entries for that host.
        let r_err = one_read(m.on_bus_at(&changed("hub", "agents"), "inst-1", 20));
        assert_eq!(
            m.on_bus_at(&changed("hub", "friction"), "inst-1", 21),
            Effect::None
        );
        assert!(
            m.reads
                .pending_slice_vers
                .contains_key(&("hub".to_string(), Slice::Friction))
        );
        assert_eq!(
            m.host_read_done(&r_err, Err("timed out".into()), now()),
            Effect::None
        );
        assert!(
            !m.reads
                .pending_slice_vers
                .keys()
                .any(|(h, s)| h == "hub" && s.is_host()),
            "host_read_done Err must clear host pending_slice_vers entries"
        );

        // 4. Stamped `changed(tasks)` arriving while a non-Tasks full read is in
        //    flight stays queued and triggers `Refresh { slices: [Tasks], fresh: false }`
        //    when that full read finishes without Tasks.
        let mut mf = following();
        mf.set_wanted_slices([Slice::Agents, Slice::Tasks]);
        mf.view.tasks_host = "hub".into();
        let full_agents = mf.begin_refresh(&[Slice::Agents]).unwrap();
        assert_eq!(
            mf.on_bus_at(&changed("hub", "tasks"), "inst-1", 30),
            Effect::None
        );
        let mut ans = quiet_view();
        ans.tasks_host = "hub".into();
        for h in &mut ans.hosts {
            if h.host == "hub" {
                h.slices = vec![Slice::Agents];
                h.bus_instance = "inst-1".into();
                h.host_ver = 30;
            }
        }
        assert_eq!(
            mf.full_read_done(&full_agents, Ok(ans), now()),
            Effect::Refresh {
                slices: vec![Slice::Tasks],
                fresh: false,
            }
        );
    }

    #[test]
    fn on_event_at_handles_kinded_events_ignores_focus_and_feeds_item_read_answer() {
        use agent_wire::{
            ChangedEvent, ClientFocus, Decision, DecisionKind, FocusEvent, KindedEvent, TaskItem,
            TaskReply, TaskState, Time, tasks as wire_tasks,
        };

        let at = Time::date_utc(2026, 12, 9, 12, 0, 0, 0);
        let mut m = following();
        m.set_wanted_slices([Slice::Agents, Slice::Tasks, Slice::Decisions]);
        m.may_restart = false;

        // Focus and ClientFocus map to None and must not set `may_restart` or trigger reads.
        assert_eq!(
            m.on_event_at(
                &KindedEvent::Focus(FocusEvent {
                    host: "hub".into(),
                    agent: "lead".into(),
                    at,
                    ..Default::default()
                }),
                "inst-1",
                10,
            ),
            Effect::None
        );
        assert_eq!(
            m.on_event_at(
                &KindedEvent::ClientFocus(ClientFocus {
                    client: "wall".into(),
                    target_host: "hub".into(),
                    ns: "agents".into(),
                    terminal: "agent-lead".into(),
                    session: "agent-lead".into(),
                    agent: Some("lead".into()),
                    for_bot: None,
                    at,
                    ..Default::default()
                }),
                "inst-1",
                11,
            ),
            Effect::None
        );
        assert!(
            !m.may_restart,
            "ignored Focus/ClientFocus events must not mark the stream proven"
        );

        // Stamped `KindedEvent::Changed(agents)` gates per-slice refresh identically to on_bus_at.
        let r1 = one_read(m.on_event_at(
            &KindedEvent::Changed(ChangedEvent {
                host: "hub".into(),
                what: "agents".into(),
                id: String::new(),
                at,
            }),
            "inst-1",
            12,
        ));
        assert!(m.may_restart);
        assert_eq!(r1.slices, vec![Slice::Agents]);
        let mut hv = host_view("hub");
        hv.hosts[0].slices = vec![Slice::Agents];
        hv.hosts[0].bus_instance = "inst-1".into();
        hv.hosts[0].host_ver = 15;
        assert_eq!(m.host_read_done(&r1, Ok(hv), now()), Effect::None);
        assert_eq!(
            m.on_event_at(
                &KindedEvent::Changed(ChangedEvent {
                    host: "hub".into(),
                    what: "agents".into(),
                    id: String::new(),
                    at,
                }),
                "inst-1",
                15,
            ),
            Effect::None,
            "snapshot already at host_ver 15 must suppress redundant refresh"
        );

        // Changed(tasks, id) -> ItemRead -> ItemRead::answer(TaskReply::Detail) -> item_read_done.
        let eff = m.on_event_at(
            &KindedEvent::Changed(ChangedEvent {
                host: "hub".into(),
                what: "tasks".into(),
                id: "hub-t77".into(),
                at,
            }),
            "inst-1",
            16,
        );
        let item_read = match eff {
            Effect::ReadItems(mut xs) => {
                assert_eq!(xs.len(), 1);
                xs.pop().unwrap()
            }
            other => panic!("expected ReadItems, got {other:?}"),
        };
        let reply = TaskReply::Detail(wire_tasks::TaskDetail {
            item: TaskItem {
                id: "hub-t77".into(),
                title: "from rpc".into(),
                state: TaskState::Review,
                created_at: at,
                updated_at: at,
                version: 3,
                ..Default::default()
            },
            ..Default::default()
        });
        let ans = item_read.answer(reply);
        assert_eq!(m.item_read_done(&item_read, ans, now()), Effect::None);
        assert_eq!(
            m.task_details
                .get("hub-t77")
                .map(|d| (d.item.title.as_str(), d.item.state.as_str())),
            Some(("from rpc", "review"))
        );

        // Changed(decisions, id) -> ItemRead -> ItemRead::answer(TaskReply::DecisionDetail) -> item_read_done.
        let eff = m.on_event(&KindedEvent::Changed(ChangedEvent {
            host: "hub".into(),
            what: "decisions".into(),
            id: "hub-d8".into(),
            at,
        }));
        let dec_read = match eff {
            Effect::ReadItems(mut xs) => {
                assert_eq!(xs.len(), 1);
                xs.pop().unwrap()
            }
            other => panic!("expected ReadItems, got {other:?}"),
        };
        let dec_reply = TaskReply::DecisionDetail(wire_tasks::DecisionDetail {
            decision: Decision {
                id: "hub-d8".into(),
                kind: DecisionKind::Push,
                question: "Push branch?".into(),
                asked_at: at,
                ..Default::default()
            },
            ..Default::default()
        });
        let dec_ans = dec_read.answer(dec_reply);
        assert_eq!(m.item_read_done(&dec_read, dec_ans, now()), Effect::None);
        assert_eq!(
            m.decision_details
                .get("hub-d8")
                .map(|d| d.decision.question.as_str()),
            Some("Push branch?")
        );
    }

    #[test]
    fn practice_slice_refreshes_on_changed_practice_and_friction_only_while_wanted() {
        use agent_wire::events::{ChangedEvent, KindedEvent};

        let mut m = Model::new();
        let _ = m.start_follow();
        let at = agent_wire::Time::parse_rfc3339("2026-12-09T10:00:00Z").unwrap();
        let initial = View {
            at: "2026-12-09T10:00:00Z".into(),
            host: "hub".into(),
            hosts: vec![HostView {
                host: "hub".into(),
                bus_instance: "inst-1".into(),
                host_ver: 1,
                reachable: true,
                slices: vec![Slice::Agents],
                ..Default::default()
            }],
            ..Default::default()
        };
        m.set_view(initial, now());

        // Not wanted yet -> changed(practice) is a no-op.
        assert_eq!(
            m.on_event_at(
                &KindedEvent::Changed(ChangedEvent {
                    host: "hub".into(),
                    what: "practice".into(),
                    id: String::new(),
                    at,
                }),
                "inst-1",
                2,
            ),
            Effect::None
        );

        // Want Slice::Practice -> triggers immediate Refresh for Practice only.
        assert_eq!(
            m.want_slice(Slice::Practice),
            Effect::Refresh {
                slices: vec![Slice::Practice],
                fresh: false,
            }
        );
        let prac_read = m.start_host_read("hub", &[Slice::Practice], false);
        let prac_view = View {
            at: "2026-12-09T10:00:01Z".into(),
            host: "hub".into(),
            hosts: vec![HostView {
                host: "hub".into(),
                bus_instance: "inst-1".into(),
                host_ver: 2,
                reachable: true,
                slices: vec![Slice::Practice],
                practice: Some(agent_manage::PracticeView {
                    store_id: "test-practice".into(),
                    head: "aaaa".into(),
                    proposals_seq: 1,
                    editable: true,
                    ..Default::default()
                }),
                ..Default::default()
            }],
            ..Default::default()
        };
        m.host_read_done(&prac_read, Ok(prac_view), now());
        assert_eq!(
            m.view.hosts[0].practice.as_ref().map(|p| p.head.as_str()),
            Some("aaaa")
        );

        // changed(practice) at newer host_ver -> reads Slice::Practice.
        let eff = m.on_event_at(
            &KindedEvent::Changed(ChangedEvent {
                host: "hub".into(),
                what: "practice".into(),
                id: "1".into(),
                at,
            }),
            "inst-1",
            3,
        );
        let read1 = match eff {
            Effect::ReadHosts(mut reads) => {
                assert_eq!(reads.len(), 1);
                assert_eq!(reads[0].host, "hub");
                assert_eq!(reads[0].slices, vec![Slice::Practice]);
                reads.pop().unwrap()
            }
            other => panic!("expected ReadHosts for practice, got {other:?}"),
        };
        let prac_view_v3 = View {
            at: "2026-12-09T10:00:02Z".into(),
            host: "hub".into(),
            hosts: vec![HostView {
                host: "hub".into(),
                bus_instance: "inst-1".into(),
                host_ver: 3,
                reachable: true,
                slices: vec![Slice::Practice],
                practice: Some(agent_manage::PracticeView {
                    store_id: "test-practice".into(),
                    head: "bbbb".into(),
                    proposals_seq: 2,
                    editable: true,
                    ..Default::default()
                }),
                ..Default::default()
            }],
            ..Default::default()
        };
        assert_eq!(
            m.host_read_done(&read1, Ok(prac_view_v3), now()),
            Effect::None
        );
        assert_eq!(
            m.view.hosts[0].practice.as_ref().map(|p| p.head.as_str()),
            Some("bbbb")
        );

        // Duplicate changed(practice) at already-shown host_ver 3 -> no-op.
        assert_eq!(
            m.on_event_at(
                &KindedEvent::Changed(ChangedEvent {
                    host: "hub".into(),
                    what: "practice".into(),
                    id: "1".into(),
                    at,
                }),
                "inst-1",
                3,
            ),
            Effect::None
        );

        // changed(friction) while Slice::Practice is wanted -> refreshes Practice for rubbing.
        let eff_f = m.on_event_at(
            &KindedEvent::Changed(ChangedEvent {
                host: "hub".into(),
                what: "friction".into(),
                id: "9".into(),
                at,
            }),
            "inst-1",
            4,
        );
        match eff_f {
            Effect::ReadHosts(reads) => {
                assert_eq!(reads.len(), 1);
                assert!(reads[0].slices.contains(&Slice::Practice));
            }
            other => panic!("expected ReadHosts including practice, got {other:?}"),
        }

        // Practice command builders validate inputs and encode RPCs cleanly.
        assert!(matches!(
            commands::practice_edit("../escape.md", "x", "why", "blob", 0),
            Offer::Off(_)
        ));
        assert!(matches!(
            commands::practice_edit("rules/10.md", "x", "one\ntwo", "blob", 0),
            Offer::Off(_)
        ));
        assert!(matches!(
            commands::practice_edit("rules/10.md", "x", "clarify", "blob", 0),
            Offer::Ready(_)
        ));
        assert!(matches!(
            commands::practice_propose("rules/10.md", "summary", "why", "", "blob"),
            Offer::Ready(_)
        ));
        assert!(matches!(
            commands::practice_proposal_answer(1, "comment", ""),
            Offer::Off(_)
        ));
        assert!(matches!(
            commands::practice_proposal_answer(1, "decline", "too broad"),
            Offer::Ready(_)
        ));
    }

    #[test]
    fn practice_two_host_events_and_leaf_rubbing_preservation() {
        use agent_wire::events::{ChangedEvent, KindedEvent};

        let mut m = Model::new();
        let _ = m.start_follow();
        let _ = m.want_slice(Slice::Practice);
        let at = agent_wire::Time::parse_rfc3339("2026-12-09T10:00:00Z").unwrap();

        // Two-host view: `store` holds PracticeView with fleet-wide rubbing from
        // both `store` and `leaf`; `leaf` also has a Friction event later.
        let initial = View {
            at: "2026-12-09T10:00:00Z".into(),
            host: "store".into(),
            hosts: vec![
                HostView {
                    host: "store".into(),
                    bus_instance: "inst-s".into(),
                    host_ver: 1,
                    reachable: true,
                    slices: vec![Slice::Agents, Slice::Practice],
                    practice: Some(agent_manage::PracticeView {
                        store_id: "test-practice".into(),
                        head: "aaaa".into(),
                        rubbing: vec![agent_manage::PracticeRubbing {
                            path: "rules/10-work.md".into(),
                            open: 2,
                            items: vec![
                                agent_manage::FrictionCite {
                                    id: 1,
                                    host: "store".into(),
                                    summary: "hub cite".into(),
                                    status: "open".into(),
                                    votes: 2,
                                },
                                agent_manage::FrictionCite {
                                    id: 7,
                                    host: "leaf".into(),
                                    summary: "leaf cite".into(),
                                    status: "open".into(),
                                    votes: 1,
                                },
                            ],
                        }],
                        ..Default::default()
                    }),
                    ..Default::default()
                },
                HostView {
                    host: "leaf".into(),
                    bus_instance: "inst-l".into(),
                    host_ver: 1,
                    reachable: true,
                    slices: vec![Slice::Agents],
                    ..Default::default()
                },
            ],
            ..Default::default()
        };
        m.set_view(initial, now());

        // 1. Two-host changed(practice) emitted by `leaf` (e.g. separate task store)
        //    refreshes Slice::Practice on `store` (Fable M4).
        let eff = m.on_event_at(
            &KindedEvent::Changed(ChangedEvent {
                host: "leaf".into(),
                what: "practice".into(),
                id: "5".into(),
                at,
            }),
            "inst-l",
            2,
        );
        let read = match eff {
            Effect::ReadHosts(mut reads) => {
                assert_eq!(reads.len(), 1);
                assert_eq!(reads[0].host, "store");
                assert_eq!(reads[0].slices, vec![Slice::Practice]);
                reads.pop().unwrap()
            }
            other => panic!("expected ReadHosts on store host, got {other:?}"),
        };

        // 2. Single-host reply for `store` carries ONLY `store`'s own rubbing cite;
        //    merging it MUST preserve `leaf`'s existing rubbing cite (Neon M1)!
        let store_only_reply = View {
            at: "2026-12-09T10:00:05Z".into(),
            host: "store".into(),
            hosts: vec![HostView {
                host: "store".into(),
                bus_instance: "inst-s".into(),
                host_ver: 2,
                reachable: true,
                slices: vec![Slice::Practice],
                practice: Some(agent_manage::PracticeView {
                    store_id: "test-practice".into(),
                    head: "bbbb".into(),
                    rubbing: vec![agent_manage::PracticeRubbing {
                        path: "rules/10-work.md".into(),
                        open: 1,
                        items: vec![agent_manage::FrictionCite {
                            id: 1,
                            host: "store".into(),
                            summary: "hub cite".into(),
                            status: "open".into(),
                            votes: 2,
                        }],
                    }],
                    ..Default::default()
                }),
                ..Default::default()
            }],
            ..Default::default()
        };
        assert_eq!(
            m.host_read_done(&read, Ok(store_only_reply), now()),
            Effect::None
        );
        let rubbing = &m.view.hosts[0].practice.as_ref().unwrap().rubbing;
        assert_eq!(rubbing.len(), 1);
        assert_eq!(
            rubbing[0].open, 2,
            "leaf-host rubbing must survive single-host refresh"
        );
        assert!(
            rubbing[0]
                .items
                .iter()
                .any(|c| c.host == "leaf" && c.id == 7)
        );

        // 3. Leaf changed(friction) while Slice::Friction is NOT wanted triggers a
        //    fleet Refresh for Slice::Practice so server refolds all hosts' friction.
        let eff_no_fric = m.on_event_at(
            &KindedEvent::Changed(ChangedEvent {
                host: "leaf".into(),
                what: "friction".into(),
                id: "8".into(),
                at,
            }),
            "inst-l",
            3,
        );
        assert_eq!(
            eff_no_fric,
            Effect::Refresh {
                slices: vec![Slice::Practice],
                fresh: true,
            }
        );

        // 4. When Slice::Friction IS wanted, leaf changed(friction) reads leaf's
        //    Friction slice and refolds it into `store`'s PracticeView.rubbing in-place.
        let _ = m.want_slice(Slice::Friction);
        let eff_fric = m.on_event_at(
            &KindedEvent::Changed(ChangedEvent {
                host: "leaf".into(),
                what: "friction".into(),
                id: "9".into(),
                at,
            }),
            "inst-l",
            4,
        );
        let leaf_read = match eff_fric {
            Effect::ReadHosts(mut reads) => {
                assert_eq!(reads.len(), 1);
                assert_eq!(reads[0].host, "leaf");
                assert_eq!(reads[0].slices, vec![Slice::Friction]);
                reads.pop().unwrap()
            }
            other => panic!("expected ReadHosts on leaf Friction, got {other:?}"),
        };
        let leaf_reply = View {
            at: "2026-12-09T10:00:09Z".into(),
            host: "store".into(),
            hosts: vec![HostView {
                host: "leaf".into(),
                bus_instance: "inst-l".into(),
                host_ver: 4,
                reachable: true,
                slices: vec![Slice::Friction],
                friction: vec![
                    agent_manage::FrictionRow {
                        id: 7,
                        status: "open".into(),
                        summary: "leaf cite".into(),
                        practice_path: "rules/10-work.md".into(),
                        votes: 1,
                        ..Default::default()
                    },
                    agent_manage::FrictionRow {
                        id: 9,
                        status: "open".into(),
                        summary: "new leaf cite".into(),
                        practice_path: "rules/10-work.md".into(),
                        votes: 5,
                        ..Default::default()
                    },
                ],
                ..Default::default()
            }],
            ..Default::default()
        };
        assert_eq!(
            m.host_read_done(&leaf_read, Ok(leaf_reply), now()),
            Effect::None
        );
        let rubbing2 = &m.view.hosts[0].practice.as_ref().unwrap().rubbing;
        assert_eq!(rubbing2[0].open, 3);
        assert_eq!(
            rubbing2[0].items[0].id, 9,
            "highest-voted leaf cite should sort first"
        );
    }

    #[test]
    fn opt_in_only_refresh_preserves_omitted_existing_peers() {
        // N-B1 regression: initial Agents refresh loads hub + oldpeer; then
        // `want_slice(Slice::Roster)` triggers a Roster-only fleet refresh
        // whose reply omits `oldpeer` (because `oldpeer` lacks `serves/roster-view`).
        // `oldpeer` and its agents must remain in `Model.view.hosts` with `roster: None`.
        let mut m = Model::new();
        m.set_wanted_slices([Slice::Agents]);
        let r1 = m.begin_refresh(&[Slice::Agents]).unwrap();
        let initial = View {
            at: "2026-12-09T10:00:00Z".into(),
            host: "hub".into(),
            hosts: vec![
                HostView {
                    host: "hub".into(),
                    bus_instance: "inst-h".into(),
                    host_ver: 1,
                    reachable: true,
                    slices: vec![Slice::Agents],
                    agents: vec![agent_manage::AgentRow {
                        name: "lead".into(),
                        live: true,
                        status: "idle".into(),
                        ..Default::default()
                    }],
                    ..Default::default()
                },
                HostView {
                    host: "oldpeer".into(),
                    bus_instance: "inst-o".into(),
                    host_ver: 1,
                    reachable: true,
                    slices: vec![Slice::Agents],
                    agents: vec![agent_manage::AgentRow {
                        name: "phone-worker".into(),
                        live: true,
                        status: "idle".into(),
                        ..Default::default()
                    }],
                    ..Default::default()
                },
            ],
            ..Default::default()
        };
        assert_eq!(m.full_read_done(&r1, Ok(initial), now()), Effect::None);
        assert_eq!(m.view.hosts.len(), 2);

        // Request opt-in Slice::Roster; reply includes only `hub` (oldpeer stripped).
        assert_eq!(
            m.want_slice(Slice::Roster),
            Effect::Refresh {
                slices: vec![Slice::Roster],
                fresh: false,
            }
        );
        let r2 = m.begin_refresh(&[Slice::Roster]).unwrap();
        let roster_reply = View {
            at: "2026-12-09T10:00:01Z".into(),
            host: "hub".into(),
            hosts: vec![HostView {
                host: "hub".into(),
                bus_instance: "inst-h".into(),
                host_ver: 2,
                reachable: true,
                slices: vec![Slice::Roster],
                roster: Some(agent_manage::RosterView {
                    harnesses: vec!["claude".into(), "shell".into()],
                    ..Default::default()
                }),
                ..Default::default()
            }],
            ..Default::default()
        };
        assert_eq!(m.full_read_done(&r2, Ok(roster_reply), now()), Effect::None);

        let hub = m.view.hosts.iter().find(|h| h.host == "hub").expect("hub");
        assert!(hub.roster.is_some());
        assert_eq!(hub.agents.len(), 1);
        let old = m
            .view
            .hosts
            .iter()
            .find(|h| h.host == "oldpeer")
            .expect("oldpeer must NOT be dropped by opt-in-only Roster refresh");
        assert!(old.roster.is_none());
        assert_eq!(old.agents.len(), 1);
        assert_eq!(old.agents[0].name, "phone-worker");

        // Same for opt-in Slice::Practice when non-store peers are omitted.
        assert_eq!(
            m.want_slice(Slice::Practice),
            Effect::Refresh {
                slices: vec![Slice::Practice],
                fresh: false,
            }
        );
        let r3 = m.begin_refresh(&[Slice::Practice]).unwrap();
        let prac_reply = View {
            at: "2026-12-09T10:00:02Z".into(),
            host: "hub".into(),
            hosts: vec![HostView {
                host: "hub".into(),
                bus_instance: "inst-h".into(),
                host_ver: 3,
                reachable: true,
                slices: vec![Slice::Practice],
                practice: Some(agent_manage::PracticeView::default()),
                ..Default::default()
            }],
            ..Default::default()
        };
        assert_eq!(m.full_read_done(&r3, Ok(prac_reply), now()), Effect::None);
        assert!(
            m.view.hosts.iter().any(|h| h.host == "oldpeer"),
            "oldpeer must NOT be dropped by opt-in-only Practice refresh"
        );
    }
}
