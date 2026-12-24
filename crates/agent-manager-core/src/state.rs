//! [`Model`]: the manager's whole state, and what each thing a person does leads to.
//!
//! A UI draws from the model's fields and derived lines, calls a method when the person
//! does something, and carries out the [`Effect`] it returns: run a [`Job`] off the UI
//! thread (handing its [`Output`] back to [`Model::finished`]), or refresh the view.

mod bus;
mod pages;
mod reads;
mod view_merge;

#[cfg(test)]
mod test_support;
#[cfg(test)]
mod tests_bus;
#[cfg(test)]
mod tests_pages;
#[cfg(test)]
mod tests_reads;
#[cfg(test)]
mod tests_tasks;
#[cfg(test)]
mod tests_versioning;

use std::collections::{BTreeMap, BTreeSet};

use agent_manage::{MessageLine, Slice, TaskDetail, View, is_all_slices};
use jiff::Timestamp;
use jiff::tz::TimeZone;

use crate::agents::{self, AgentKey, AgentLine};
use crate::commands::{Command, Confirm, Output};
use crate::follow::{Follow, HostRead, ItemKind, ItemRead, Reads, normalize_hosts};
use crate::friction::{self, FrictionKey, FrictionLine};
use crate::history::{self, HistoryKey, HistoryLine};
use crate::layout::Layout;
use crate::messages::MessageLog;
use crate::sessions::{self, Filter, SessionKey, SessionLine, Totals};
use crate::tasks::{self, TaskFilter, TaskLine};

/// A list a person can sort by its columns.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SortList {
    Agents,
    Tasks,
    Sessions,
    Friction,
    History,
}

impl SortList {
    pub const ALL: [SortList; 5] = [
        SortList::Agents,
        SortList::Tasks,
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
    Sessions,
    Friction,
    History,
    Data,
    Usage,
}

impl Page {
    pub const ALL: [Page; 7] = [
        Page::Agents,
        Page::Tasks,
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
    /// Read `slices` of the whole view (`control.sock` `view`); empty means all.
    /// `fresh` bypasses peers' reply cache (true for event-triggered reads, false for plain
    /// refreshes).
    Refresh {
        slices: Vec<Slice>,
        fresh: bool,
    },
    /// Read these hosts' views again (`OP_MANAGE`), each on its own.
    ReadHosts(Vec<HostRead>),
    /// Re-read specific tasks (`OP_TASKS` / `agent task show <id> --json`).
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
    pub read_at: Option<Timestamp>,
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

    /// The prune field, in days.
    pub prune_days: String,

    /// What is folded away: the sidebar, detail panes, sections.
    pub layout: Layout,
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
        self.wanted_slices.contains(&Slice::Tasks)
    }

    /// The host list `agent events --all-kinds` should subscribe to: empty (`--all-hosts`)
    /// when unfiltered; otherwise `self.hosts` plus `view.tasks_host` whenever `Slice::Tasks`
    /// is wanted so fleet `changed` events stay subscribed even when the task store host isn't
    /// in `self.hosts`.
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
        // Tasks and usage missed their events while unwanted, and are cheap to
        // read (one store host's; a snapshot file): they bypass peers' reply cache. One of
        // them makes the whole combined read fresh, other slices with it included; other
        // slices alone take the cache (a tab opening on a phone's peers lists and counts
        // hundreds of sessions).
        let fresh_after_unwanted = |s: &Slice| matches!(s, Slice::Tasks | Slice::Usage);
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
    /// Any view read already in flight before `stop_follow` finishes on its own
    /// without triggering follow-up reads; callers asserting zero in-flight reads
    /// at idle should wait for in-flight view reads to join after calling `stop_follow`.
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

    // --- the status line -------------------------------------------------------------

    /// What the status bar says. It names when the view was read, not how long ago: an
    /// age would need a clock ticking to stay true, and the manager runs none.
    pub fn status_line(&self) -> String {
        let mut parts = Vec::new();
        match self.read_at {
            Some(t) => parts.push(format!(
                "read {}",
                t.to_zoned_datetime(TimeZone::system()).strftime("%H:%M:%S")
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
