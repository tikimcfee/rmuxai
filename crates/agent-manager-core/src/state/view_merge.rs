//! View-merge and read-completion state machine for [`Model`].

use std::collections::{BTreeMap, BTreeSet};

use agent_manage::{
    HostView, Slice, TaskRow, View, canonical_slices, host_slices, is_all_host_slices,
    is_all_slices,
};
use jiff::Timestamp;

use crate::follow::{HostRead, ItemKind, ViewRead};

use super::{Effect, Model};

pub(super) fn effective_host_slices(requested: &[Slice], reported: &[Slice]) -> Vec<Slice> {
    let rep = host_slices(reported);
    if !rep.is_empty() {
        rep
    } else if is_all_host_slices(requested) {
        Slice::HOST_ALL.to_vec()
    } else {
        host_slices(requested)
    }
}

pub(super) fn merge_host_slices(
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
                slot.termd_namespaces = hv.termd_namespaces.clone();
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
            Slice::Roster => slot.roster = hv.roster.clone(),
            Slice::Tasks => {}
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

/// Pre-merge snapshot captured before `full_read_done` updates `self.view`, so
/// post-merge follow-ups know whether `follow_hosts()` or live host membership changed.
struct FullReadPreState {
    follow_before: Vec<String>,
    had_view: bool,
    was_live_hosts: BTreeSet<String>,
}

impl FullReadPreState {
    fn capture(model: &Model) -> Self {
        Self {
            follow_before: model.follow_hosts(),
            had_view: model.has_view,
            was_live_hosts: model
                .view
                .hosts
                .iter()
                .filter(|h| h.reachable)
                .map(|h| h.host.clone())
                .collect(),
        }
    }
}

/// Post-`full_read_done` follow-up reads drained from stale/came-up/counting/pending queues.
struct FullReadFollowUp {
    host_stale: BTreeMap<String, BTreeSet<Slice>>,
    host_departed: BTreeSet<String>,
    host_pending: BTreeMap<String, BTreeSet<Slice>>,
    fleet_up: Vec<Slice>,
    fleet_pending: BTreeSet<Slice>,
}

impl FullReadFollowUp {
    fn collect(model: &mut Model, pre: &FullReadPreState, read: &ViewRead) -> Self {
        let fleet_up = model.came_up_fleet_slices(&pre.was_live_hosts, pre.had_view, &read.slices);
        let mut host_stale: BTreeMap<String, BTreeSet<Slice>> =
            std::mem::take(&mut model.reads.stale);
        let mut host_departed: BTreeSet<String> = std::mem::take(&mut model.reads.stale_departed);
        let wanted_host = host_slices(&model.wanted_slices_vec());
        for h in std::mem::take(&mut model.reads.came_up) {
            if model.allows_host(&h)
                && !model.view.hosts.iter().any(|v| v.host == h && v.reachable)
                && !wanted_host.is_empty()
            {
                host_stale
                    .entry(h.clone())
                    .or_default()
                    .extend(wanted_host.iter().copied());
                if wanted_host.contains(&Slice::Agents) {
                    host_departed.insert(h);
                }
            }
        }
        let read_has_sessions =
            is_all_slices(&read.slices) || read.slices.contains(&Slice::Sessions);
        if model.wanted_slices.contains(&Slice::Sessions) && read_has_sessions {
            for h in &model.view.hosts {
                if h.reachable
                    && !model.reads.failed.contains(&h.host)
                    && model.reads.counting(&h.host, h.usage_pending)
                {
                    host_stale
                        .entry(h.host.clone())
                        .or_default()
                        .insert(Slice::Sessions);
                }
            }
        }
        // Drain unsatisfied pending per-slice backstop refreshes (host slices
        // whose host already has an in-flight read remain queued for
        // `read_again`; fleet slices merge into `fleet_eff` below).
        let mut host_pending: BTreeMap<String, BTreeSet<Slice>> = BTreeMap::new();
        let host_pending_keys: Vec<(String, Slice)> = model
            .reads
            .pending_slice_vers
            .keys()
            .filter(|(_, s)| s.is_host())
            .cloned()
            .collect();
        for key in host_pending_keys {
            if let Some((inst, ver)) = model.reads.pending_slice_vers.remove(&key)
                && model.allows_host(&key.0)
                && !model.reads.failed.contains(&key.0)
                && model.wanted_slices.contains(&key.1)
                && !model.slice_ver_already_shown(&key.0, key.1, &inst, ver)
            {
                if model.reads.hosts.contains_key(&key.0) {
                    model.reads.pending_slice_vers.insert(key, (inst, ver));
                } else {
                    host_pending.entry(key.0).or_default().insert(key.1);
                }
            }
        }
        let mut fleet_pending = BTreeSet::new();
        let fleet_pending_keys: Vec<(String, Slice)> = model
            .reads
            .pending_slice_vers
            .keys()
            .filter(|(_, s)| !s.is_host())
            .cloned()
            .collect();
        for key in fleet_pending_keys {
            if let Some((inst, ver)) = model.reads.pending_slice_vers.remove(&key)
                && model.wanted_slices.contains(&key.1)
                && !model.slice_ver_already_shown(&key.0, key.1, &inst, ver)
            {
                fleet_pending.insert(key.1);
            }
        }
        Self {
            host_stale,
            host_departed,
            host_pending,
            fleet_up,
            fleet_pending,
        }
    }

    fn into_effect(mut self, model: &mut Model, restart_eff: Effect) -> Effect {
        let mut start = Vec::new();
        for (h, mut ss) in self.host_stale {
            if !model.allows_host(&h) {
                continue;
            }
            if let Some(extra) = self.host_pending.remove(&h) {
                ss.extend(extra);
            }
            let ss: Vec<Slice> = ss
                .into_iter()
                .filter(|s| s.is_host() && model.wanted_slices.contains(s))
                .collect();
            if ss.is_empty() {
                continue;
            }
            let dep = ss.contains(&Slice::Agents) && self.host_departed.contains(&h);
            if model.reads.hosts.contains_key(&h) {
                // Its own read is running: read once more when that one's in.
                model.reads.mark_stale(&h, &ss);
                if dep {
                    model.reads.stale_departed.insert(h);
                }
            } else {
                start.push(model.start_host_read(&h, &ss, dep));
            }
        }
        for (h, ss) in self.host_pending {
            let slices = canonical_slices(ss);
            if slices.is_empty() {
                continue;
            }
            let mut r = model.start_host_read(&h, &slices, false);
            r.fresh = false;
            start.push(r);
        }
        let host_eff = if start.is_empty() {
            Effect::None
        } else {
            Effect::ReadHosts(start)
        };
        let fleet_fresh = !self.fleet_up.is_empty();
        let mut fleet_all: BTreeSet<Slice> = self.fleet_up.into_iter().collect();
        fleet_all.extend(self.fleet_pending);
        let fleet_slices: Vec<Slice> = fleet_all.into_iter().collect();
        let fleet_eff = if fleet_slices.is_empty() {
            Effect::None
        } else {
            let eff = model.refresh_slices_wanted(&fleet_slices, fleet_fresh);
            if let Effect::Refresh { slices, .. } = &eff {
                model
                    .reads
                    .items_stale
                    .retain(|(kind, _)| !slices.contains(&kind.slice()));
            }
            eff
        };
        let item_eff = model.drain_stale_items();
        Effect::combine(
            restart_eff,
            Effect::combine(Effect::combine(host_eff, fleet_eff), item_eff),
        )
    }
}

impl Model {
    // --- the view --------------------------------------------------------------------

    /// A whole view, as is (a fixture, a test): every host shows it.
    pub fn set_view(&mut self, view: View, now: Timestamp) {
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
            || !view.tasks.is_empty()
            || !view.hosts.is_empty()
        {
            self.loaded_slices.insert(Slice::Tasks);
        }
        self.task_details.clear();
        self.task_detail_errors.clear();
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
        now: Timestamp,
    ) -> Effect {
        if self.reads.full.as_ref().is_some_and(|f| f.seq == read.seq) {
            self.reads.full = None;
        }
        let view = match answer {
            Ok(v) => v,
            Err(e) => return self.handle_full_read_error(read, e),
        };
        let pre = FullReadPreState::capture(self);
        let host_req = if is_all_slices(&read.slices) {
            Slice::HOST_ALL.to_vec()
        } else {
            host_slices(&read.slices)
        };
        let wants_tasks = is_all_slices(&read.slices) || read.slices.contains(&Slice::Tasks);

        let view_host_vers: BTreeMap<String, (String, u64)> = view
            .hosts
            .iter()
            .filter(|h| h.reachable && !h.bus_instance.is_empty() && h.host_ver > 0)
            .map(|h| (h.host.clone(), (h.bus_instance.clone(), h.host_ver)))
            .collect();

        let hosts = self.merge_view_hosts(view.hosts, &host_req, read.seq);
        let (tasks_host, tasks_error, tasks) = self.merge_view_tasks(
            view.tasks_host,
            view.tasks_error,
            view.tasks,
            wants_tasks,
            read.seq,
            &view_host_vers,
        );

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
            tasks,
        };
        self.has_view = true;
        self.read_at = Some(now);
        self.load_error = None;
        self.reindex();
        let restart_eff = if self.follow && self.follow_hosts() != pre.follow_before {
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
            return self.finish_queued_full_refresh(&pre, read, restart_eff, next_slices, fresh);
        }
        if !self.follow {
            return Effect::None;
        }
        FullReadFollowUp::collect(self, &pre, read).into_effect(self, restart_eff)
    }

    fn handle_full_read_error(&mut self, read: &ViewRead, e: String) -> Effect {
        self.load_error = Some(e.clone());
        let wants_tasks = is_all_slices(&read.slices) || read.slices.contains(&Slice::Tasks);
        if self.has_view && wants_tasks {
            self.view.tasks_error = e;
            self.reindex();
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
        Effect::combine(again, items)
    }

    fn merge_view_hosts(
        &mut self,
        incoming: Vec<HostView>,
        host_req: &[Slice],
        read_seq: u64,
    ) -> Vec<HostView> {
        if host_req.is_empty() {
            return self.view.hosts.clone();
        }
        let mut hosts = Vec::with_capacity(incoming.len());
        for mut hv in incoming {
            if !self.allows_host(&hv.host) {
                continue;
            }
            let slices = effective_host_slices(host_req, &hv.slices);
            let fresh_slices: Vec<Slice> = slices
                .iter()
                .copied()
                .filter(|&s| self.reads.fresh_slice(&hv.host, s, read_seq))
                .collect();
            if let Some(existing) = self.view.hosts.iter().find(|h| h.host == hv.host) {
                let mut slot = existing.clone();
                if !fresh_slices.is_empty() {
                    merge_host_slices(&mut slot, hv, &fresh_slices, true);
                    self.reads
                        .mark_slices_shown(&slot.host, &fresh_slices, read_seq);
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
                    .mark_slices_shown(&hv.host, &fresh_slices, read_seq);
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
        // A host this read didn't name stays (if still allowed) when a
        // newer answer already recorded it.
        for h in &self.view.hosts {
            if self.allows_host(&h.host)
                && !hosts.iter().any(|k| k.host == h.host)
                && !self.reads.fresh_all(&h.host, read_seq)
            {
                hosts.push(h.clone());
            }
        }
        hosts
    }

    fn merge_view_tasks(
        &mut self,
        incoming_host: String,
        incoming_error: String,
        incoming_tasks: Vec<TaskRow>,
        wants_tasks: bool,
        read_seq: u64,
        view_host_vers: &BTreeMap<String, (String, u64)>,
    ) -> (String, String, Vec<TaskRow>) {
        let mut tasks_host = self.view.tasks_host.clone();
        let mut tasks_error = self.view.tasks_error.clone();
        let mut tasks = self.view.tasks.clone();

        if wants_tasks && self.reads.fresh_fleet(Slice::Tasks, read_seq) {
            self.reads.fleet_shown.insert(Slice::Tasks, read_seq);
            if incoming_error.is_empty() {
                let mut merged = Vec::with_capacity(incoming_tasks.len());
                for row in incoming_tasks {
                    if self
                        .reads
                        .item_newer_than(ItemKind::Task, &row.id, read_seq)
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
                        .item_newer_than(ItemKind::Task, &existing.id, read_seq)
                        && !merged.iter().any(|t| t.id == existing.id)
                    {
                        merged.push(existing.clone());
                    }
                }
                tasks = merged;
                tasks_error.clear();
                tasks_host = incoming_host;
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
                tasks_error = incoming_error;
                if !incoming_host.is_empty() {
                    tasks_host = incoming_host;
                }
            }
        }
        (tasks_host, tasks_error, tasks)
    }

    fn finish_queued_full_refresh(
        &mut self,
        pre: &FullReadPreState,
        read: &ViewRead,
        restart_eff: Effect,
        next_slices: Vec<Slice>,
        fresh: bool,
    ) -> Effect {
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
            self.came_up_fleet_slices(&pre.was_live_hosts, pre.had_view, &read.slices)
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
        Effect::combine(
            restart_eff,
            Effect::combine(
                Effect::Refresh {
                    slices: next_slices,
                    fresh,
                },
                items_eff,
            ),
        )
    }

    pub(super) fn is_tasks_host(&self, host: &str) -> bool {
        self.view
            .tasks_host
            .split(',')
            .map(str::trim)
            .any(|h| !h.is_empty() && h == host)
    }

    pub(super) fn needs_fleet_refresh_on_up(&self, host: &str, shown_live: bool) -> bool {
        if !self.has_view {
            return false;
        }
        if !self.view.tasks_error.is_empty() || self.view.tasks_host.is_empty() {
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
            if !self.view.tasks_error.is_empty() || self.view.tasks_host.is_empty() {
                need.insert(Slice::Tasks);
                break;
            }
            if !self.is_tasks_host(h) {
                continue;
            }
            let shown_unreachable = self.view.hosts.iter().any(|v| v.host == *h && !v.reachable);
            let shown_live = self.view.hosts.iter().any(|v| v.host == *h && v.reachable);
            let fs = Slice::Tasks;
            let fs_just_read = is_all_slices(just_read) || just_read.contains(&fs);
            if shown_unreachable
                || (!fs_just_read && (!shown_live || (had_view && !was_live_hosts.contains(h))))
            {
                need.insert(fs);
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
        now: Timestamp,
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
}
