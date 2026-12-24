//! Host, fleet-slice, version-gated, and single-item read scheduling for [`Model`].

use std::collections::{BTreeMap, BTreeSet};

use agent_manage::{Slice, canonical_slices, host_slices, is_all_host_slices};
use jiff::Timestamp;

use crate::follow::{
    HostRead, ItemAnswer, ItemKind, ItemRead, MAX_IN_FLIGHT_ITEM_READS, is_valid_item_id,
};
use crate::text::clean_line;

use super::{Effect, Model};

impl Model {
    pub(super) fn refresh_wanted(&mut self, fresh: bool) -> Effect {
        let slices = self.wanted_slices_vec();
        self.refresh_slices_wanted(&slices, fresh)
    }

    pub(super) fn refresh_slices_wanted(&mut self, slices: &[Slice], fresh: bool) -> Effect {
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

    pub(super) fn record_shown_slice_vers(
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

    pub(super) fn slice_ver_already_shown(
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

    pub(super) fn read_host_versioned(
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

    pub(super) fn refresh_fleet_slices_versioned(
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

    pub(super) fn read_again(&mut self, host: &str) -> Effect {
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

    pub(super) fn start_host_read(
        &mut self,
        host: &str,
        slices: &[Slice],
        departed: bool,
    ) -> HostRead {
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
    pub(super) fn read_host(&mut self, host: &str, slices: &[Slice]) -> Effect {
        self.read_host_opts(host, slices, false)
    }

    pub(super) fn read_host_opts(
        &mut self,
        host: &str,
        slices: &[Slice],
        departed: bool,
    ) -> Effect {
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

    pub(super) fn start_item_read(&mut self, kind: ItemKind, id: &str) -> ItemRead {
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

    /// Re-reads one task (`OP_TASKS` / `agent task show --json -- <id>`), or queues it
    /// in `items_stale` if a read of that same item is already running. Rejects malformed ids
    /// and falls back to one fleet slice refresh when concurrent or queued item reads exceed
    /// [`MAX_IN_FLIGHT_ITEM_READS`].
    ///
    /// A whole-view read running meanwhile doesn't hold it: that read waits for its slowest
    /// host, and the item comes from the task store alone. Their answers can land in either
    /// order: the newer read wins ([`crate::follow::Reads::fresh_item`] drops an item read older
    /// than the slice's last whole read, and a whole read keeps rows an item read answered after
    /// it started).
    pub(super) fn read_item(&mut self, kind: ItemKind, id: &str) -> Effect {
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

    pub(super) fn drain_stale_items(&mut self) -> Effect {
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

    /// A single-item read (`agent task show`) finished: upserts the
    /// row into `View::tasks` and caches its full detail unless a newer
    /// full-slice or item read already landed, or the returned `row.id` does not match the
    /// requested id. Never clears fleet-level `tasks_error`.
    pub fn item_read_done(
        &mut self,
        read: &ItemRead,
        answer: Result<ItemAnswer, String>,
        now: Timestamp,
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
            (_, Err(e)) => {
                if self.reads.fresh_item(read.kind, &read.id, read.seq) {
                    let msg = clean_line(&e);
                    match read.kind {
                        ItemKind::Task => {
                            self.task_detail_errors.insert(read.id.clone(), msg);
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
}
