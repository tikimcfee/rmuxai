//! Internal readiness state, `watch_links` watcher hub, probe barrier tracking,
//! and outgoing stream registry for [`LinkTracker`].

use std::collections::{BTreeMap, HashMap, HashSet};
use std::os::fd::{AsRawFd, OwnedFd, RawFd};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use crate::client::Conn;

use super::LinkFeedEvent;
#[cfg(feature = "test-seams")]
use super::channel::RxState;
use super::io::{StreamAbort, WakeSender};
use super::tracker::LinkTracker;

/// Bounded event queue per `watch_links` subscriber; overflowing disconnects
/// the slow watcher so it can never block [`LinkTracker`].
pub(super) const WATCH_LINKS_QUEUE_CAP: usize = 256;

pub(super) struct WatcherSlot {
    pub(super) tx: std::sync::mpsc::SyncSender<LinkFeedEvent>,
    pub(super) wake: Option<WakeSender>,
}

impl WatcherSlot {
    pub(super) fn send(&self, ev: LinkFeedEvent) -> bool {
        if self.tx.try_send(ev).is_err() {
            if let Some(w) = &self.wake {
                w.wake();
            }
            return false;
        }
        if let Some(w) = &self.wake {
            w.wake();
        }
        true
    }
}

/// Manages active `watch_links` subscriber slots and non-blocking fanout.
pub(super) struct WatcherHub {
    next_id: u64,
    pub(super) watchers: HashMap<u64, WatcherSlot>,
}

impl WatcherHub {
    fn new() -> Self {
        Self {
            next_id: 1,
            watchers: HashMap::new(),
        }
    }

    pub(super) fn alloc_id(&mut self) -> u64 {
        let id = self.next_id;
        self.next_id += 1;
        id
    }

    pub(super) fn insert(&mut self, id: u64, slot: WatcherSlot) {
        self.watchers.insert(id, slot);
    }

    pub(super) fn remove(&mut self, id: u64) {
        self.watchers.remove(&id);
    }

    pub(super) fn broadcast(&mut self, ev: LinkFeedEvent) {
        let mut dead = Vec::new();
        for (&id, slot) in &self.watchers {
            if !slot.send(ev.clone()) {
                dead.push(id);
            }
        }
        for id in dead {
            self.watchers.remove(&id);
        }
    }

    pub(super) fn drain_and_wake(&mut self) {
        for (_, slot) in self.watchers.drain() {
            if let Some(w) = slot.wake {
                w.wake();
            }
        }
    }
}

/// Per-host armed probe down reasons and completed FIFO probe barrier generations
/// (L8 + Round 2 E).
#[derive(Default)]
pub(super) struct ProbeBarrierState {
    /// Per-host down reason armed before `probe("wake" | "network")` tagged with
    /// the probe's generation (L8 + Round 2 E): consumed by that host's next
    /// liveliness DELETE, cleared on its next `up`, or cleared by the session
    /// thread when that probe generation's FIFO barrier arrives.
    pub(super) pending_down_reason: HashMap<String, (u64, &'static str)>,
    /// Probe generations whose FIFO barrier has been processed by the session
    /// thread and not yet collected by the waiting `probe()` caller.
    cleared_gens: HashSet<u64>,
}

impl ProbeBarrierState {
    pub(super) fn arm(
        &mut self,
        hosts: impl IntoIterator<Item = String>,
        pgen: u64,
        dr: &'static str,
    ) {
        for h in hosts {
            self.pending_down_reason.insert(h, (pgen, dr));
        }
    }

    pub(super) fn clear_host(&mut self, host: &str) {
        self.pending_down_reason.remove(host);
    }

    pub(super) fn take_reason(&mut self, host: &str) -> Option<&'static str> {
        self.pending_down_reason.remove(host).map(|(_, r)| r)
    }

    pub(super) fn mark_barrier_cleared(&mut self, pgen: u64) {
        self.pending_down_reason.retain(|_, (g, _)| *g != pgen);
        self.cleared_gens.insert(pgen);
    }

    pub(super) fn clear_gen(&mut self, pgen: u64) {
        self.pending_down_reason.retain(|_, (g, _)| *g != pgen);
    }

    pub(super) fn take_cleared(&mut self, pgen: u64) -> bool {
        self.cleared_gens.remove(&pgen)
    }

    pub(super) fn clear_all(&mut self) {
        self.pending_down_reason.clear();
        self.cleared_gens.clear();
    }
}

/// Active outgoing stream aborts, pump count, and optional test-seam RX tracking.
#[derive(Default)]
pub(super) struct OutgoingStreams {
    by_host: HashMap<String, HashMap<String, StreamAbort>>,
    pub(super) active_pumps: usize,
    #[cfg(feature = "test-seams")]
    rx: HashMap<(String, String), Arc<RxState>>,
}

impl OutgoingStreams {
    pub(super) fn register(
        &mut self,
        host: &str,
        stream_id: &str,
        abort: StreamAbort,
        #[cfg(feature = "test-seams")] rx_state: Arc<RxState>,
    ) {
        self.by_host
            .entry(host.to_string())
            .or_default()
            .insert(stream_id.to_string(), abort);
        #[cfg(feature = "test-seams")]
        self.rx
            .insert((host.to_string(), stream_id.to_string()), rx_state);
        self.active_pumps += 1;
    }

    /// Removes the stream entry and decrements `active_pumps` when `counted_pump`
    /// is true; returns `true` when `active_pumps` just reached zero.
    pub(super) fn remove(&mut self, target: &str, stream_id: &str, counted_pump: bool) -> bool {
        if let Some(by_id) = self.by_host.get_mut(target) {
            by_id.remove(stream_id);
            if by_id.is_empty() {
                self.by_host.remove(target);
            }
        }
        #[cfg(feature = "test-seams")]
        self.rx.remove(&(target.to_string(), stream_id.to_string()));
        if counted_pump {
            self.active_pumps = self.active_pumps.saturating_sub(1);
            return self.active_pumps == 0;
        }
        false
    }

    pub(super) fn aborts_for_host(&self, host: &str) -> Vec<StreamAbort> {
        self.by_host
            .get(host)
            .map(|m| m.values().cloned().collect())
            .unwrap_or_default()
    }

    pub(super) fn all_aborts(&self) -> Vec<StreamAbort> {
        self.by_host
            .values()
            .flat_map(|m| m.values().cloned())
            .collect()
    }

    pub(super) fn counts(&self) -> (usize, BTreeMap<String, usize>) {
        let mut by_host = BTreeMap::new();
        let mut total = 0usize;
        for (h, m) in &self.by_host {
            if !m.is_empty() {
                total += m.len();
                by_host.insert(h.clone(), m.len());
            }
        }
        (total, by_host)
    }

    #[cfg(feature = "test-seams")]
    pub(super) fn max_buffered_bytes(&self) -> usize {
        self.rx
            .values()
            .map(|r| r.buffered_bytes())
            .max()
            .unwrap_or(0)
    }
}

pub(super) struct LinkState {
    pub(super) bus_up: bool,
    pub(super) session_id: u64,
    pub(super) conn: Option<Conn>,
    pub(super) alive_conn: Option<Conn>,
    pub(super) alive_hosts: HashSet<String>,
    pub(super) serves_stream_hosts: HashSet<String>,
    pub(super) serves_dp_hosts: HashSet<String>,
    pub(super) seen_hosts: HashSet<String>,
    pub(super) known_hosts: HashSet<String>,
    pub(super) ready_hosts: HashSet<String>,
    pub(super) link_ver: HashMap<String, u64>,
    pub(super) down_reasons: HashMap<String, &'static str>,
    pub(super) last_down_at: HashMap<String, Instant>,
    pub(super) last_up_at: HashMap<String, Instant>,
    pub(super) probes: ProbeBarrierState,
    pub(super) watchers: WatcherHub,
    pub(super) outgoing: OutgoingStreams,
}

/// Deferred `wake-timeline: host_ready` log payload returned by
/// `LinkState::maybe_mark_ready` / `maybe_mark_down` so callers emit tracing
/// I/O strictly after broadcasting, notifying condvars, and dropping the
/// `LinkState` mutex.
pub(super) struct HostReadyLog {
    pub(super) host: String,
    pub(super) up: bool,
    pub(super) reason: &'static str,
    pub(super) ver: u64,
    pub(super) since_down_ms: Option<u64>,
    pub(super) since_up_ms: Option<u64>,
}

impl HostReadyLog {
    pub(super) fn emit(&self) {
        if self.up {
            tracing::info!(
                host = self.host.as_str(),
                up = true,
                reason = "",
                ver = self.ver,
                since_down_ms = self.since_down_ms,
                "wake-timeline: host_ready"
            );
        } else {
            tracing::info!(
                host = self.host.as_str(),
                up = false,
                reason = self.reason,
                ver = self.ver,
                since_up_ms = self.since_up_ms,
                "wake-timeline: host_ready"
            );
        }
    }
}

impl LinkState {
    pub(super) fn new() -> Self {
        Self {
            bus_up: false,
            session_id: 0,
            conn: None,
            alive_conn: None,
            alive_hosts: HashSet::new(),
            serves_stream_hosts: HashSet::new(),
            serves_dp_hosts: HashSet::new(),
            seen_hosts: HashSet::new(),
            known_hosts: HashSet::new(),
            ready_hosts: HashSet::new(),
            link_ver: HashMap::new(),
            down_reasons: HashMap::new(),
            last_down_at: HashMap::new(),
            last_up_at: HashMap::new(),
            probes: ProbeBarrierState::default(),
            watchers: WatcherHub::new(),
            outgoing: OutgoingStreams::default(),
        }
    }

    fn bump_ver(&mut self, host: &str) -> u64 {
        let v = self.link_ver.entry(host.to_string()).or_insert(0);
        *v += 1;
        *v
    }

    pub(super) fn broadcast(&mut self, ev: LinkFeedEvent) {
        self.watchers.broadcast(ev);
    }

    pub(super) fn maybe_mark_ready(&mut self, host: &str) -> Option<HostReadyLog> {
        if self.alive_hosts.contains(host)
            && self.serves_stream_hosts.contains(host)
            && self.ready_hosts.insert(host.to_string())
        {
            self.down_reasons.remove(host);
            self.probes.clear_host(host);
            let since_down_ms = self
                .last_down_at
                .get(host)
                .map(|t| t.elapsed().as_millis() as u64);
            self.last_up_at.insert(host.to_string(), Instant::now());
            let ver = self.bump_ver(host);
            self.broadcast(LinkFeedEvent::Link {
                host: host.to_string(),
                up: true,
                reason: None,
                ver,
            });
            return Some(HostReadyLog {
                host: host.to_string(),
                up: true,
                reason: "",
                ver,
                since_down_ms,
                since_up_ms: None,
            });
        }
        None
    }

    pub(super) fn maybe_mark_down(
        &mut self,
        host: &str,
        explicit_reason: Option<&'static str>,
    ) -> Option<HostReadyLog> {
        let reason = match explicit_reason {
            Some(r) => r,
            None => self.probes.take_reason(host).unwrap_or("host_offline"),
        };
        let was_ready = self.ready_hosts.remove(host);
        // If `serves/stream` DELETE arrived before `alive` DELETE and reported
        // `not_ready`, emit an updated `down` event (`host_offline` or probe
        // reason) with a bumped `ver` when `alive` DELETE follows.
        let upgrading_not_ready = !was_ready
            && explicit_reason.is_none()
            && self.down_reasons.get(host) == Some(&"not_ready")
            && reason != "not_ready";
        if was_ready || upgrading_not_ready {
            self.down_reasons.insert(host.to_string(), reason);
            let since_up_ms = self
                .last_up_at
                .get(host)
                .map(|t| t.elapsed().as_millis() as u64);
            self.last_down_at.insert(host.to_string(), Instant::now());
            let ver = self.bump_ver(host);
            self.broadcast(LinkFeedEvent::Link {
                host: host.to_string(),
                up: false,
                reason: Some(reason.to_string()),
                ver,
            });
            return Some(HostReadyLog {
                host: host.to_string(),
                up: false,
                reason,
                ver,
                since_down_ms: None,
                since_up_ms,
            });
        }
        None
    }
}

/// Result of a non-blocking poll of [`LinkSubscription`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LinkTryRecv {
    Event(LinkFeedEvent),
    Empty,
    Closed,
}

/// Subscription to [`LinkTracker`] link and bus-liveness events (`watch_links`).
pub struct LinkSubscription {
    tracker: Arc<LinkTracker>,
    id: u64,
    rx: std::sync::mpsc::Receiver<LinkFeedEvent>,
    wake_rd: Option<OwnedFd>,
    wake_tx: Option<WakeSender>,
}

impl LinkSubscription {
    pub(super) fn new(
        tracker: Arc<LinkTracker>,
        id: u64,
        rx: std::sync::mpsc::Receiver<LinkFeedEvent>,
        wake_rd: Option<OwnedFd>,
        wake_tx: Option<WakeSender>,
    ) -> Self {
        Self {
            tracker,
            id,
            rx,
            wake_rd,
            wake_tx,
        }
    }

    /// Blocks until the next [`LinkFeedEvent`], or `None` if disconnected/overflowed.
    pub fn recv(&self) -> Option<LinkFeedEvent> {
        self.rx.recv().ok()
    }

    /// Waits up to `timeout` for the next [`LinkFeedEvent`] (used by tests).
    pub fn recv_timeout(
        &self,
        timeout: Duration,
    ) -> Result<LinkFeedEvent, std::sync::mpsc::RecvTimeoutError> {
        self.rx.recv_timeout(timeout)
    }

    /// Pops an already-queued event without waiting.
    pub fn try_recv(&self) -> Option<LinkFeedEvent> {
        self.rx.try_recv().ok()
    }

    /// Pops an already-queued event without waiting, distinguishing an empty
    /// queue from a closed/overflowed subscription.
    pub fn try_recv_checked(&self) -> LinkTryRecv {
        match self.rx.try_recv() {
            Ok(ev) => LinkTryRecv::Event(ev),
            Err(std::sync::mpsc::TryRecvError::Empty) => LinkTryRecv::Empty,
            Err(std::sync::mpsc::TryRecvError::Disconnected) => LinkTryRecv::Closed,
        }
    }

    /// Non-blocking pipe read fd that becomes `POLLIN`-readable whenever new
    /// events are queued or the subscription closes (for `poll(2)` loops).
    pub fn wake_fd(&self) -> Option<RawFd> {
        self.wake_rd.as_ref().map(AsRawFd::as_raw_fd)
    }

    /// Drains the wake pipe BEFORE clearing the pending flag (M1), then call
    /// [`LinkSubscription::try_recv_checked`].
    pub fn drain_wake(&self) {
        if let (Some(rd), Some(tx)) = (&self.wake_rd, &self.wake_tx) {
            tx.drain_and_clear(rd.as_raw_fd());
        }
    }

    /// Returns `true` if a wakeup arrived after the last [`LinkSubscription::drain_wake`].
    /// Call right before parking in `poll(2)` so no event can be missed (M1).
    pub fn is_wake_pending(&self) -> bool {
        self.wake_tx.as_ref().is_some_and(WakeSender::is_pending)
    }
}

impl Drop for LinkSubscription {
    fn drop(&mut self) {
        self.tracker
            .state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .watchers
            .remove(self.id);
    }
}

pub(super) fn random_tracker_nonce() -> [u8; 16] {
    static FALLBACK_SEQ: AtomicU64 = AtomicU64::new(1);
    let mut buf = [0u8; 16];
    if let Ok(mut f) = std::fs::File::open("/dev/urandom")
        && std::io::Read::read_exact(&mut f, &mut buf).is_ok()
    {
        return buf;
    }
    let pid = u64::from(std::process::id());
    let seq = FALLBACK_SEQ.fetch_add(1, Ordering::Relaxed);
    buf[0..8].copy_from_slice(&pid.to_be_bytes());
    buf[8..16].copy_from_slice(&seq.to_be_bytes());
    buf
}

pub(super) fn encode_probe_barrier(nonce: &[u8; 16], session_id: u64, pgen: u64) -> [u8; 32] {
    let mut payload = [0u8; 32];
    payload[0..16].copy_from_slice(nonce);
    payload[16..24].copy_from_slice(&session_id.to_be_bytes());
    payload[24..32].copy_from_slice(&pgen.to_be_bytes());
    payload
}

pub(super) fn parse_probe_barrier(
    data: &[u8],
    expected_nonce: &[u8; 16],
    expected_session_id: u64,
) -> Option<u64> {
    if data.len() != 32 || &data[0..16] != expected_nonce {
        return None;
    }
    let sid = u64::from_be_bytes(data[16..24].try_into().ok()?);
    if sid != expected_session_id {
        return None;
    }
    Some(u64::from_be_bytes(data[24..32].try_into().ok()?))
}
