//! [`LinkTracker`]: remote host readiness tracking (`alive` AND `serves/stream`),
//! `watch_links` feed, `probe` with FIFO barriers, and session lifecycle.

use std::collections::BTreeMap;
use std::path::PathBuf;
#[cfg(feature = "test-seams")]
use std::sync::atomic::AtomicBool;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

use zenoh::Wait;

use crate::client::{Conn, DEFAULT_RPC_TIMEOUT, SubscribeKey};
use crate::contract::{
    OP_STREAM, PROBE_REASON_MANUAL, PROBE_REASON_NETWORK, PROBE_REASON_WAKE, ProbeRequest,
    SERVES_DP, STREAM_WINDOW, StreamCounts, host_of_key, serves_dp_key, subject_alive,
    subject_local, subject_serves,
};
use crate::runtime::{CancelFn, Context};

use super::io::{StreamAbort, wake_pipe};
use super::link_state::{
    HostReadyLog, LinkState, LinkSubscription, WATCH_LINKS_QUEUE_CAP, WatcherSlot,
    encode_probe_barrier, parse_probe_barrier, random_tracker_nonce,
};
use super::target::StreamTarget;
use super::{LinkFeedEvent, StreamDialError, StreamErrorCode};

/// Tracks remote host readiness (`alive` AND `serves/stream`), drives
/// `watch_links` and `probe`, and opens outgoing streams with B1/B2/B3 guarantees.
#[cfg(feature = "test-seams")]
type BarrierWaitHook = Arc<dyn Fn() + Send + Sync>;

pub type PeerLinkUpHook = Arc<dyn Fn(&str) + Send + Sync>;

pub struct LinkTracker {
    pub(super) own_host: String,
    pub(super) bus_dir: Option<PathBuf>,
    pub(super) window: u32,
    pub(super) open_timeout: Duration,
    pub(super) tracker_nonce: [u8; 16],
    pub(super) stop_ctx: Context,
    stop_cancel: CancelFn,
    next_session_id: AtomicU64,
    next_probe_gen: AtomicU64,
    pub(super) state: Mutex<LinkState>,
    pub(super) state_cv: Condvar,
    pub(super) pumps_cv: Condvar,
    on_peer_link_up: Mutex<Option<PeerLinkUpHook>>,
    #[cfg(feature = "test-seams")]
    drop_probe_barrier: AtomicBool,
    #[cfg(feature = "test-seams")]
    on_barrier_wait: Mutex<Option<BarrierWaitHook>>,
}

impl LinkTracker {
    /// Creates a new [`LinkTracker`] for `own_host` (initially `bus_up = false`
    /// until [`LinkTracker::run_session`] attaches a live bus connection).
    pub fn new(own_host: impl Into<String>, bus_dir: Option<PathBuf>) -> Arc<Self> {
        Self::with_options(own_host, bus_dir, STREAM_WINDOW, DEFAULT_RPC_TIMEOUT)
    }

    pub fn with_options(
        own_host: impl Into<String>,
        bus_dir: Option<PathBuf>,
        window: u32,
        open_timeout: Duration,
    ) -> Arc<Self> {
        let (stop_ctx, stop_cancel) = Context::with_cancel(&Context::background());
        Arc::new(Self {
            own_host: own_host.into(),
            bus_dir,
            window: window.clamp(1, STREAM_WINDOW),
            open_timeout,
            tracker_nonce: random_tracker_nonce(),
            stop_ctx,
            stop_cancel,
            next_session_id: AtomicU64::new(1),
            next_probe_gen: AtomicU64::new(1),
            state: Mutex::new(LinkState::new()),
            state_cv: Condvar::new(),
            pumps_cv: Condvar::new(),
            on_peer_link_up: Mutex::new(None),
            #[cfg(feature = "test-seams")]
            drop_probe_barrier: AtomicBool::new(false),
            #[cfg(feature = "test-seams")]
            on_barrier_wait: Mutex::new(None),
        })
    }

    /// Drops incoming `probe_barrier` messages on the session thread so tests
    /// can deterministically park `probe()` in its barrier wait (`test-seams`).
    #[cfg(feature = "test-seams")]
    #[doc(hidden)]
    pub fn set_drop_probe_barrier(&self, drop: bool) {
        self.drop_probe_barrier.store(drop, Ordering::SeqCst);
    }

    /// Registers a callback invoked while holding `self.state` right before
    /// `probe()` parks in `state_cv.wait_timeout` (`test-seams`).
    #[cfg(feature = "test-seams")]
    #[doc(hidden)]
    pub fn set_on_barrier_wait(&self, hook: Option<Arc<dyn Fn() + Send + Sync>>) {
        *self
            .on_barrier_wait
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = hook;
    }

    /// Registers a non-blocking callback invoked whenever a peer host comes up
    /// (`alive` put or link transition to ready), used to clear Data Plane
    /// `udp_failed` caches strictly on events (`J9`).
    pub fn set_on_peer_link_up(&self, hook: Option<PeerLinkUpHook>) {
        *self
            .on_peer_link_up
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = hook;
    }

    fn notify_peer_link_up(&self, host: &str) {
        let hook = self
            .on_peer_link_up
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        if let Some(cb) = hook {
            cb(host);
        }
    }

    /// Reports whether `host` currently advertises `rmux/<host>/serves/dp`.
    pub fn host_serves_dp(&self, host: &str) -> bool {
        let st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        st.serves_dp_hosts.contains(host)
    }

    /// Waits event-driven until `host` is (or is not) advertising `serves/dp`.
    #[doc(hidden)]
    pub fn wait_host_serves_dp(&self, host: &str, expected: bool, timeout: Duration) -> bool {
        let deadline = Instant::now() + timeout;
        let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        loop {
            if st.serves_dp_hosts.contains(host) == expected {
                return true;
            }
            let rem = deadline.saturating_duration_since(Instant::now());
            if rem.is_zero() {
                return false;
            }
            let (guard, res) = self
                .state_cv
                .wait_timeout(st, rem)
                .unwrap_or_else(|e| e.into_inner());
            st = guard;
            if res.timed_out() {
                return st.serves_dp_hosts.contains(host) == expected;
            }
        }
    }

    /// Waits event-driven until `host` is (or is not) tracked as `alive`.
    #[doc(hidden)]
    pub fn wait_host_alive(&self, host: &str, expected: bool, timeout: Duration) -> bool {
        let deadline = Instant::now() + timeout;
        let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        loop {
            if st.alive_hosts.contains(host) == expected {
                return true;
            }
            let rem = deadline.saturating_duration_since(Instant::now());
            if rem.is_zero() {
                return false;
            }
            let (guard, res) = self
                .state_cv
                .wait_timeout(st, rem)
                .unwrap_or_else(|e| e.into_inner());
            st = guard;
            if res.timed_out() {
                return st.alive_hosts.contains(host) == expected;
            }
        }
    }

    /// Registers an additional known host name (for in-memory tests without a
    /// `trusted-peers` directory on disk).
    pub fn add_known_host(&self, host: impl Into<String>) {
        self.state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .known_hosts
            .insert(host.into());
    }

    /// Milliseconds since `host` last became ready (`up = true`), for
    /// `wake-timeline: stream_open` correlation.
    pub fn since_host_up_ms(&self, host: &str) -> Option<u64> {
        let st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        st.last_up_at
            .get(host)
            .map(|t| t.elapsed().as_millis() as u64)
    }

    /// Runs one attached bus session, following `rmux/*/alive` and
    /// `rmux/*/serves/stream` strictly via liveliness subscription events (B3,
    /// zero `alive_now` calls), until the subscription closes or `session_ctx` /
    /// `self.stop()` cancels.
    pub fn run_session(
        self: &Arc<Self>,
        alive_conn: Conn,
        op_conn: Conn,
        session_ctx: &Context,
    ) -> anyhow::Result<()> {
        self.run_session_with_ready(alive_conn, op_conn, session_ctx, || {})
    }

    /// Like [`LinkTracker::run_session`], invoking `on_ready` as soon as the
    /// liveliness subscriptions are flushed and `bus_up` is published.
    pub fn run_session_with_ready(
        self: &Arc<Self>,
        alive_conn: Conn,
        op_conn: Conn,
        session_ctx: &Context,
        on_ready: impl FnOnce(),
    ) -> anyhow::Result<()> {
        // Tie `session_ctx`, `self.stop_ctx`, and local router disconnect
        // (`rmux/<own_host>/local/flush` losing its queryable when `agent-busd`
        // exits) into one cancelable context. Zenoh client sessions do not close
        // local subscriptions on router disconnect, so watching `local/flush`'s
        // matching status detects local `agent-busd` shutdown immediately with
        // zero timers or polling even when no peers are linked.
        let (loop_ctx, loop_cancel) = Context::with_cancel(&self.stop_ctx);
        let cancel_on_session = loop_cancel.clone();
        let _guard = session_ctx.on_done(move || cancel_on_session.cancel());

        let flush_key = subject_local(&self.own_host, "flush");
        let flush_querier = alive_conn
            .session()
            .declare_querier(flush_key.as_str())
            .wait()
            .map_err(|e| anyhow::anyhow!("declaring local flush querier {flush_key}: {e}"))?;
        let cancel_on_bus_drop = loop_cancel.clone();
        let _flush_match_listener = flush_querier
            .matching_listener()
            .callback(move |status| {
                if !status.matching() {
                    cancel_on_bus_drop.cancel();
                }
            })
            .wait()
            .map_err(|e| anyhow::anyhow!("declaring local flush matching listener: {e}"))?;

        let probe_barrier_key = subject_local(&self.own_host, "probe_barrier");
        let mut sub = Self::subscribe_session_keys(&alive_conn, &probe_barrier_key)?;
        alive_conn.flush_timeout(self.open_timeout)?;
        op_conn.flush_timeout(self.open_timeout)?;

        if !flush_querier
            .matching_status()
            .wait()
            .is_ok_and(|s| s.matching())
        {
            loop_cancel.cancel();
        }

        let session_id = self.next_session_id.fetch_add(1, Ordering::Relaxed);
        {
            let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
            st.bus_up = true;
            st.session_id = session_id;
            st.conn = Some(op_conn);
            st.alive_conn = Some(alive_conn.clone());
            st.alive_hosts.clear();
            st.serves_stream_hosts.clear();
            st.serves_dp_hosts.clear();
            st.ready_hosts.clear();
            st.probes.clear_all();
            st.broadcast(LinkFeedEvent::Bus { up: true });
            self.state_cv.notify_all();
        }
        on_ready();

        let serves_suffix = format!("serves/{OP_STREAM}");
        let serves_dp_suffix = format!("serves/{SERVES_DP}");
        while let Ok(msg) = sub.next_msg_ctx(&loop_ctx) {
            // L5: on any dropped liveliness event, abort all active outgoing
            // streams, mark ready hosts down, and re-subscribe to resnapshot.
            if sub.take_dropped() {
                if !self.handle_liveliness_dropped(session_id) {
                    break;
                }
                drop(sub);
                match Self::subscribe_session_keys(&alive_conn, &probe_barrier_key) {
                    Ok(new_sub) => {
                        sub = new_sub;
                        if alive_conn.flush_timeout(self.open_timeout).is_err() {
                            break;
                        }
                        continue;
                    }
                    Err(_) => break,
                }
            }

            // Round 2 E + L2: FIFO probe barrier processed strictly AFTER every
            // liveliness DELETE caused by that probe generation. Match the
            // per-tracker random nonce and session_id so two LinkTrackers on
            // the same host never clear each other's armed probe reasons.
            if msg.subject == probe_barrier_key {
                self.handle_probe_barrier(session_id, &msg.data);
                continue;
            }

            let deleted = msg.is_delete();
            let alive_host = host_of_key(&msg.subject, "alive");
            if !alive_host.is_empty() {
                if !self.handle_alive_event(session_id, alive_host, deleted) {
                    break;
                }
                continue;
            }
            let serves_dp_host = host_of_key(&msg.subject, &serves_dp_suffix);
            if !serves_dp_host.is_empty() {
                if !self.handle_serves_dp_event(session_id, serves_dp_host, deleted) {
                    break;
                }
                continue;
            }
            let serves_host = host_of_key(&msg.subject, &serves_suffix);
            if !serves_host.is_empty()
                && !self.handle_serves_stream_event(session_id, serves_host, deleted)
            {
                break;
            }
        }

        self.mark_bus_down(session_id);
        Ok(())
    }

    fn subscribe_session_keys(
        alive_conn: &Conn,
        probe_barrier_key: &str,
    ) -> anyhow::Result<crate::client::Subscription> {
        alive_conn.subscribe_keys(&[
            SubscribeKey::Alive(subject_alive("*")),
            SubscribeKey::Alive(subject_serves("*", OP_STREAM)),
            SubscribeKey::Alive(serves_dp_key("*")),
            SubscribeKey::Put(probe_barrier_key.to_string()),
        ])
    }

    /// Returns `false` if this session is no longer active and the loop should break.
    fn handle_liveliness_dropped(&self, session_id: u64) -> bool {
        let (aborts, ready_logs): (Vec<StreamAbort>, Vec<HostReadyLog>) = {
            let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
            if st.session_id != session_id {
                return false;
            }
            let ready: Vec<String> = st.ready_hosts.iter().cloned().collect();
            let mut logs = Vec::new();
            for h in ready {
                if let Some(log) = st.maybe_mark_down(&h, Some("liveliness_dropped")) {
                    logs.push(log);
                }
            }
            st.alive_hosts.clear();
            st.serves_stream_hosts.clear();
            st.serves_dp_hosts.clear();
            st.ready_hosts.clear();
            st.probes.clear_all();
            self.state_cv.notify_all();
            let aborts = st.outgoing.all_aborts();
            (aborts, logs)
        };
        for a in aborts {
            a.trigger("liveliness_dropped");
        }
        for log in ready_logs {
            log.emit();
        }
        true
    }

    fn handle_probe_barrier(&self, session_id: u64, data: &[u8]) {
        #[cfg(feature = "test-seams")]
        if self.drop_probe_barrier.load(Ordering::SeqCst) {
            return;
        }
        if let Some(pgen) = parse_probe_barrier(data, &self.tracker_nonce, session_id) {
            let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
            if st.session_id == session_id {
                st.probes.mark_barrier_cleared(pgen);
                self.state_cv.notify_all();
            }
        }
    }

    fn handle_alive_event(&self, session_id: u64, alive_host: &str, deleted: bool) -> bool {
        // L2: never report this bus's own host in `watch_links`.
        if alive_host.eq_ignore_ascii_case(&self.own_host) {
            return true;
        }
        let (since_down_ms, ready_log, aborts) = {
            let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
            if st.session_id != session_id {
                return false;
            }
            let since_down_ms = st
                .last_down_at
                .get(alive_host)
                .map(|t| t.elapsed().as_millis() as u64);
            if !deleted {
                st.alive_hosts.insert(alive_host.to_string());
                st.seen_hosts.insert(alive_host.to_string());
                let ready_log = st.maybe_mark_ready(alive_host);
                self.state_cv.notify_all();
                (since_down_ms, ready_log, Vec::new())
            } else {
                st.alive_hosts.remove(alive_host);
                let ready_log = st.maybe_mark_down(alive_host, None);
                self.state_cv.notify_all();
                let aborts = st.outgoing.aborts_for_host(alive_host);
                (since_down_ms, ready_log, aborts)
            }
        };
        for a in aborts {
            a.trigger("alive_delete");
        }
        tracing::info!(
            host = alive_host,
            key = "alive",
            action = if deleted { "delete" } else { "put" },
            since_down_ms,
            "wake-timeline: liveliness"
        );
        if let Some(log) = ready_log {
            let became_up = log.up;
            log.emit();
            if became_up {
                self.notify_peer_link_up(alive_host);
            }
        } else if !deleted {
            self.notify_peer_link_up(alive_host);
        }
        true
    }

    fn handle_serves_dp_event(&self, session_id: u64, serves_dp_host: &str, deleted: bool) -> bool {
        if serves_dp_host.eq_ignore_ascii_case(&self.own_host) {
            return true;
        }
        {
            let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
            if st.session_id != session_id {
                return false;
            }
            if !deleted {
                st.serves_dp_hosts.insert(serves_dp_host.to_string());
                st.seen_hosts.insert(serves_dp_host.to_string());
            } else {
                st.serves_dp_hosts.remove(serves_dp_host);
            }
            self.state_cv.notify_all();
        }
        if !deleted {
            self.notify_peer_link_up(serves_dp_host);
        }
        true
    }

    fn handle_serves_stream_event(
        &self,
        session_id: u64,
        serves_host: &str,
        deleted: bool,
    ) -> bool {
        // L2: never report this bus's own host in `watch_links`.
        if serves_host.eq_ignore_ascii_case(&self.own_host) {
            return true;
        }
        let (since_down_ms, ready_log) = {
            let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
            if st.session_id != session_id {
                return false;
            }
            let since_down_ms = st
                .last_down_at
                .get(serves_host)
                .map(|t| t.elapsed().as_millis() as u64);
            let ready_log = if !deleted {
                st.serves_stream_hosts.insert(serves_host.to_string());
                st.seen_hosts.insert(serves_host.to_string());
                st.maybe_mark_ready(serves_host)
            } else {
                st.serves_stream_hosts.remove(serves_host);
                // Nit 2 + L8: if a probe armed a down reason for this host,
                // consume it even if `serves/stream` DELETE arrives ahead of
                // `alive` DELETE; otherwise report `not_ready` while `alive`
                // is still held, or `host_offline` if `alive` is already gone.
                let explicit = if st.alive_hosts.contains(serves_host) {
                    Some(st.probes.take_reason(serves_host).unwrap_or("not_ready"))
                } else {
                    None
                };
                st.maybe_mark_down(serves_host, explicit)
            };
            (since_down_ms, ready_log)
        };
        tracing::info!(
            host = serves_host,
            key = "serves_stream",
            action = if deleted { "delete" } else { "put" },
            since_down_ms,
            "wake-timeline: liveliness"
        );
        if let Some(log) = ready_log {
            let became_up = log.up;
            log.emit();
            if became_up {
                self.notify_peer_link_up(serves_host);
            }
        }
        true
    }

    fn mark_bus_down(&self, session_id: u64) {
        let aborts: Vec<StreamAbort> = {
            let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
            if st.session_id != session_id || !st.bus_up {
                return;
            }
            st.bus_up = false;
            st.conn = None;
            st.alive_conn = None;
            st.alive_hosts.clear();
            st.serves_stream_hosts.clear();
            st.serves_dp_hosts.clear();
            st.ready_hosts.clear();
            st.probes.clear_all();
            st.broadcast(LinkFeedEvent::Bus { up: false });
            self.state_cv.notify_all();
            st.outgoing.all_aborts()
        };
        for a in aborts {
            a.trigger("bus_down");
        }
    }

    /// Subscribes to the live `watch_links` feed, starting with an atomic
    /// initial snapshot (`bus` + every ready or known-down host).
    pub fn subscribe_links(self: &Arc<Self>) -> LinkSubscription {
        let (tx, rx) = std::sync::mpsc::sync_channel(WATCH_LINKS_QUEUE_CAP);
        let (wake_rd, wake_tx) = match wake_pipe() {
            Ok((rd, wr)) => (Some(rd), Some(wr)),
            Err(_) => (None, None),
        };
        let slot = WatcherSlot {
            tx,
            wake: wake_tx.clone(),
        };
        let id = {
            let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
            let id = st.watchers.alloc_id();

            let _ = slot.send(LinkFeedEvent::Bus { up: st.bus_up });
            let mut ready: Vec<String> = st.ready_hosts.iter().cloned().collect();
            ready.sort();
            for host in ready {
                let ver = st.link_ver.get(&host).copied().unwrap_or(0);
                let _ = slot.send(LinkFeedEvent::Link {
                    host,
                    up: true,
                    reason: None,
                    ver,
                });
            }
            let mut downs: Vec<(String, &'static str)> = st
                .down_reasons
                .iter()
                .filter(|(h, _)| !st.ready_hosts.contains(*h))
                .map(|(h, &r)| (h.clone(), r))
                .collect();
            downs.sort_by(|a, b| a.0.cmp(&b.0));
            for (host, reason) in downs {
                let ver = st.link_ver.get(&host).copied().unwrap_or(0);
                let _ = slot.send(LinkFeedEvent::Link {
                    host,
                    up: false,
                    reason: Some(reason.to_string()),
                    ver,
                });
            }

            st.watchers.insert(id, slot);
            id
        };
        LinkSubscription::new(Arc::clone(self), id, rx, wake_rd, wake_tx)
    }

    /// Triggers `LOCAL_PROBE` on `agent-busd` with `reason` (`wake`, `network`,
    /// or `manual`). Never uses cached `alive_now`: any dead TLS link closed by
    /// `agent-busd` before the local `alive_conn` flush and FIFO barrier delivers
    /// a liveliness subscription `DELETE` tagged with `"waking"` or
    /// `"network_changed"`; any probe-caused `DELETE` arriving asynchronously
    /// after the barrier is reported as `"host_offline"`, and viewers reconnect
    /// the same way on the next `up` event.
    pub fn probe(&self, reason: &str) -> Result<(), StreamDialError> {
        let reason = if reason.is_empty() {
            PROBE_REASON_MANUAL
        } else {
            reason
        };
        let down_reason = match reason {
            PROBE_REASON_WAKE => Some("waking"),
            PROBE_REASON_NETWORK => Some("network_changed"),
            PROBE_REASON_MANUAL => None,
            other => {
                return Err(StreamDialError::new(
                    StreamErrorCode::BadRequest,
                    format!("invalid probe reason {other:?}: expected wake, network, or manual"),
                ));
            }
        };

        // L8 + Round 2 E: arm a per-host pending down reason tagged with this
        // probe's unique generation. Once `probe_ctx` and `alive_conn` flush
        // complete, a FIFO barrier through the session thread clears only this
        // generation's unconsumed entries (so concurrent probes never clear
        // each other's reasons and reasons never outlive the probe).
        let probe_gen = down_reason.map(|_| self.next_probe_gen.fetch_add(1, Ordering::Relaxed));
        let (conn, alive_conn, session_id) = {
            let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
            let Some(conn) = st.conn.clone() else {
                return Err(StreamDialError::new(
                    StreamErrorCode::BusDown,
                    "local bus is not connected",
                ));
            };
            if let (Some(pgen), Some(dr)) = (probe_gen, down_reason) {
                let hosts: Vec<String> = st
                    .ready_hosts
                    .iter()
                    .chain(st.alive_hosts.iter())
                    .cloned()
                    .collect();
                st.probes.arm(hosts, pgen, dr);
            }
            (conn, st.alive_conn.clone(), st.session_id)
        };

        let req = ProbeRequest {
            reason: reason.to_string(),
            gone_addrs: Vec::new(),
        };
        let probe_res = conn.probe_ctx(&self.stop_ctx, &req, self.open_timeout);

        // M1: if shutdown already cancelled `stop_ctx`, skip the local router
        // flush and barrier wait, clear this probe's armed reasons, and return
        // `BusDown` immediately so `StreamServer::stop()` never stalls.
        if self.stop_ctx.is_done() {
            if let Some(pgen) = probe_gen {
                let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
                st.probes.clear_gen(pgen);
            }
            return Err(StreamDialError::new(
                StreamErrorCode::BusDown,
                "bus stream server stopping",
            ));
        }

        if let Some(ac) = &alive_conn {
            let _ = ac.flush_timeout(self.open_timeout);
        }

        if let Some(pgen) = probe_gen {
            let barrier_sent = if let Some(ac) = &alive_conn {
                let payload = encode_probe_barrier(&self.tracker_nonce, session_id, pgen);
                ac.publish(&subject_local(&self.own_host, "probe_barrier"), payload)
                    .is_ok()
            } else {
                false
            };

            if barrier_sent {
                #[cfg(feature = "test-seams")]
                let hook = self
                    .on_barrier_wait
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .clone();
                self.wait_probe_barrier(session_id, pgen, || {
                    #[cfg(feature = "test-seams")]
                    if let Some(cb) = &hook {
                        cb();
                    }
                });
            } else {
                let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
                st.probes.clear_gen(pgen);
            }
        }

        if self.stop_ctx.is_done() {
            return Err(StreamDialError::new(
                StreamErrorCode::BusDown,
                "bus stream server stopping",
            ));
        }

        if let Err(e) = probe_res {
            return Err(StreamDialError::new(
                StreamErrorCode::BusDown,
                format!("bus probe failed: {e:#}"),
            ));
        }
        Ok(())
    }

    pub(super) fn wait_probe_barrier(&self, session_id: u64, pgen: u64, mut on_wait: impl FnMut()) {
        let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let deadline = Instant::now() + self.open_timeout;
        while !st.probes.take_cleared(pgen)
            && st.bus_up
            && st.session_id == session_id
            && !self.stop_ctx.is_done()
        {
            let rem = deadline.saturating_duration_since(Instant::now());
            if rem.is_zero() {
                break;
            }
            on_wait();
            let (guard, res) = self
                .state_cv
                .wait_timeout(st, rem)
                .unwrap_or_else(|e| e.into_inner());
            st = guard;
            if res.timed_out() {
                break;
            }
        }
        // Defensive cleanup in case the session disconnected or barrier timed out.
        st.probes.clear_gen(pgen);
    }

    /// Current outgoing stream counts (total and per target host).
    pub fn outgoing_counts(&self) -> (usize, BTreeMap<String, usize>) {
        let st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        st.outgoing.counts()
    }

    /// Combines this tracker's outgoing counts with an optional [`StreamTarget`]'s
    /// incoming counts for `agent bus status`.
    pub fn stream_counts(&self, target: Option<&StreamTarget>) -> StreamCounts {
        let (outgoing, by_host) = self.outgoing_counts();
        let (incoming, by_caller) = target.map_or((0, BTreeMap::new()), StreamTarget::counts);
        StreamCounts {
            incoming,
            outgoing,
            by_host,
            by_caller,
        }
    }

    /// Peak userspace buffered bytes across outgoing streams (`test-seams`).
    #[cfg(feature = "test-seams")]
    #[doc(hidden)]
    pub fn max_buffered_bytes(&self) -> usize {
        let st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        st.outgoing.max_buffered_bytes()
    }

    /// Aborts all active streams, closes all `watch_links` subscribers, and
    /// waits until every outgoing pump has exited.
    pub fn stop(&self) {
        self.stop_cancel.cancel();
        let aborts: Vec<StreamAbort> = {
            let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
            st.bus_up = false;
            st.conn = None;
            st.alive_conn = None;
            st.watchers.drain_and_wake();
            // M1: wake any `probe()` parked in `wait_probe_barrier` (and any
            // `wait_host_alive` waiter) immediately instead of waiting for `open_timeout`.
            self.state_cv.notify_all();
            st.outgoing.all_aborts()
        };
        for a in aborts {
            a.trigger("shutdown");
        }
        let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        while st.outgoing.active_pumps > 0 {
            st = self.pumps_cv.wait(st).unwrap_or_else(|e| e.into_inner());
        }
    }
}
