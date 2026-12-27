//! QUIC Data Plane channel demuxing, `latest_wins` uni-streams, `I8`/`I9`-paced
//! RFC 9221 datagrams, `I10` `1+1` outbox pump, `M5` piggybacked `PATH_TELEMETRY`,
//! and ephemeral FD-bound `ListenerRegistry` (`PLAN.md §4.1`, §4.4A/B, Phase 2a/3a/3b).
//!
//! Key invariants:
//! - Channel lifetime == its control bi-stream's lifetime (`J1`, `J9`): ZERO bind
//!   tokens, ZERO TTL timers!
//! - Parity-partitioned `channel_id: u16` allocation (server target -> even IDs,
//!   client target -> odd IDs) prevents collisions on symmetric `leaf <-> hub`
//!   QUIC connections.
//! - `agent-busd` ALWAYS owns prepending `[channel_id: u16 LE]` on outbound
//!   datagrams and stripping/demuxing it on inbound datagrams (preventing channel
//!   spoofing; `max_datagram_payload = conn.max_datagram_size() - 2`).
//! - `I8`: Per-channel `max_bandwidth_bps` [`TokenBucket`] enforced BEFORE
//!   `conn.send_datagram(...)` (`quinn-proto` sends DATAGRAM frames ahead of all
//!   STREAM frames).
//! - `I9`: Outbound datagrams on `LatestWins` channels are paced against
//!   `conn.datagram_send_buffer_space()` with [`OutboundDatagramQueue`]
//!   (`MAX_PENDING_DATAGRAMS = 4`); `BoundedFifo` sequential RT channels send
//!   directly into QUIC's compact drop-oldest `8 KiB` send buffer (zero drop-tail,
//!   zero extra `datagram_send_buffer_space()` lock per audio packet).
//! - `I10`: `data_fd` uses [`DataFrameOutbox`] with per-channel [`DatagramQueuePolicy`]
//!   (`LatestWins` 1+1 overwrite for state channels; `BoundedFifo { cap: 32, max_age: 25 ms }`
//!   for `stage.desk.rt/*` sequential RT audio; never corrupts mid-frame).
//! - `M5` / `J9`: `0x05 PATH_TELEMETRY` (24 B LE, packing [`FactoredPathMetrics`] in
//!   `flags` bits `3..=31`) is strictly piggybacked on `LatestWins` channels — ZERO
//!   periodic timers and gated off `BoundedFifo` RT audio channels (`0` `conn.stats()` locks/s).

use std::collections::{HashMap, VecDeque};
use std::io;
use std::os::fd::{AsRawFd, RawFd};
use std::sync::atomic::{AtomicU16, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use quinn::{ReadError, VarInt, WriteError};
use tokio::net::UnixStream;
use tokio::sync::{Notify, mpsc, oneshot, watch};

pub use agent_dp_wire::ListenerAcceptNotice;

use crate::contract::{STREAM_ERR_BAD_REQUEST, STREAM_ERR_REFUSED, STREAM_ERR_TOO_MANY};
use crate::dp::close::{ERR_BRIDGE_ERROR, ExplicitSendStream, is_local_peer_write_closed_fd};
use crate::dp::config::{
    DEFAULT_ADHOC_DATAGRAM_MAX_BPS, DEFAULT_DATAGRAM_MAX_BPS, HARD_MAX_DATAGRAM_BPS,
    priority_for_uni_stream,
};
use crate::dp::data_frame::{
    DEFAULT_RT_DATAGRAM_FIFO_CAP, DEFAULT_RT_DATAGRAM_MAX_AGE, DataFrame, DataFrameOutbox,
    DataFrameOutboxTokioExt as _, DataFrameReadStep, DataFrameReaderState, DatagramQueuePolicy,
    FactoredPathMetrics, MAX_DATA_FRAME_PAYLOAD, PathTelemetry, ResetDirection,
    TELEMETRY_CC_EVENTS_MAX, TELEMETRY_FLAG_CONGESTED, TELEMETRY_FLAG_MTU_CHANGED,
    TELEMETRY_FLAG_STALLED_50MS, TELEMETRY_LOSS_PERMILLE_MAX, TELEMETRY_QUEUE_DELAY_MAX,
};
use crate::dp::ipc::send_with_fds_async;
use crate::dp::preamble::{DataChannelMode, DpChannelOpenReq, is_adhoc_capability};

/// QUIC uni-stream reset / stop-sending error code when a newer `0x02 STREAM_NEW`
/// supersedes a prior in-flight `latest_wins` uni-stream (matches Stage `ERR_STALE_GOP`).
pub const ERR_SUPERSEDED: u32 = 0x0001;

/// QUIC uni-stream stop-sending code when a peer opens a uni-stream referencing
/// an unknown, closed, or unauthorized `channel_id`.
pub const ERR_UNKNOWN_CHANNEL: u32 = 0x0006;

/// Small bounded drop-oldest userspace queue depth for outbound datagrams when
/// `conn.datagram_send_buffer_space()` is full (`I9`).
pub const MAX_PENDING_DATAGRAMS: usize = 4;

/// Minimum active-event interval between routine piggybacked `0x05 PATH_TELEMETRY`
/// snapshots (zero timer wakeups — evaluated only while active frames are flowing;
/// MTU/stall/congestion transitions always emit immediately).
const ROUTINE_TELEMETRY_MIN_INTERVAL: Duration = Duration::from_millis(100);

/// TX queue age threshold (`>= 50 ms`) triggering `TELEMETRY_FLAG_STALLED_50MS` (`M5`).
const STALL_THRESHOLD_MS: u16 = 50;

/// Maximum `data_fd` frames processed per `readable()` wakeup before yielding
/// back to the `tokio::select!` loop so outbound/inbound flushes stay fair (`M6`).
const MAX_READ_FRAMES_PER_WAKE: usize = 64;

/// Rolling window for `min_rtt_us` baseline tracking inside [`TelemetryTracker`] (`10 s`,
/// using a 2-bucket sliding minimum so route shifts adapt cleanly without forgetting lows).
const MIN_RTT_WINDOW: Duration = Duration::from_secs(10);

/// Returns `true` when `capability` carries sequential real-time datagrams
/// (`stage.desk.rt/*`) rather than idempotent state-replacement snapshots.
#[must_use]
pub fn is_sequential_rt_capability(capability: &str) -> bool {
    capability.starts_with("stage.desk.rt/")
}

/// Resolves the per-channel [`DatagramQueuePolicy`] for `capability`.
///
/// Sequential real-time audio/control channels (`stage.desk.rt/*`) use
/// [`DatagramQueuePolicy::BoundedFifo`] (`cap = 32`, `max_age = 25 ms`) so Wi-Fi
/// bursts or transient `data_fd` `WouldBlock` events never evict sequential Opus
/// frames. All other datagram channels (`stage.scene.*`, `adhoc/*`, `stage.desk.screen/*`)
/// keep [`DatagramQueuePolicy::LatestWins`].
#[must_use]
pub fn datagram_policy_for_capability(capability: &str) -> DatagramQueuePolicy {
    if is_sequential_rt_capability(capability) {
        DatagramQueuePolicy::BoundedFifo {
            cap: DEFAULT_RT_DATAGRAM_FIFO_CAP,
            max_age: DEFAULT_RT_DATAGRAM_MAX_AGE,
        }
    } else {
        DatagramQueuePolicy::LatestWins
    }
}

/// Returns whether piggybacked `M5` `0x05 PATH_TELEMETRY` frames are emitted on a
/// split channel using `policy`.
///
/// Disabled on [`DatagramQueuePolicy::BoundedFifo`] real-time audio channels
/// (`stage.desk.rt/*`) so audio pays **0 `conn.stats()` locks/s** and emits zero
/// unsolicited `PathTelemetry` frames on `data_fd`.
#[must_use]
pub const fn telemetry_enabled_for_policy(policy: DatagramQueuePolicy) -> bool {
    matches!(policy, DatagramQueuePolicy::LatestWins)
}

/// Bounded userspace outbound datagram queue (`I9`) used when QUIC's datagram
/// send buffer cannot immediately accept a frame.
#[derive(Debug)]
pub struct OutboundDatagramQueue {
    cap: usize,
    max_age: Option<Duration>,
    queue: VecDeque<(Vec<u8>, Instant)>,
    evicted_count: u64,
}

impl OutboundDatagramQueue {
    /// Creates an outbound queue configured for `policy`.
    #[must_use]
    pub fn for_policy(policy: DatagramQueuePolicy) -> Self {
        let max_age = match policy {
            DatagramQueuePolicy::LatestWins => None,
            DatagramQueuePolicy::BoundedFifo { max_age, .. } => Some(max_age),
        };
        Self {
            cap: MAX_PENDING_DATAGRAMS,
            max_age,
            queue: VecDeque::with_capacity(MAX_PENDING_DATAGRAMS),
            evicted_count: 0,
        }
    }

    /// Drops queued head datagrams older than `max_age`, returning how many expired.
    pub fn expire_stale(&mut self, now: Instant) -> u64 {
        let Some(max_age) = self.max_age else {
            return 0;
        };
        let mut expired = 0u64;
        while let Some((_, enqueued_at)) = self.queue.front() {
            if now.saturating_duration_since(*enqueued_at) > max_age {
                self.queue.pop_front();
                self.evicted_count += 1;
                expired += 1;
            } else {
                break;
            }
        }
        expired
    }

    /// Enqueues `wire` at timestamp `now`, expiring stale frames first and dropping
    /// the oldest frame only when at capacity. Returns `true` iff any frame was
    /// evicted or expired (never falsely flagging non-evicting pushes as congested).
    pub fn push_at(&mut self, wire: Vec<u8>, now: Instant) -> bool {
        let mut evicted = self.expire_stale(now) > 0;
        if self.queue.len() >= self.cap {
            self.queue.pop_front();
            self.evicted_count += 1;
            evicted = true;
        }
        self.queue.push_back((wire, now));
        evicted
    }

    /// Returns the front queued wire payload without removing it.
    #[must_use]
    pub fn front(&self) -> Option<&[u8]> {
        self.queue.front().map(|(wire, _)| wire.as_slice())
    }

    /// Removes and returns the front queued `(wire, enqueued_at)`.
    pub fn pop_front(&mut self) -> Option<(Vec<u8>, Instant)> {
        self.queue.pop_front()
    }

    /// Age in milliseconds of the oldest queued datagram at `now` (`0` if empty).
    #[must_use]
    pub fn oldest_age_ms(&self, now: Instant) -> u16 {
        self.queue
            .front()
            .map(|(_, t)| {
                now.saturating_duration_since(*t)
                    .as_millis()
                    .min(u128::from(u16::MAX)) as u16
            })
            .unwrap_or(0)
    }

    /// Returns `true` when no outbound datagrams are queued.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.queue.is_empty()
    }

    /// Number of queued outbound datagrams.
    #[must_use]
    pub fn len(&self) -> usize {
        self.queue.len()
    }

    /// Total frames dropped due to capacity or `max_age` expiration.
    #[must_use]
    pub const fn evicted_count(&self) -> u64 {
        self.evicted_count
    }
}

/// Resolves the mandatory `I8` datagram bandwidth cap for a channel (`bps`).
///
/// Every datagram channel (including `stage.*` and `adhoc/*`) gets a non-optional
/// [`TokenBucket`] capped at [`HARD_MAX_DATAGRAM_BPS`] so `u64::MAX` can never
/// bypass `I8`.
#[must_use]
pub fn effective_datagram_max_bps(capability: &str, requested: Option<u64>) -> u64 {
    let default_bps = if is_adhoc_capability(capability) {
        DEFAULT_ADHOC_DATAGRAM_MAX_BPS
    } else {
        DEFAULT_DATAGRAM_MAX_BPS
    };
    requested.unwrap_or(default_bps).min(HARD_MAX_DATAGRAM_BPS)
}

/// Maximum buffered outbound bytes queued on a single active `latest_wins`
/// uni-stream before applying read backpressure on `data_fd`.
const MAX_OUTBOUND_UNI_BUF_BYTES: usize = 2 * MAX_DATA_FRAME_PAYLOAD;

/// Computes usable datagram payload budget for a QUIC connection
/// (`max_datagram_size() - 2` bytes reserved for `[channel_id: u16 LE]`).
#[must_use]
pub fn usable_datagram_payload(conn: &quinn::Connection) -> u16 {
    conn.max_datagram_size()
        .map(|n| n.saturating_sub(2).min(u16::MAX as usize) as u16)
        .unwrap_or(0)
}

// ---------------------------------------------------------------------------
// Metadata-only audit hook (`command_log`, NEVER payload bytes)
// ---------------------------------------------------------------------------

/// Metadata-only audit sink for `data.sock` channel open/close events.
///
/// Implementations record `(verified_caller, capability, mode, reason, duration)`
/// into `command_log` and NEVER receive channel payload bytes.
pub trait ChannelAuditSink: Send + Sync + 'static {
    fn on_channel_open(&self, verified_caller: &str, capability: &str, mode: DataChannelMode);
    fn on_channel_close(
        &self,
        verified_caller: &str,
        capability: &str,
        mode: DataChannelMode,
        reason: &str,
        duration: Duration,
    );
}

// ---------------------------------------------------------------------------
// `I8` Guard: Per-channel `max_bandwidth_bps` token bucket
// ---------------------------------------------------------------------------

/// Per-channel byte token bucket enforcing `max_bandwidth_bps` BEFORE
/// `conn.send_datagram(...)` (`I8`).
#[derive(Debug, Clone)]
pub struct TokenBucket {
    rate_bytes_per_sec: f64,
    burst_bytes: f64,
    tokens: f64,
    last_refill: Instant,
    seeded: bool,
    dropped_count: u64,
}

impl TokenBucket {
    /// Create a token bucket enforcing `max_bandwidth_bps` (bits per second).
    ///
    /// Uses a 50 ms burst window (capped at `64 KiB`), while dynamically allowing
    /// a single valid datagram through once refilled even at very low bitrates.
    #[must_use]
    pub fn new(max_bandwidth_bps: u64) -> Self {
        let rate_bytes_per_sec = (max_bandwidth_bps as f64) / 8.0;
        let burst_bytes = (rate_bytes_per_sec * 0.05).min(64.0 * 1024.0);
        Self {
            rate_bytes_per_sec,
            burst_bytes,
            tokens: 0.0,
            last_refill: Instant::now(),
            seeded: false,
            dropped_count: 0,
        }
    }

    /// Attempt to consume `wire_len` bytes at timestamp `now`.
    /// Returns `true` if allowed, `false` if rate-limited (`dropped_count` incremented).
    pub fn try_consume_at(&mut self, wire_len: usize, now: Instant) -> bool {
        if self.rate_bytes_per_sec <= 0.0 {
            self.dropped_count += 1;
            return false;
        }
        let cost = wire_len as f64;
        let cap = self.burst_bytes.max(cost);
        if !self.seeded {
            self.seeded = true;
            self.last_refill = now;
            self.tokens = cap;
        } else {
            let dt = now
                .saturating_duration_since(self.last_refill)
                .as_secs_f64();
            self.tokens = (self.tokens + dt * self.rate_bytes_per_sec).min(cap);
            self.last_refill = now;
        }
        if self.tokens >= cost {
            self.tokens -= cost;
            true
        } else {
            self.dropped_count += 1;
            false
        }
    }

    /// Attempt to consume `wire_len` bytes at `Instant::now()`.
    pub fn try_consume(&mut self, wire_len: usize) -> bool {
        self.try_consume_at(wire_len, Instant::now())
    }

    /// Total datagrams dropped by this `I8` bandwidth cap.
    #[must_use]
    pub const fn dropped_count(&self) -> u64 {
        self.dropped_count
    }
}

// ---------------------------------------------------------------------------
// `M5` / `J9`: Zero-timer piggybacked `0x05 PATH_TELEMETRY` tracker
// ---------------------------------------------------------------------------

/// Event-driven piggybacked [`PathTelemetry`] builder (ZERO timers).
///
/// Tracks a rolling 2-bucket `min_rtt_us` floor (`MIN_RTT_WINDOW` = 10 s) and
/// interval deltas for `sent_packets`, `lost_packets`, and `congestion_events`
/// so every emitted [`PathTelemetry`] packs [`FactoredPathMetrics`] into bits
/// `3..=31` of `flags` without adding any wire bytes.
#[derive(Debug, Default)]
pub struct TelemetryTracker {
    last_mtu: Option<u16>,
    last_stalled: bool,
    prev_sent_packets: u64,
    prev_lost_packets: u64,
    prev_congestion_events: u64,
    min_rtt_window_start: Option<Instant>,
    min_rtt_cur_us: Option<u32>,
    min_rtt_prev_us: Option<u32>,
    last_emitted_at: Option<Instant>,
}

impl TelemetryTracker {
    #[must_use]
    pub const fn new() -> Self {
        Self {
            last_mtu: None,
            last_stalled: false,
            prev_sent_packets: 0,
            prev_lost_packets: 0,
            prev_congestion_events: 0,
            min_rtt_window_start: None,
            min_rtt_cur_us: None,
            min_rtt_prev_us: None,
            last_emitted_at: None,
        }
    }

    fn seed_min_rtt(&mut self, rtt_us: u32, now: Instant) {
        if rtt_us == 0 {
            return;
        }
        self.min_rtt_window_start = Some(now);
        self.min_rtt_cur_us = Some(rtt_us);
        self.min_rtt_prev_us = None;
    }

    fn update_min_rtt(&mut self, srtt_us: u32, now: Instant) -> u32 {
        if srtt_us == 0 {
            return match (self.min_rtt_cur_us, self.min_rtt_prev_us) {
                (Some(a), Some(b)) => a.min(b),
                (Some(a), None) | (None, Some(a)) => a,
                (None, None) => 0,
            };
        }
        match self.min_rtt_window_start {
            None => {
                self.min_rtt_window_start = Some(now);
                self.min_rtt_cur_us = Some(srtt_us);
                self.min_rtt_prev_us = None;
            }
            Some(start) => {
                let elapsed = now.saturating_duration_since(start);
                if elapsed >= MIN_RTT_WINDOW.saturating_mul(2) {
                    self.min_rtt_prev_us = None;
                    self.min_rtt_cur_us = Some(srtt_us);
                    self.min_rtt_window_start = Some(now);
                } else if elapsed >= MIN_RTT_WINDOW {
                    self.min_rtt_prev_us = self.min_rtt_cur_us;
                    self.min_rtt_cur_us = Some(srtt_us);
                    self.min_rtt_window_start = Some(now);
                } else {
                    self.min_rtt_cur_us =
                        Some(self.min_rtt_cur_us.map_or(srtt_us, |m| m.min(srtt_us)));
                }
            }
        }
        match (self.min_rtt_cur_us, self.min_rtt_prev_us) {
            (Some(a), Some(b)) => a.min(b),
            (Some(a), None) | (None, Some(a)) => a,
            (None, None) => srtt_us,
        }
    }

    /// Builds a [`PathTelemetry`] snapshot directly from raw path metrics and decides
    /// whether to piggyback it on the current active event (first event, MTU change,
    /// `STALLED_50MS` transition, congestion, `force`, or `>= 100 ms` since last emit).
    #[allow(clippy::too_many_arguments)]
    pub fn maybe_build(
        &mut self,
        srtt_us: u32,
        cwnd_bytes: u32,
        sent_packets: u64,
        lost_packets: u64,
        congestion_events: u64,
        max_datagram_payload: u16,
        tx_queue_age_ms: u16,
        extra_congested: bool,
        force: bool,
        now: Instant,
    ) -> Option<PathTelemetry> {
        let min_rtt_us = self.update_min_rtt(srtt_us, now);
        let is_first = self.last_emitted_at.is_none();

        let (delta_sent, delta_lost, delta_cc) = if is_first {
            (0u64, 0u64, 0u64)
        } else {
            (
                sent_packets.saturating_sub(self.prev_sent_packets),
                lost_packets.saturating_sub(self.prev_lost_packets),
                congestion_events.saturating_sub(self.prev_congestion_events),
            )
        };

        let queue_delay_ms = if srtt_us > 0 {
            (srtt_us.saturating_sub(min_rtt_us) / 1_000).min(u32::from(TELEMETRY_QUEUE_DELAY_MAX))
                as u16
        } else {
            0
        };
        let loss_permille = delta_lost
            .saturating_mul(1_000)
            .checked_div(delta_sent)
            .map_or(0, |v| v.min(u64::from(TELEMETRY_LOSS_PERMILLE_MAX)) as u16);
        let cc_events_delta = delta_cc.min(u64::from(TELEMETRY_CC_EVENTS_MAX)) as u8;

        let mtu_changed = self
            .last_mtu
            .is_some_and(|prev| prev != max_datagram_payload);
        let stalled = tx_queue_age_ms >= STALL_THRESHOLD_MS;
        let stall_crossed = stalled != self.last_stalled;
        // Set CONGESTED on real CC events, explicit local congestion (`I8`/`I9` eviction),
        // or elevated interval loss (`>= 3` lost packets, or `>= 2` lost packets at `>= 1.5%`),
        // avoiding false alarms on 0-delta intervals or an isolated single wireless drop
        // without CC intervention (even on small `delta_sent` sub-100 ms windows).
        let elevated_loss = delta_lost >= 3 || (delta_lost >= 2 && loss_permille >= 15);
        let congested = extra_congested || delta_cc > 0 || elevated_loss;

        let routine_due = match self.last_emitted_at {
            None => true,
            Some(prev) => now.saturating_duration_since(prev) >= ROUTINE_TELEMETRY_MIN_INTERVAL,
        };

        if !(force || mtu_changed || stall_crossed || congested || routine_due) {
            return None;
        }

        let mut flags = FactoredPathMetrics {
            queue_delay_ms,
            loss_permille,
            cc_events_delta,
        }
        .pack_flags();
        if stalled {
            flags |= TELEMETRY_FLAG_STALLED_50MS;
        }
        if congested {
            flags |= TELEMETRY_FLAG_CONGESTED;
        }
        if mtu_changed {
            flags |= TELEMETRY_FLAG_MTU_CHANGED;
        }

        let pacing_rate_kbps = if srtt_us > 0 {
            ((u64::from(cwnd_bytes)).saturating_mul(8_000) / u64::from(srtt_us))
                .min(u64::from(u32::MAX)) as u32
        } else {
            0
        };

        self.last_mtu = Some(max_datagram_payload);
        self.last_stalled = stalled;
        self.prev_sent_packets = sent_packets;
        self.prev_lost_packets = lost_packets;
        self.prev_congestion_events = congestion_events;
        self.last_emitted_at = Some(now);

        Some(PathTelemetry {
            srtt_us,
            cwnd_bytes,
            lost_packets: lost_packets.min(u64::from(u32::MAX)) as u32,
            max_datagram_payload,
            tx_queue_age_ms,
            flags,
            pacing_rate_kbps,
        })
    }

    /// Samples live `quinn::Connection` path stats + `busd`-derived `tx_queue_age_ms`
    /// and estimated QUIC send-window drain delay (`M5`, `I16`).
    pub fn sample_conn(
        &mut self,
        conn: &quinn::Connection,
        tx_queue_age_ms: u16,
        pending_outbound_bytes: usize,
        extra_congested: bool,
        force: bool,
        now: Instant,
    ) -> Option<PathTelemetry> {
        let stats = conn.stats();
        let srtt_us = stats.path.rtt.as_micros().min(u128::from(u32::MAX)) as u32;
        let cwnd_bytes = stats.path.cwnd.min(u64::from(u32::MAX)) as u32;
        let sent_packets = stats
            .path
            .sent_packets
            .saturating_sub(stats.path.sent_plpmtud_probes);
        // If quinn already observed a lower min_rtt before this channel opened, seed our
        // rolling floor so initial queuing delay is immediately visible on the first sample.
        if self.min_rtt_cur_us.is_none()
            && !stats.path.min_rtt.is_zero()
            && stats.path.min_rtt < stats.path.rtt
        {
            let quinn_min_us = stats.path.min_rtt.as_micros().min(u128::from(u32::MAX)) as u32;
            self.seed_min_rtt(quinn_min_us, now);
        }
        let max_datagram_payload = usable_datagram_payload(conn);
        // Fold in estimated QUIC drain time when outbound data is backed up behind
        // a constrained congestion window so real stalls surface past QUIC's buffer.
        let est_quic_ms = if pending_outbound_bytes > 0 && stats.path.cwnd > 0 && srtt_us > 0 {
            let num = (pending_outbound_bytes as u128).saturating_mul(u128::from(srtt_us));
            let den = u128::from(stats.path.cwnd).saturating_mul(1_000);
            (num / den).min(u128::from(u16::MAX)) as u16
        } else {
            0
        };
        let effective_age_ms = tx_queue_age_ms.max(est_quic_ms);
        self.maybe_build(
            srtt_us,
            cwnd_bytes,
            sent_packets,
            stats.path.lost_packets,
            stats.path.congestion_events,
            max_datagram_payload,
            effective_age_ms,
            extra_congested,
            force,
            now,
        )
    }
}

// ---------------------------------------------------------------------------
// Per-connection `ChannelMux` (demuxing datagrams + uni-streams by `channel_id`)
// ---------------------------------------------------------------------------

/// Event delivered from a `PeerConn`'s QUIC demux loops to a specific split channel's
/// `data_fd` pump task.
pub enum ChannelInboundEvent {
    /// Inbound RFC 9221 datagram payload (with `[channel_id: u16 LE]` already stripped).
    Datagram(Vec<u8>),
    /// Inbound `latest_wins` QUIC uni-stream (with `[channel_id: u16 LE]` already read & validated).
    UniStream {
        uni_id: u64,
        recv: quinn::RecvStream,
    },
}

/// Per-`PeerConn` channel demultiplexer.
///
/// Channel IDs are parity-partitioned (`is_server_side` -> even `2, 4, ...`;
/// client -> odd `1, 3, ...`) so symmetric bidirectional channel opens on a single
/// QUIC connection can never collide.
pub struct ChannelMux {
    is_server_side: bool,
    next_id: AtomicU16,
    channels: Mutex<HashMap<u16, mpsc::Sender<ChannelInboundEvent>>>,
    pending_opens: AtomicUsize,
    registered_notify: Notify,
}

impl ChannelMux {
    pub fn new(is_server_side: bool) -> Arc<Self> {
        let start = if is_server_side { 2 } else { 1 };
        Arc::new(Self {
            is_server_side,
            next_id: AtomicU16::new(start),
            channels: Mutex::new(HashMap::new()),
            pending_opens: AtomicUsize::new(0),
            registered_notify: Notify::new(),
        })
    }

    /// Allocates an unused `channel_id: u16` (`1..=65535`) matching this side's parity.
    pub fn allocate_channel_id(&self) -> Option<u16> {
        let map = self.channels.lock().unwrap_or_else(|e| e.into_inner());
        let want_even = self.is_server_side;
        for _ in 0..32_768 {
            let mut candidate = self.next_id.fetch_add(2, Ordering::Relaxed);
            if candidate == 0 || (candidate.is_multiple_of(2) != want_even) {
                candidate = if want_even { 2 } else { 1 };
                self.next_id
                    .store(candidate.wrapping_add(2), Ordering::Relaxed);
            }
            if candidate != 0 && !map.contains_key(&candidate) {
                return Some(candidate);
            }
        }
        None
    }

    /// Registers `channel_id` -> `tx` and wakes any inbound uni-stream waiting on a
    /// concurrent channel open handshake.
    pub fn register(&self, channel_id: u16, tx: mpsc::Sender<ChannelInboundEvent>) -> bool {
        if channel_id == 0 {
            return false;
        }
        let mut map = self.channels.lock().unwrap_or_else(|e| e.into_inner());
        if map.contains_key(&channel_id) {
            return false;
        }
        map.insert(channel_id, tx);
        drop(map);
        self.registered_notify.notify_waiters();
        true
    }

    /// Removes `channel_id` when its control bi-stream ends (`J1`).
    pub fn unregister(&self, channel_id: u16) {
        self.channels
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&channel_id);
        self.registered_notify.notify_waiters();
    }

    /// Marks an outbound channel open in progress so an early inbound uni-stream
    /// arriving concurrently with the bi-stream open reply waits deterministically
    /// without sleeping or dropping.
    pub fn begin_pending_open(self: &Arc<Self>) -> PendingChannelOpenGuard {
        self.pending_opens.fetch_add(1, Ordering::AcqRel);
        PendingChannelOpenGuard {
            mux: Arc::clone(self),
        }
    }

    /// Routes an inbound QUIC datagram (must carry `[channel_id: u16 LE][payload]`).
    pub fn route_datagram(&self, raw: &[u8]) {
        if raw.len() < 2 {
            return;
        }
        let channel_id = u16::from_le_bytes([raw[0], raw[1]]);
        let payload = raw[2..].to_vec();
        let tx = {
            self.channels
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .get(&channel_id)
                .cloned()
        };
        if let Some(tx) = tx {
            // Non-blocking try_send so a slow channel never stalls PeerConn's datagram loop.
            let _ = tx.try_send(ChannelInboundEvent::Datagram(payload));
        }
    }

    /// Reads the 2-byte `[channel_id: u16 LE]` prefix from an inbound QUIC uni-stream,
    /// validates the channel exists on this verified mTLS connection, and delivers it
    /// to that channel's `data_fd` pump task.
    pub async fn route_uni_stream(
        &self,
        mut recv: quinn::RecvStream,
        mut shutdown_rx: watch::Receiver<bool>,
    ) {
        let mut hdr = [0u8; 2];
        let mut off = 0usize;
        while off < 2 {
            let res = tokio::select! {
                biased;
                _ = shutdown_rx.changed() => {
                    let _ = recv.stop(VarInt::from_u32(ERR_UNKNOWN_CHANNEL));
                    return;
                }
                r = recv.read(&mut hdr[off..]) => r,
            };
            match res {
                Ok(Some(n)) => off += n,
                Ok(None) | Err(_) => return,
            }
        }
        let channel_id = u16::from_le_bytes(hdr);
        let uni_id = recv.id().index();

        let tx = loop {
            let notified = self.registered_notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();

            if let Some(tx) = self
                .channels
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .get(&channel_id)
                .cloned()
            {
                break Some(tx);
            }
            if self.pending_opens.load(Ordering::Acquire) == 0 || *shutdown_rx.borrow() {
                break None;
            }
            tokio::select! {
                biased;
                _ = shutdown_rx.changed() => break None,
                _ = notified => {}
            }
        };

        let Some(tx) = tx else {
            let _ = recv.stop(VarInt::from_u32(ERR_UNKNOWN_CHANNEL));
            return;
        };

        if tx
            .send(ChannelInboundEvent::UniStream { uni_id, recv })
            .await
            .is_err()
        {
            // Channel closed while delivering; `recv` is dropped cleanly.
        }
    }
}

/// RAII guard decrementing `ChannelMux::pending_opens` and notifying waiters on drop.
pub struct PendingChannelOpenGuard {
    mux: Arc<ChannelMux>,
}

impl Drop for PendingChannelOpenGuard {
    fn drop(&mut self) {
        self.mux.pending_opens.fetch_sub(1, Ordering::AcqRel);
        self.mux.registered_notify.notify_waiters();
    }
}

// ---------------------------------------------------------------------------
// Split-channel `data_fd` async pump (`0x01..0x05`, `I8`, `I9`, `I10`, `M5`)
// ---------------------------------------------------------------------------

/// Configuration for [`run_split_channel_data_fd_pump`].
pub struct SplitChannelPumpParams {
    pub channel_id: u16,
    pub capability: String,
    pub max_bandwidth_bps: Option<u64>,
    pub max_msg_bytes: Option<u32>,
}

struct ActiveOutboundUni {
    send: ExplicitSendStream,
    buf: Vec<u8>,
    off: usize,
    enqueued_at: Instant,
}

impl ActiveOutboundUni {
    fn new(send: quinn::SendStream, initial_wire: Vec<u8>, now: Instant) -> Self {
        Self {
            send: ExplicitSendStream::new(send),
            buf: initial_wire,
            off: 0,
            enqueued_at: now,
        }
    }

    fn has_bytes(&self) -> bool {
        self.off < self.buf.len()
    }

    fn pending_len(&self) -> usize {
        self.buf.len().saturating_sub(self.off)
    }

    fn append_chunk(&mut self, payload: &[u8], now: Instant) {
        if self.off >= self.buf.len() {
            self.buf.clear();
            self.off = 0;
            self.enqueued_at = now;
        } else if self.off > 64 * 1024 {
            self.buf.drain(..self.off);
            self.off = 0;
        }
        self.buf
            .extend_from_slice(&(payload.len() as u32).to_le_bytes());
        self.buf.extend_from_slice(payload);
    }
}

struct ActiveInboundUni {
    recv: quinn::RecvStream,
    first_chunk_emitted: bool,
    len_buf: [u8; 4],
    len_off: usize,
    payload: Vec<u8>,
    payload_off: usize,
    reading_payload: bool,
}

enum InboundUniReadEvent {
    Chunk(Vec<u8>),
    Eof,
    Reset(u32),
    ConnectionLost,
    ProtocolError,
}

impl ActiveInboundUni {
    fn new(recv: quinn::RecvStream) -> Self {
        Self {
            recv,
            first_chunk_emitted: false,
            len_buf: [0u8; 4],
            len_off: 0,
            payload: Vec::new(),
            payload_off: 0,
            reading_payload: false,
        }
    }

    /// Reads one length-prefixed chunk `[len: u32 LE][payload]` from the QUIC
    /// uni-stream. 100% cancel-safe across `tokio::select!` because progress is
    /// stored in `self` fields across polls.
    async fn read_next_chunk(&mut self, max_msg_bytes: usize) -> InboundUniReadEvent {
        if !self.reading_payload {
            while self.len_off < 4 {
                match self.recv.read(&mut self.len_buf[self.len_off..]).await {
                    Ok(Some(n)) => self.len_off += n,
                    Ok(None) => {
                        return if self.len_off == 0 {
                            InboundUniReadEvent::Eof
                        } else {
                            InboundUniReadEvent::ProtocolError
                        };
                    }
                    Err(ReadError::Reset(code)) => {
                        return InboundUniReadEvent::Reset(
                            code.into_inner().min(u64::from(u32::MAX)) as u32,
                        );
                    }
                    Err(ReadError::ConnectionLost(_)) => {
                        return InboundUniReadEvent::ConnectionLost;
                    }
                    Err(_) => return InboundUniReadEvent::ProtocolError,
                }
            }
            let len = u32::from_le_bytes(self.len_buf) as usize;
            if len > max_msg_bytes {
                let _ = self.recv.stop(VarInt::from_u32(ERR_BRIDGE_ERROR));
                return InboundUniReadEvent::ProtocolError;
            }
            self.payload = vec![0u8; len];
            self.payload_off = 0;
            self.reading_payload = true;
        }

        while self.payload_off < self.payload.len() {
            match self.recv.read(&mut self.payload[self.payload_off..]).await {
                Ok(Some(n)) => self.payload_off += n,
                Ok(None) => return InboundUniReadEvent::ProtocolError,
                Err(ReadError::Reset(code)) => {
                    return InboundUniReadEvent::Reset(
                        code.into_inner().min(u64::from(u32::MAX)) as u32
                    );
                }
                Err(ReadError::ConnectionLost(_)) => {
                    return InboundUniReadEvent::ConnectionLost;
                }
                Err(_) => return InboundUniReadEvent::ProtocolError,
            }
        }

        let out = std::mem::take(&mut self.payload);
        self.len_off = 0;
        self.payload_off = 0;
        self.reading_payload = false;
        InboundUniReadEvent::Chunk(out)
    }
}

/// Runs the bidirectional `data_fd` binary frame pump for a split data channel
/// (`0x01 DATAGRAM`, `0x02 STREAM_NEW`, `0x03 STREAM_APPEND`, `0x04 STREAM_RESET`,
/// `0x05 PATH_TELEMETRY`) until cancelled by the paired control bi-stream ending,
/// `data_fd` closing, or QUIC connection loss.
pub async fn run_split_channel_data_fd_pump(
    params: SplitChannelPumpParams,
    data_fd: UnixStream,
    conn: quinn::Connection,
    mut inbound_rx: mpsc::Receiver<ChannelInboundEvent>,
    mut ch_cancel_rx: watch::Receiver<bool>,
    mut ep_shutdown_rx: watch::Receiver<bool>,
) {
    let _ = rmux_ipc::configure_nosigpipe_fd(data_fd.as_raw_fd());
    let channel_id = params.channel_id;
    let uni_priority = priority_for_uni_stream(&params.capability);
    let max_msg_bytes = params
        .max_msg_bytes
        .map(|v| (v as usize).min(MAX_DATA_FRAME_PAYLOAD))
        .unwrap_or(MAX_DATA_FRAME_PAYLOAD);

    let effective_bps = effective_datagram_max_bps(&params.capability, params.max_bandwidth_bps);
    let mut rate_limiter = TokenBucket::new(effective_bps);
    let dgram_policy = datagram_policy_for_capability(&params.capability);
    let emit_telemetry = telemetry_enabled_for_policy(dgram_policy);

    let mut outbox = DataFrameOutbox::with_datagram_policy(dgram_policy);
    let mut reader = DataFrameReaderState::new();
    let mut telemetry = TelemetryTracker::new();
    let mut dgram_queue = OutboundDatagramQueue::for_policy(dgram_policy);

    struct PendingOutboundUni {
        wire: Vec<u8>,
        enqueued_at: Instant,
        prev_age: u16,
    }
    type OpenUniFuture = std::pin::Pin<
        Box<
            dyn std::future::Future<Output = Result<quinn::SendStream, quinn::ConnectionError>>
                + Send,
        >,
    >;
    let mut outbound_uni: Option<ActiveOutboundUni> = None;
    let mut pending_outbound_uni: Option<PendingOutboundUni> = None;
    let mut open_uni_fut: Option<OpenUniFuture> = None;
    let mut active_inbound_uni: Option<ActiveInboundUni> = None;
    let mut highest_inbound_uni_id: Option<u64> = None;
    let mut last_tx_queue_age_ms: u16 = 0;

    let maybe_emit_telemetry = |conn: &quinn::Connection,
                                telemetry: &mut TelemetryTracker,
                                outbox: &mut DataFrameOutbox,
                                tx_age_ms: u16,
                                pending_bytes: usize,
                                extra_congested: bool,
                                force: bool| {
        if !emit_telemetry {
            return;
        }
        if let Some(t) = telemetry.sample_conn(
            conn,
            tx_age_ms,
            pending_bytes,
            extra_congested,
            force,
            Instant::now(),
        ) {
            let _ = outbox.push(&DataFrame::PathTelemetry(t));
        }
    };

    loop {
        if *ch_cancel_rx.borrow() || *ep_shutdown_rx.borrow() {
            break;
        }

        let loop_now = Instant::now();
        outbox.expire_stale_datagrams(loop_now);
        dgram_queue.expire_stale(loop_now);

        // Flush any queued bytes to `data_fd` non-blockingly before parking.
        if outbox.has_pending() {
            match outbox.flush_tokio_unix(&data_fd) {
                Ok(_) => {}
                Err(_) => break,
            }
        }

        let want_data_write = outbox.has_pending();
        let want_inbound_recv = !outbox.is_datagram_queue_full();
        let want_data_read = outbound_uni
            .as_ref()
            .is_none_or(|u| u.pending_len() < MAX_OUTBOUND_UNI_BUF_BYTES)
            && pending_outbound_uni
                .as_ref()
                .is_none_or(|p| p.wire.len() < MAX_OUTBOUND_UNI_BUF_BYTES);
        let want_uni_write = outbound_uni
            .as_ref()
            .is_some_and(ActiveOutboundUni::has_bytes);
        let want_open_uni = open_uni_fut.is_some();
        let outbound_stopped_fut = outbound_uni.as_ref().map(|u| u.send.stopped());
        let want_uni_stopped = outbound_stopped_fut.is_some();
        let want_dgram_wait = !dgram_queue.is_empty();
        let want_inbound_uni_read = active_inbound_uni
            .as_ref()
            .is_some_and(|u| !u.first_chunk_emitted || outbox.pending_data_is_empty());

        tokio::select! {
            biased;

            _ = ch_cancel_rx.changed() => break,
            _ = ep_shutdown_rx.changed() => break,

            // 1. Drain `I10` 1+1 outbox whenever `data_fd` becomes writable.
            res = data_fd.writable(), if want_data_write => {
                if res.is_err() || outbox.flush_tokio_unix(&data_fd).is_err() {
                    break;
                }
            }

            // 1b. Drive pending `conn.open_uni()` concurrently so exhausted peer
            //     `max_concurrent_uni_streams` can NEVER freeze inbound pumping or
            //     deadlock cancellation when `ctrl_fd` closes.
            open_res = async {
                match open_uni_fut.as_mut() {
                    Some(fut) => fut.await,
                    None => std::future::pending().await,
                }
            }, if want_open_uni => {
                open_uni_fut = None;
                match open_res {
                    Ok(mut send) => {
                        if let Some(pending) = pending_outbound_uni.take() {
                            let _ = send.set_priority(uni_priority);
                            let pending_len = pending.wire.len();
                            outbound_uni = Some(ActiveOutboundUni::new(
                                send,
                                pending.wire,
                                pending.enqueued_at,
                            ));
                            if pending.prev_age > 0 {
                                last_tx_queue_age_ms = pending.prev_age;
                            }
                            maybe_emit_telemetry(
                                &conn,
                                &mut telemetry,
                                &mut outbox,
                                last_tx_queue_age_ms,
                                pending_len,
                                false,
                                false,
                            );
                        } else {
                            let _ = send.reset(VarInt::from_u32(ERR_SUPERSEDED));
                        }
                    }
                    Err(_) => break,
                }
            }

            // 2. Receive demuxed inbound datagrams and newly opened uni-streams.
            //    Guarded by `want_inbound_recv` (`!outbox.is_datagram_queue_full()`) so
            //    `BoundedFifo` RT channels apply backpressure instead of blindly draining
            //    `mpsc(64)` into a full outbox when `data_fd` is `WouldBlock`. Always true
            //    for `LatestWins` so state snapshots and `UniStream` opens never stall.
            ev = inbound_rx.recv(), if want_inbound_recv => {
                let Some(ev) = ev else {
                    break;
                };
                match ev {
                    ChannelInboundEvent::Datagram(payload) => {
                        if payload.len() <= max_msg_bytes {
                            let _ = outbox.push(&DataFrame::Datagram(payload));
                            let pending_bytes = outbound_uni
                                .as_ref()
                                .map_or(0, ActiveOutboundUni::pending_len);
                            maybe_emit_telemetry(
                                &conn,
                                &mut telemetry,
                                &mut outbox,
                                last_tx_queue_age_ms,
                                pending_bytes,
                                false,
                                false,
                            );
                        }
                    }
                    ChannelInboundEvent::UniStream { uni_id, mut recv } => {
                        if highest_inbound_uni_id.is_some_and(|hi| uni_id <= hi) {
                            let _ = recv.stop(VarInt::from_u32(ERR_SUPERSEDED));
                            continue;
                        }
                        if let Some(mut old) = active_inbound_uni.take() {
                            let _ = old.recv.stop(VarInt::from_u32(ERR_SUPERSEDED));
                            let _ = outbox.push(&DataFrame::StreamReset {
                                direction: ResetDirection::Inbound,
                                error_code: ERR_SUPERSEDED,
                            });
                        }
                        highest_inbound_uni_id = Some(uni_id);
                        active_inbound_uni = Some(ActiveInboundUni::new(recv));
                    }
                }
            }

            // 3. Read framed chunks from the active inbound `latest_wins` uni-stream.
            uni_ev = async {
                match active_inbound_uni.as_mut() {
                    Some(u) => u.read_next_chunk(max_msg_bytes).await,
                    None => std::future::pending().await,
                }
            }, if want_inbound_uni_read => {
                match uni_ev {
                    InboundUniReadEvent::Chunk(chunk) => {
                        if let Some(u) = active_inbound_uni.as_mut() {
                            let frame = if !u.first_chunk_emitted {
                                u.first_chunk_emitted = true;
                                DataFrame::StreamNew(chunk)
                            } else {
                                DataFrame::StreamAppend(chunk)
                            };
                            let _ = outbox.push(&frame);
                            let pending_bytes = outbound_uni
                                .as_ref()
                                .map_or(0, ActiveOutboundUni::pending_len);
                            maybe_emit_telemetry(
                                &conn,
                                &mut telemetry,
                                &mut outbox,
                                last_tx_queue_age_ms,
                                pending_bytes,
                                false,
                                false,
                            );
                        }
                    }
                    InboundUniReadEvent::Eof => {
                        active_inbound_uni = None;
                        let _ = outbox.push(&DataFrame::StreamReset {
                            direction: ResetDirection::Inbound,
                            error_code: ERR_BRIDGE_ERROR,
                        });
                    }
                    InboundUniReadEvent::Reset(err_code) => {
                        active_inbound_uni = None;
                        let _ = outbox.push(&DataFrame::StreamReset {
                            direction: ResetDirection::Inbound,
                            error_code: err_code,
                        });
                    }
                    InboundUniReadEvent::ConnectionLost => break,
                    InboundUniReadEvent::ProtocolError => {
                        active_inbound_uni = None;
                        let _ = outbox.push(&DataFrame::StreamReset {
                            direction: ResetDirection::Inbound,
                            error_code: ERR_BRIDGE_ERROR,
                        });
                    }
                }
            }

            // 4. Write pending bytes on active outbound `latest_wins` uni-stream.
            res = async {
                match outbound_uni.as_mut() {
                    Some(u) => u.send.write(&u.buf[u.off..]).await,
                    None => std::future::pending().await,
                }
            }, if want_uni_write => {
                match res {
                    Ok(n) => {
                        let (age, remaining) = if let Some(u) = outbound_uni.as_mut() {
                            u.off += n;
                            let age = Instant::now()
                                .saturating_duration_since(u.enqueued_at)
                                .as_millis()
                                .min(u128::from(u16::MAX)) as u16;
                            if !u.has_bytes() {
                                u.buf.clear();
                                u.off = 0;
                            }
                            (age, u.pending_len())
                        } else {
                            (0, 0)
                        };
                        last_tx_queue_age_ms = age;
                        maybe_emit_telemetry(
                            &conn,
                            &mut telemetry,
                            &mut outbox,
                            age,
                            remaining,
                            false,
                            false,
                        );
                    }
                    Err(WriteError::Stopped(code)) => {
                        let err_code = code.into_inner().min(u64::from(u32::MAX)) as u32;
                        if let Some(mut u) = outbound_uni.take() {
                            u.send.reset(err_code);
                        }
                        let _ = outbox.push(&DataFrame::StreamReset {
                            direction: ResetDirection::Outbound,
                            error_code: err_code,
                        });
                    }
                    Err(WriteError::ConnectionLost(_)) => break,
                    Err(_) => {
                        if let Some(mut u) = outbound_uni.take() {
                            u.send.reset(ERR_BRIDGE_ERROR);
                        }
                    }
                }
            }

            // 5. Watch for peer `STOP_SENDING` on the active outbound uni-stream even while idle.
            stopped_res = async {
                match outbound_stopped_fut {
                    Some(fut) => fut.await,
                    None => std::future::pending().await,
                }
            }, if want_uni_stopped => {
                match stopped_res {
                    Ok(Some(code)) => {
                        let err_code = code.into_inner().min(u64::from(u32::MAX)) as u32;
                        if let Some(mut u) = outbound_uni.take() {
                            u.send.reset(err_code);
                        }
                        let _ = outbox.push(&DataFrame::StreamReset {
                            direction: ResetDirection::Outbound,
                            error_code: err_code,
                        });
                    }
                    Ok(None) => {
                        outbound_uni = None;
                    }
                    Err(_) => break,
                }
            }

            // 6. Event-driven `I9` drain of queued outbound datagram when QUIC buffer frees space.
            dg_res = async {
                if let Some(wire) = dgram_queue.front() {
                    conn.send_datagram_wait(wire.to_vec().into()).await
                } else {
                    std::future::pending().await
                }
            }, if want_dgram_wait => {
                let Some((_, enqueued_at)) = dgram_queue.pop_front() else {
                    continue;
                };
                let age = Instant::now()
                    .saturating_duration_since(enqueued_at)
                    .as_millis()
                    .min(u128::from(u16::MAX)) as u16;
                last_tx_queue_age_ms = age;
                let pending_bytes = outbound_uni
                    .as_ref()
                    .map_or(0, ActiveOutboundUni::pending_len);
                match dg_res {
                    Ok(()) => {
                        maybe_emit_telemetry(
                            &conn,
                            &mut telemetry,
                            &mut outbox,
                            age,
                            pending_bytes,
                            false,
                            false,
                        );
                    }
                    Err(quinn::SendDatagramError::ConnectionLost(_)) => break,
                    Err(quinn::SendDatagramError::TooLarge) => {
                        maybe_emit_telemetry(
                            &conn,
                            &mut telemetry,
                            &mut outbox,
                            age,
                            pending_bytes,
                            false,
                            true,
                        );
                    }
                    Err(_) => {}
                }
            }

            // 7. Read `app -> busd` frames from `data_fd`.
            res = data_fd.readable(), if want_data_read => {
                if res.is_err() {
                    break;
                }
                let mut closed = false;
                for _ in 0..MAX_READ_FRAMES_PER_WAKE {
                    if outbound_uni
                        .as_ref()
                        .is_some_and(|u| u.pending_len() >= MAX_OUTBOUND_UNI_BUF_BYTES)
                        || pending_outbound_uni
                            .as_ref()
                            .is_some_and(|p| p.wire.len() >= MAX_OUTBOUND_UNI_BUF_BYTES)
                    {
                        break;
                    }
                    match reader.try_read_frame(&data_fd) {
                        Ok(DataFrameReadStep::WouldBlock) => break,
                        Ok(DataFrameReadStep::Eof) => {
                            closed = true;
                            break;
                        }
                        Err(_) => {
                            closed = true;
                            break;
                        }
                        Ok(DataFrameReadStep::Frame(frame)) => {
                            let now = Instant::now();
                            match frame {
                                DataFrame::Datagram(payload) => {
                                    let max_dgram = usable_datagram_payload(&conn) as usize;
                                    let pending_bytes = outbound_uni
                                        .as_ref()
                                        .map_or(0, ActiveOutboundUni::pending_len);
                                    if payload.len() > max_dgram || payload.len() > max_msg_bytes {
                                        // Oversized for current MTU: drop & notify app immediately.
                                        maybe_emit_telemetry(
                                            &conn,
                                            &mut telemetry,
                                            &mut outbox,
                                            last_tx_queue_age_ms,
                                            pending_bytes,
                                            false,
                                            true,
                                        );
                                        continue;
                                    }
                                    let mut wire = Vec::with_capacity(2 + payload.len());
                                    wire.extend_from_slice(&channel_id.to_le_bytes());
                                    wire.extend_from_slice(&payload);

                                    // `I8` Guard: mandatory per-channel `max_bandwidth_bps` BEFORE QUIC send!
                                    if !rate_limiter.try_consume_at(wire.len(), now) {
                                        maybe_emit_telemetry(
                                            &conn,
                                            &mut telemetry,
                                            &mut outbox,
                                            last_tx_queue_age_ms,
                                            pending_bytes,
                                            true,
                                            false,
                                        );
                                        continue;
                                    }

                                    // Sequential RT (`BoundedFifo`) channels send directly through
                                    // QUIC's compact drop-oldest `8 KiB` datagram buffer: never
                                    // drop-tail newest audio, never detour through `send_datagram_wait`,
                                    // and avoid an extra `datagram_send_buffer_space()` mutex lock/pkt.
                                    if matches!(dgram_policy, DatagramQueuePolicy::BoundedFifo { .. })
                                    {
                                        if let Err(quinn::SendDatagramError::ConnectionLost(_)) =
                                            conn.send_datagram(wire.into())
                                        {
                                            closed = true;
                                            break;
                                        }
                                        continue;
                                    }

                                    // `I9` Guard (`LatestWins` channels): pace against
                                    // `datagram_send_buffer_space()` with a bounded drop-oldest
                                    // userspace queue, only signaling congestion when an actual
                                    // eviction occurs.
                                    dgram_queue.expire_stale(now);
                                    let space = conn.datagram_send_buffer_space();
                                    if dgram_queue.is_empty() && wire.len() <= space {
                                        match conn.send_datagram(wire.into()) {
                                            Ok(()) => {
                                                last_tx_queue_age_ms = 0;
                                                maybe_emit_telemetry(
                                                    &conn,
                                                    &mut telemetry,
                                                    &mut outbox,
                                                    0,
                                                    pending_bytes,
                                                    false,
                                                    false,
                                                );
                                            }
                                            Err(quinn::SendDatagramError::ConnectionLost(_)) => {
                                                closed = true;
                                                break;
                                            }
                                            Err(quinn::SendDatagramError::TooLarge) => {
                                                maybe_emit_telemetry(
                                                    &conn,
                                                    &mut telemetry,
                                                    &mut outbox,
                                                    0,
                                                    pending_bytes,
                                                    false,
                                                    true,
                                                );
                                            }
                                            Err(_) => {}
                                        }
                                    } else {
                                        let evicted = dgram_queue.push_at(wire, now);
                                        let oldest_age = dgram_queue.oldest_age_ms(now);
                                        last_tx_queue_age_ms = oldest_age;
                                        maybe_emit_telemetry(
                                            &conn,
                                            &mut telemetry,
                                            &mut outbox,
                                            oldest_age,
                                            pending_bytes,
                                            evicted,
                                            false,
                                        );
                                    }
                                }
                                DataFrame::StreamNew(payload) => {
                                    // Immediately reset any prior in-flight uni-stream with `ERR_SUPERSEDED`!
                                    let prev_age = if let Some(mut old) = outbound_uni.take() {
                                        let age = if old.has_bytes() {
                                            now.saturating_duration_since(old.enqueued_at)
                                                .as_millis()
                                                .min(u128::from(u16::MAX)) as u16
                                        } else {
                                            0
                                        };
                                        old.send.reset(ERR_SUPERSEDED);
                                        age
                                    } else {
                                        0
                                    };
                                    if payload.len() > max_msg_bytes {
                                        // Oversized `StreamNew` (`M5`): never leave the prior uni-stream
                                        // active (which would misroute subsequent `StreamAppend` frames).
                                        pending_outbound_uni = None;
                                        open_uni_fut = None;
                                        let _ = outbox.push(&DataFrame::StreamReset {
                                            direction: ResetDirection::Outbound,
                                            error_code: ERR_BRIDGE_ERROR,
                                        });
                                        continue;
                                    }
                                    let mut wire = Vec::with_capacity(6 + payload.len());
                                    wire.extend_from_slice(&channel_id.to_le_bytes());
                                    wire.extend_from_slice(&(payload.len() as u32).to_le_bytes());
                                    wire.extend_from_slice(&payload);
                                    pending_outbound_uni = Some(PendingOutboundUni {
                                        wire,
                                        enqueued_at: now,
                                        prev_age,
                                    });
                                    if open_uni_fut.is_none() {
                                        let c = conn.clone();
                                        open_uni_fut =
                                            Some(Box::pin(async move { c.open_uni().await }));
                                    }
                                }
                                DataFrame::StreamAppend(payload) => {
                                    if payload.len() > max_msg_bytes {
                                        continue;
                                    }
                                    if let Some(u) = outbound_uni.as_mut() {
                                        u.append_chunk(&payload, now);
                                        let age = now
                                            .saturating_duration_since(u.enqueued_at)
                                            .as_millis()
                                            .min(u128::from(u16::MAX)) as u16;
                                        let pending_bytes = u.pending_len();
                                        last_tx_queue_age_ms = age;
                                        maybe_emit_telemetry(
                                            &conn,
                                            &mut telemetry,
                                            &mut outbox,
                                            age,
                                            pending_bytes,
                                            false,
                                            false,
                                        );
                                    } else if let Some(p) = pending_outbound_uni.as_mut() {
                                        p.wire
                                            .extend_from_slice(&(payload.len() as u32).to_le_bytes());
                                        p.wire.extend_from_slice(&payload);
                                    }
                                }
                                DataFrame::StreamReset {
                                    direction,
                                    error_code,
                                } => {
                                    let (cancel_in, cancel_out) = match direction {
                                        ResetDirection::Both => (true, true),
                                        ResetDirection::Inbound => (true, false),
                                        ResetDirection::Outbound => (false, true),
                                    };
                                    if cancel_in && let Some(mut inbound) = active_inbound_uni.take() {
                                        let _ = inbound.recv.stop(VarInt::from_u32(error_code));
                                    }
                                    if cancel_out {
                                        if let Some(mut outbound) = outbound_uni.take() {
                                            outbound.send.reset(error_code);
                                        }
                                        if pending_outbound_uni.take().is_some() {
                                            open_uni_fut = None;
                                        }
                                    }
                                }
                                DataFrame::PathTelemetry(_) => {}
                            }
                        }
                    }
                }
                if closed {
                    break;
                }
            }
        }
    }

    if let Some(mut u) = outbound_uni.take() {
        u.send.reset(ERR_SUPERSEDED);
    }
    if let Some(mut u) = active_inbound_uni.take() {
        let _ = u.recv.stop(VarInt::from_u32(ERR_SUPERSEDED));
    }
}

// ---------------------------------------------------------------------------
// Ephemeral FD-bound `ListenerRegistry` (ZERO `ttl_s` timers! `J9`)
// ---------------------------------------------------------------------------

/// Registration parameters sent in `{"op":"listen",...}\n` on `<bus_dir>/data.sock`.
#[derive(Debug, Clone)]
pub struct ListenerSpec {
    pub capability: String,
    pub modes: Vec<DataChannelMode>,
    pub paired_control: Option<bool>,
    pub max_channels: usize,
    /// Optional host allowlist; `None` allows ALL trusted fleet peers (`§7.1` decision 5).
    pub allow_hosts: Option<Vec<String>>,
    pub meta: Option<serde_json::Value>,
    /// The listener acks each delivery it has read; see [`agent_dp_wire::DataSockReq`].
    pub ack_fds: bool,
}

// `ListenerAcceptNotice` lives canonically in `agent_dp_wire` and is re-exported above.

struct ListenerDelivery {
    json_line: Vec<u8>,
    fds: Vec<std::os::unix::net::UnixStream>,
    done: oneshot::Sender<Result<(), String>>,
}

/// One active ephemeral FD-bound listener entry.
pub struct RegisteredListener {
    id: u64,
    pub spec: ListenerSpec,
    active_channels: AtomicUsize,
    sock: Arc<UnixStream>,
    closed: std::sync::atomic::AtomicBool,
    deliver_tx: mpsc::Sender<ListenerDelivery>,
}

impl RegisteredListener {
    /// Instantaneous non-blocking check whether the listener process has closed its FD.
    pub fn is_fd_closed(&self) -> bool {
        if self.closed.load(Ordering::Acquire) || self.deliver_tx.is_closed() {
            return true;
        }
        is_unix_peer_closed_nonblocking(self.sock.as_raw_fd())
    }

    /// Validates fleet-wide trust / optional `allow_hosts`, mode, `paired_control`,
    /// and per-listener `max_channels` cap.
    pub fn check_open(
        &self,
        verified_caller: &str,
        req: &DpChannelOpenReq,
    ) -> Result<(), (&'static str, String)> {
        if let Some(ref allowed) = self.spec.allow_hosts
            && !allowed
                .iter()
                .any(|h| h.eq_ignore_ascii_case(verified_caller))
        {
            return Err((
                STREAM_ERR_REFUSED,
                format!(
                    "caller {verified_caller} is not in allow_hosts for capability {}",
                    self.spec.capability
                ),
            ));
        }
        if !self.spec.modes.contains(&req.mode) {
            return Err((
                STREAM_ERR_BAD_REQUEST,
                format!(
                    "capability {} does not accept mode {}",
                    self.spec.capability,
                    req.mode.as_str()
                ),
            ));
        }
        if let Some(want_split) = self.spec.paired_control
            && req.uses_split_fds() != want_split
        {
            return Err((
                STREAM_ERR_BAD_REQUEST,
                format!(
                    "capability {} requires paired_control={want_split}",
                    self.spec.capability
                ),
            ));
        }
        Ok(())
    }

    /// Reserves a per-listener channel slot (enforcing `spec.max_channels`).
    pub fn try_acquire_slot(self: &Arc<Self>) -> Result<ListenerSlotGuard, (&'static str, String)> {
        let mut cur = self.active_channels.load(Ordering::Acquire);
        loop {
            if cur >= self.spec.max_channels {
                return Err((
                    STREAM_ERR_TOO_MANY,
                    format!(
                        "capability {} reached listener max_channels ({})",
                        self.spec.capability, self.spec.max_channels
                    ),
                ));
            }
            match self.active_channels.compare_exchange_weak(
                cur,
                cur + 1,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => {
                    return Ok(ListenerSlotGuard {
                        listener: Arc::clone(self),
                    });
                }
                Err(next) => cur = next,
            }
        }
    }

    /// Delivers `notice` + `fds` (`[stream]` or `[ctrl_fd, data_fd]`) via `SCM_RIGHTS`
    /// to the listener process, awaiting confirmation that `sendmsg` succeeded.
    pub async fn deliver(
        &self,
        notice: &ListenerAcceptNotice,
        fds: Vec<std::os::unix::net::UnixStream>,
    ) -> Result<(), String> {
        let mut json_line =
            serde_json::to_vec(notice).map_err(|e| format!("encoding accept notice: {e}"))?;
        json_line.push(b'\n');
        let (done_tx, done_rx) = oneshot::channel();
        self.deliver_tx
            .send(ListenerDelivery {
                json_line,
                fds,
                done: done_tx,
            })
            .await
            .map_err(|_| format!("listener for {} closed", self.spec.capability))?;
        done_rx
            .await
            .map_err(|_| format!("listener for {} disconnected", self.spec.capability))?
    }
}

/// RAII guard decrementing a listener's active channel count on channel teardown.
pub struct ListenerSlotGuard {
    listener: Arc<RegisteredListener>,
}

impl Drop for ListenerSlotGuard {
    fn drop(&mut self) {
        self.listener.active_channels.fetch_sub(1, Ordering::AcqRel);
    }
}

/// In-memory ephemeral FD-bound capability listener registry (`J9`: zero TTL timers).
pub struct ListenerRegistry {
    next_id: AtomicU64,
    entries: Mutex<HashMap<String, Arc<RegisteredListener>>>,
}

impl ListenerRegistry {
    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            next_id: AtomicU64::new(1),
            entries: Mutex::new(HashMap::new()),
        })
    }

    /// Registers a listener bound strictly to `listener_sock`'s lifetime.
    ///
    /// Writes `{"ok":true,"capability":"..."}\n` BEFORE returning so the caller
    /// has a strict happens-before guarantee once it reads the listen reply.
    pub async fn register(
        self: &Arc<Self>,
        spec: ListenerSpec,
        listener_sock: UnixStream,
        mut shutdown_rx: watch::Receiver<bool>,
    ) -> Result<(), (&'static str, String)> {
        let _ = rmux_ipc::configure_nosigpipe_fd(listener_sock.as_raw_fd());
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let (deliver_tx, mut deliver_rx) = mpsc::channel::<ListenerDelivery>(32);
        let sock_arc = Arc::new(listener_sock);

        let entry = Arc::new(RegisteredListener {
            id,
            spec: spec.clone(),
            active_channels: AtomicUsize::new(0),
            sock: Arc::clone(&sock_arc),
            closed: std::sync::atomic::AtomicBool::new(false),
            deliver_tx,
        });

        let duplicate_msg = {
            let mut map = self.entries.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(existing) = map.get(&spec.capability) {
                if existing.is_fd_closed() {
                    existing.closed.store(true, Ordering::Release);
                    map.remove(&spec.capability);
                    map.insert(spec.capability.clone(), Arc::clone(&entry));
                    None
                } else {
                    Some(format!(
                        "capability {} already has an active listener",
                        spec.capability
                    ))
                }
            } else {
                map.insert(spec.capability.clone(), Arc::clone(&entry));
                None
            }
        };
        if let Some(msg) = duplicate_msg {
            let reply = crate::dp::preamble::DpChannelOpenReply::err(STREAM_ERR_REFUSED, &msg);
            if let Ok(mut bytes) = serde_json::to_vec(&reply) {
                bytes.push(b'\n');
                let _ = send_with_fds_async(&sock_arc, &bytes, &[]).await;
            }
            return Err((STREAM_ERR_REFUSED, msg));
        }

        // Write listen OK line directly before spawning the FD watcher task.
        let mut ok_line = serde_json::to_vec(&serde_json::json!({
            "ok": true,
            "capability": spec.capability,
        }))
        .unwrap_or_else(|_| b"{\"ok\":true}".to_vec());
        ok_line.push(b'\n');

        if send_with_fds_async(&sock_arc, &ok_line, &[]).await.is_err() {
            entry.closed.store(true, Ordering::Release);
            self.remove_if_same(&spec.capability, id);
            return Err((
                STREAM_ERR_REFUSED,
                "listener disconnected before listen ack".to_string(),
            ));
        }

        let reg = Arc::clone(self);
        let cap = spec.capability.clone();
        tokio::spawn(async move {
            let mut scratch = [0u8; 64];
            // Our copies of sockets the listener hasn't acked yet, oldest first. While one is
            // here we can't see the listener hang up on it, so only an `ack_fds` listener's
            // sockets are kept.
            let mut in_transit = VecDeque::new();
            loop {
                if *shutdown_rx.borrow() {
                    break;
                }
                tokio::select! {
                    biased;
                    _ = shutdown_rx.changed() => break,
                    delivery = deliver_rx.recv() => {
                        let Some(delivery) = delivery else {
                            break;
                        };
                        let raw_fds: Vec<RawFd> = delivery.fds.iter().map(AsRawFd::as_raw_fd).collect();
                        let res = send_with_fds_async(&sock_arc, &delivery.json_line, &raw_fds)
                            .await
                            .map(|_| ())
                            .map_err(|e| format!("sending accepted channel to listener: {e}"));
                        let failed = res.is_err();
                        let _ = delivery.done.send(res);
                        if failed {
                            break;
                        }
                        if spec.ack_fds {
                            in_transit.push_back(delivery.fds);
                        }
                    }
                    rd = sock_arc.readable() => {
                        if rd.is_err() {
                            break;
                        }
                        // Take acks, drop stray bytes, or detect peer FD close (EOF / ECONNRESET).
                        match sock_arc.try_io(tokio::io::Interest::READABLE, || {
                            // SAFETY: valid open socket fd and scratch buffer.
                            let n = unsafe {
                                libc::recv(
                                    sock_arc.as_raw_fd(),
                                    scratch.as_mut_ptr().cast(),
                                    scratch.len(),
                                    libc::MSG_DONTWAIT,
                                )
                            };
                            if n < 0 {
                                Err(io::Error::last_os_error())
                            } else {
                                Ok(n as usize)
                            }
                        }) {
                            Ok(0) => break,
                            Ok(n) => {
                                let acks = scratch[..n].iter().filter(|&&b| b == b'\n').count();
                                in_transit.drain(..acks.min(in_transit.len()));
                            }
                            Err(e) if e.kind() == io::ErrorKind::WouldBlock => {}
                            Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
                            Err(_) => break,
                        }
                    }
                }
            }
            entry.closed.store(true, Ordering::Release);
            reg.remove_if_same(&cap, id);
            drop(sock_arc);
        });

        Ok(())
    }

    /// Looks up a currently live listener for `capability`. If the registered
    /// listener's Unix FD has already been closed by its owning process, evicts
    /// it synchronously and returns `None` (zero race, zero timers!).
    pub fn lookup_live(&self, capability: &str) -> Option<Arc<RegisteredListener>> {
        let mut map = self.entries.lock().unwrap_or_else(|e| e.into_inner());
        let entry = map.get(capability)?.clone();
        if entry.is_fd_closed() {
            entry.closed.store(true, Ordering::Release);
            map.remove(capability);
            return None;
        }
        Some(entry)
    }

    fn remove_if_same(&self, capability: &str, id: u64) {
        let mut map = self.entries.lock().unwrap_or_else(|e| e.into_inner());
        if map.get(capability).is_some_and(|e| e.id == id) {
            map.remove(capability);
        }
    }

    /// Returns the number of currently registered active listeners.
    pub fn len(&self) -> usize {
        let mut map = self.entries.lock().unwrap_or_else(|e| e.into_inner());
        map.retain(|_, v| !v.is_fd_closed());
        map.len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

/// Non-blocking check whether the peer of a Unix stream socket has closed its FD.
fn is_unix_peer_closed_nonblocking(fd: RawFd) -> bool {
    let mut byte = [0u8; 1];
    // SAFETY: `MSG_PEEK | MSG_DONTWAIT` inspects readiness without consuming bytes.
    let n = unsafe {
        libc::recv(
            fd,
            byte.as_mut_ptr().cast(),
            1,
            libc::MSG_PEEK | libc::MSG_DONTWAIT,
        )
    };
    if n == 0 {
        return true;
    }
    if n < 0 {
        let err = io::Error::last_os_error();
        if matches!(
            err.kind(),
            io::ErrorKind::ConnectionReset | io::ErrorKind::BrokenPipe
        ) {
            return true;
        }
    }
    is_local_peer_write_closed_fd(fd)
}
