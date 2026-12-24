//! Generic, credit-windowed, bidirectional byte stream over the Zenoh bus.
//!
//! This module is 100% terminal-agnostic: it carries opaque bytes between a
//! local Unix stream socket on the caller host and an allowlisted service on
//! the target host, with verified-host ACL enforcement, strictly consecutive
//! per-direction sequence numbers, bounded credit-window flow control, and
//! event-driven liveliness teardown (zero timers).
//!
//! # Strict Open Ordering (B1 + B2)
//!
//! 1. **Readiness (B1):** [`StreamTarget`] declares `rmux/<target>/stream/open/*`
//!    and starts its liveliness watcher, flushes the local router, and **only
//!    then** declares `rmux/<target>/serves/stream`. [`LinkTracker`] reports a
//!    host `up` on `watch_links` only when both `alive` and `serves/stream` are
//!    present. Dialing a host that has `alive` without `serves/stream` fails
//!    immediately with [`StreamErrorCode::NotReady`].
//! 2. **Initial-frame ordering (B2):**
//!    - Caller declares its `s2c` subscriber (`rmux/<target>/s/<caller>/<id>/s2c`),
//!      its `c2s` publisher (with matching listener), and its per-stream
//!      liveliness token (`rmux/<caller>/stream/<id>`), flushes its router, and
//!      **only then** sends the `rmux/<target>/stream/open/<caller>` query.
//!    - Target validates the caller and service, reserves its per-host (64) and
//!      per-caller (16) cap slot, declares its `c2s` subscriber
//!      (`rmux/<target>/s/<caller>/<id>/c2s`), connects the local service socket,
//!      declares its `s2c` publisher (with matching listener), flushes its
//!      router, confirms `s2c` subscriber matching status (immediate when already
//!      propagated; waits event-driven on 2-hop overtaking), spawns its pump, and
//!      **only then** replies `ok`.
//!    - Caller confirms `c2s` subscriber matching status (immediate when already
//!      propagated; waits event-driven on 2-hop overtaking) before reporting `ok`
//!      to the local client or publishing `DATA`.
//!
//! # Priority & Congestion Control
//!
//! Stream `DATA`, `WIN`, `FIN`, and `RST` frames are all published on
//! [`STREAM_PRIORITY`] (`zenoh::qos::Priority::DataLow`, strictly below Zenoh's
//! default `Priority::Data` used by `alive`, RPC, and pub/sub control traffic)
//! with `CongestionControl::Block`. Putting all stream frames on the same
//! priority preserves per-stream ordering (`FIN` never overtakes `DATA`), while
//! `Priority::DataLow` orders egress queues behind control traffic. Note that
//! on a severely congested link where a router's transport blocks forwarding,
//! other traffic sharing that link can still be delayed up to Zenoh's
//! `wait_before_close` (5 s default).
//!
//! Zenoh's `Publisher::put` executes synchronously when polled, so an abort
//! cannot interrupt a single in-flight `put()` once it is blocked on a full
//! transport queue; `stop()` aborts all active pumps concurrently. Because a
//! pump whose in-flight `put()` drains just before congestion may attempt one
//! epilogue `RST` `put()` (skipped when the prior `put()` already failed),
//! shutdown wait is bounded at worst by 2x `wait_before_close` (5 s default
//! per period). In Zenoh 1.10.2, a `CongestionControl::Block` `put()` that
//! times out closes the entire transport to that peer, dropping every stream,
//! RPC, and liveliness token on that link.
//!
//! # Full Close vs Half-Close
//!
//! A caller's full close (`close()` / `SIGKILL`) is **abortive**: unread or
//! in-flight bytes from the caller may not be delivered (`RST` + stream token
//! undeclare). A client that needs guaranteed delivery of its final bytes must
//! half-close (`shutdown(SHUT_WR)`) first and read until EOF.
//!
//! *Known limit:* once the pump has shut the local viewer's write side
//! (`shutdown(SHUT_WR)` after receiving remote `FIN`), a subsequent full close
//! by the viewer while backpressured at zero credit is not detected until a
//! `WIN` arrives (only hangs if the remote service has also stopped reading).

mod channel;
mod dial;
mod io;
mod link_state;
mod pump;
mod target;
mod tracker;

#[cfg(test)]
mod tests_links;
#[cfg(test)]
mod tests_pump;

use std::collections::BTreeMap;
use std::os::unix::net::UnixStream;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use zenoh::qos::Priority;

use crate::contract::STREAM_CHUNK_MAX;

pub use agent_dp_wire::{LinkFeedEvent, StreamDialError, StreamErrorCode};
pub use dial::{OpenedStream, StreamDialer};
pub use link_state::{LinkSubscription, LinkTryRecv};
pub use target::{StreamTarget, StreamTargetConfig};
pub use tracker::{LinkTracker, PeerLinkUpHook};

/// Binary frame tag for payload chunks: `[0x01, seq: u64 BE, payload: 1..=STREAM_CHUNK_MAX]`.
pub const FRAME_TAG_DATA: u8 = 0x01;
/// Binary frame tag for cumulative credit ack: `[0x02, acked_total: u64 BE]`.
pub const FRAME_TAG_WIN: u8 = 0x02;
/// Binary frame tag for graceful directional EOF: `[0x03]`.
pub const FRAME_TAG_FIN: u8 = 0x03;
/// Binary frame tag for abortive fail-closed teardown: `[0x04]`.
pub const FRAME_TAG_RST: u8 = 0x04;

/// Zenoh priority for stream `DATA`, `WIN`, `FIN`, and `RST` frames: strictly
/// below Zenoh's default `Priority::Data` used by bus control traffic (`alive`,
/// RPC, pub/sub) so egress queues prioritize control traffic ahead of bulk floods.
pub const STREAM_PRIORITY: Priority = Priority::DataLow;

/// One binary frame carried on `rmux/<target>/s/<caller>/<id>/{c2s,s2c}`.
///
/// Each direction's key carries that sender's outbound `Data`, `Fin`, and `Rst`
/// frames plus cumulative `Win` frames acknowledging bytes drained from the
/// opposite direction.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StreamFrame {
    /// Opaque payload bytes with strictly consecutive `seq` (starting at 1).
    Data { seq: u64, payload: Vec<u8> },
    /// Cumulative bytes acknowledged as written locally (`>= 1`). Duplicates
    /// and older values are harmless; a lost `WIN` heals on the next one.
    Win { acked_total: u64 },
    /// Graceful directional EOF: sender will send no more `Data` frames.
    Fin,
    /// Abortive fail-closed teardown: peer closes immediately without draining.
    Rst,
}

/// Errors decoding or encoding a [`StreamFrame`] (any wire violation triggers
/// immediate fail-closed EOF on the stream).
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum FrameError {
    #[error("empty stream frame")]
    Empty,
    #[error("unknown stream frame tag 0x{0:02x}")]
    UnknownTag(u8),
    #[error("truncated DATA frame ({0} bytes)")]
    TruncatedData(usize),
    #[error("invalid DATA seq 0")]
    ZeroSeq,
    #[error("empty DATA payload")]
    EmptyData,
    #[error("DATA payload {0} exceeds max chunk size {STREAM_CHUNK_MAX}")]
    OversizeData(usize),
    #[error("invalid WIN frame length {0} (expected 9)")]
    InvalidWinLen(usize),
    #[error("invalid WIN acked_total {0} (must be >= 1)")]
    InvalidWinAck(u64),
    #[error("invalid FIN frame length {0} (expected 1)")]
    InvalidFinLen(usize),
    #[error("invalid RST frame length {0} (expected 1)")]
    InvalidRstLen(usize),
}

impl StreamFrame {
    /// Encodes a `DATA` frame without copying the payload twice.
    pub fn encode_data(seq: u64, payload: &[u8]) -> Result<Vec<u8>, FrameError> {
        if seq == 0 {
            return Err(FrameError::ZeroSeq);
        }
        if payload.is_empty() {
            return Err(FrameError::EmptyData);
        }
        if payload.len() > STREAM_CHUNK_MAX {
            return Err(FrameError::OversizeData(payload.len()));
        }
        let mut out = Vec::with_capacity(9 + payload.len());
        out.push(FRAME_TAG_DATA);
        out.extend_from_slice(&seq.to_be_bytes());
        out.extend_from_slice(payload);
        Ok(out)
    }

    /// Encodes a cumulative `WIN` frame (`[0x02, acked_total: u64 BE]`).
    pub fn encode_win(acked_total: u64) -> Result<Vec<u8>, FrameError> {
        if acked_total == 0 {
            return Err(FrameError::InvalidWinAck(acked_total));
        }
        let mut out = Vec::with_capacity(9);
        out.push(FRAME_TAG_WIN);
        out.extend_from_slice(&acked_total.to_be_bytes());
        Ok(out)
    }

    /// Encodes a `FIN` frame (`[0x03]`).
    pub fn encode_fin() -> Vec<u8> {
        vec![FRAME_TAG_FIN]
    }

    /// Encodes an abortive `RST` frame (`[0x04]`).
    pub fn encode_rst() -> Vec<u8> {
        vec![FRAME_TAG_RST]
    }

    /// Encodes this frame into its binary wire representation.
    pub fn encode(&self) -> Result<Vec<u8>, FrameError> {
        match self {
            Self::Data { seq, payload } => Self::encode_data(*seq, payload),
            Self::Win { acked_total } => Self::encode_win(*acked_total),
            Self::Fin => Ok(Self::encode_fin()),
            Self::Rst => Ok(Self::encode_rst()),
        }
    }

    /// Decodes a binary frame payload from Zenoh, validating tag, lengths,
    /// non-zero sequence number, and chunk/ack bounds.
    pub fn decode(raw: &[u8]) -> Result<Self, FrameError> {
        let Some((&tag, rest)) = raw.split_first() else {
            return Err(FrameError::Empty);
        };
        match tag {
            FRAME_TAG_DATA => {
                if rest.len() < 8 {
                    return Err(FrameError::TruncatedData(raw.len()));
                }
                let seq = u64::from_be_bytes(rest[..8].try_into().unwrap());
                if seq == 0 {
                    return Err(FrameError::ZeroSeq);
                }
                let payload = &rest[8..];
                if payload.is_empty() {
                    return Err(FrameError::EmptyData);
                }
                if payload.len() > STREAM_CHUNK_MAX {
                    return Err(FrameError::OversizeData(payload.len()));
                }
                Ok(Self::Data {
                    seq,
                    payload: payload.to_vec(),
                })
            }
            FRAME_TAG_WIN => {
                if rest.len() != 8 {
                    return Err(FrameError::InvalidWinLen(raw.len()));
                }
                let acked_total = u64::from_be_bytes(rest.try_into().unwrap());
                if acked_total == 0 {
                    return Err(FrameError::InvalidWinAck(acked_total));
                }
                Ok(Self::Win { acked_total })
            }
            FRAME_TAG_FIN => {
                if !rest.is_empty() {
                    return Err(FrameError::InvalidFinLen(raw.len()));
                }
                Ok(Self::Fin)
            }
            FRAME_TAG_RST => {
                if !rest.is_empty() {
                    return Err(FrameError::InvalidRstLen(raw.len()));
                }
                Ok(Self::Rst)
            }
            other => Err(FrameError::UnknownTag(other)),
        }
    }
}

/// Optional audit callback invoked once when a served stream closes (reason and
/// open duration). Never receives stream payload bytes.
pub type StreamCloseHook = Box<dyn FnOnce(&str, Duration) + Send + 'static>;

/// A connected local service socket returned by [`ServiceResolver::connect`].
pub struct ResolvedService {
    pub stream: UnixStream,
    /// Optional audit hook invoked once when the stream ends (reason and open
    /// duration). Never receives stream payload bytes.
    pub on_close: Option<StreamCloseHook>,
}

/// Resolves an allowlisted service name (such as `"termd/<ns>"`) to a local
/// connected [`UnixStream`] on the target host.
pub trait ServiceResolver: Send + Sync + 'static {
    fn connect(&self, caller: &str, service: &str) -> Result<ResolvedService, StreamDialError>;
}

/// Shared target-side incoming stream cap counter enforcing `MAX_STREAMS_PER_HOST`
/// and `MAX_STREAMS_PER_CALLER` across BOTH Zenoh (`StreamTarget`) and QUIC
/// (`dp.sock` target resolve) so a caller can never bypass caps by splitting
/// streams across transports (`I4`).
#[derive(Debug)]
pub struct SharedStreamCaps {
    max_per_host: usize,
    max_per_caller: usize,
    state: Mutex<SharedCapState>,
}

#[derive(Debug, Default)]
struct SharedCapState {
    total: usize,
    by_caller: BTreeMap<String, usize>,
}

impl SharedStreamCaps {
    pub fn new(max_per_host: usize, max_per_caller: usize) -> Arc<Self> {
        Arc::new(Self {
            max_per_host,
            max_per_caller,
            state: Mutex::new(SharedCapState::default()),
        })
    }

    /// Atomically reserves one incoming stream slot for `caller`, failing with
    /// [`StreamErrorCode::TooMany`] if either the host or per-caller ceiling is
    /// already reached across all transports.
    pub fn try_acquire(
        self: &Arc<Self>,
        caller: &str,
    ) -> Result<SharedStreamSlotGuard, StreamDialError> {
        let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let caller_count = st.by_caller.get(caller).copied().unwrap_or(0);
        if st.total >= self.max_per_host {
            return Err(StreamDialError::new(
                StreamErrorCode::TooMany,
                format!("host stream cap ({}) reached", self.max_per_host),
            ));
        }
        if caller_count >= self.max_per_caller {
            return Err(StreamDialError::new(
                StreamErrorCode::TooMany,
                format!(
                    "per-caller stream cap ({}) reached for {caller}",
                    self.max_per_caller
                ),
            ));
        }
        st.total += 1;
        *st.by_caller.entry(caller.to_string()).or_insert(0) += 1;
        drop(st);
        Ok(SharedStreamSlotGuard {
            caps: Arc::clone(self),
            caller: caller.to_string(),
        })
    }

    /// Returns the combined `(total, by_caller)` active incoming stream counts
    /// across Zenoh and QUIC.
    pub fn counts(&self) -> (usize, BTreeMap<String, usize>) {
        let st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        (st.total, st.by_caller.clone())
    }
}

/// RAII slot guard releasing a [`SharedStreamCaps`] reservation on drop.
pub struct SharedStreamSlotGuard {
    caps: Arc<SharedStreamCaps>,
    caller: String,
}

impl Drop for SharedStreamSlotGuard {
    fn drop(&mut self) {
        let mut st = self.caps.state.lock().unwrap_or_else(|e| e.into_inner());
        st.total = st.total.saturating_sub(1);
        if let Some(c) = st.by_caller.get_mut(&self.caller) {
            *c = c.saturating_sub(1);
            if *c == 0 {
                st.by_caller.remove(&self.caller);
            }
        }
    }
}

/// [`ServiceResolver`] wrapper that acquires a [`SharedStreamCaps`] slot before
/// delegating to `inner` and binds the RAII slot guard to the returned
/// `on_close` hook so QUIC target resolves share the exact same caps as Zenoh
/// [`StreamTarget`] (`I4`).
pub struct CappedServiceResolver {
    inner: Arc<dyn ServiceResolver>,
    caps: Arc<SharedStreamCaps>,
}

impl CappedServiceResolver {
    pub fn new(inner: Arc<dyn ServiceResolver>, caps: Arc<SharedStreamCaps>) -> Self {
        Self { inner, caps }
    }
}

impl ServiceResolver for CappedServiceResolver {
    fn connect(&self, caller: &str, service: &str) -> Result<ResolvedService, StreamDialError> {
        let slot_guard = self.caps.try_acquire(caller)?;
        let ResolvedService { stream, on_close } = self.inner.connect(caller, service)?;
        let wrapped_on_close: StreamCloseHook = Box::new(move |reason, dur| {
            if let Some(inner_hook) = on_close {
                inner_hook(reason, dur);
            }
            drop(slot_guard);
        });
        Ok(ResolvedService {
            stream,
            on_close: Some(wrapped_on_close),
        })
    }
}
