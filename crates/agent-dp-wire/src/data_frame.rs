//! Pure-`std` binary framing codec and `I10` `1+1` partial-write outbox for
//! `<bus_dir>/data.sock` split `data_fd` channels (`PLAN.md §4.1`).
//!
//! Zero external crate dependencies. Every frame on `data_fd` uses a 5-byte
//! little-endian header:
//! `[op: u8][len: u32 LE][payload: len bytes]`
//!
//! Supported operations:
//! - `0x01` ([`OP_DATAGRAM`]): RFC 9221 unreliable datagram payload (`busd` prepends/strips `[channel_id: u16 LE]`).
//! - `0x02` ([`OP_STREAM_NEW`]): open a fresh `latest_wins` uni-stream (resetting any prior one).
//! - `0x03` ([`OP_STREAM_APPEND`]): append bytes to the active `latest_wins` uni-stream.
//! - `0x04` ([`OP_STREAM_RESET`]): reset / stop-sending a stale stream (`[direction: u32 LE][error_code: u32 LE]`).
//! - `0x05` ([`OP_PATH_TELEMETRY`]): piggybacked 24-byte [`PathTelemetry`] snapshot (zero polling timers).

use std::collections::VecDeque;
use std::fmt;
use std::io::{self, IoSlice, Read, Write};
use std::time::{Duration, Instant};

/// `data_fd` header length: `[op: u8][len: u32 LE]`.
pub const DATA_FRAME_HEADER_LEN: usize = 5;

/// Hard cap on a single `data_fd` payload (`4 MiB`, accommodating `<= 2 MiB` video AUs + headers).
pub const MAX_DATA_FRAME_PAYLOAD: usize = 4 * 1024 * 1024;

/// Fixed wire size of [`PathTelemetry`] (`0x05 PATH_TELEMETRY`).
pub const PATH_TELEMETRY_WIRE_LEN: usize = 24;

/// Fixed wire size of [`DataFrame::StreamReset`] (`[direction: u32 LE][error_code: u32 LE]`).
pub const STREAM_RESET_WIRE_LEN: usize = 8;

/// Wire selector for [`ResetDirection::Both`]: cancel BOTH active inbound and
/// active outbound `latest_wins` uni-streams.
pub const RESET_BOTH: u32 = 0;
/// Wire selector for [`ResetDirection::Inbound`]: cancel ONLY the active
/// inbound `latest_wins` uni-stream.
pub const RESET_INBOUND: u32 = 1;
/// Wire selector for [`ResetDirection::Outbound`]: cancel ONLY the active
/// outbound `latest_wins` uni-stream.
pub const RESET_OUTBOUND: u32 = 2;

/// `data_fd` opcode: RFC 9221 datagram payload.
pub const OP_DATAGRAM: u8 = 0x01;
/// `data_fd` opcode: start a new `latest_wins` uni-stream (cancels prior stale uni-stream).
pub const OP_STREAM_NEW: u8 = 0x02;
/// `data_fd` opcode: append access-unit/chunk bytes to the active uni-stream.
pub const OP_STREAM_APPEND: u8 = 0x03;
/// `data_fd` opcode: cancel/stop-sending a stale stream (`[direction: u32 LE][error_code: u32 LE]`).
pub const OP_STREAM_RESET: u8 = 0x04;
/// `data_fd` opcode: piggybacked 24-byte path telemetry snapshot.
pub const OP_PATH_TELEMETRY: u8 = 0x05;

/// [`PathTelemetry::flags`] bit 0: TX queue age exceeded 50 ms (proactive GOP shed trigger).
pub const TELEMETRY_FLAG_STALLED_50MS: u32 = 1 << 0;
/// [`PathTelemetry::flags`] bit 1: congestion / packet loss elevated (cadence/bitrate back-off).
pub const TELEMETRY_FLAG_CONGESTED: u32 = 1 << 1;
/// [`PathTelemetry::flags`] bit 2: path MTU (`max_datagram_payload`) changed since last notice.
pub const TELEMETRY_FLAG_MTU_CHANGED: u32 = 1 << 2;

/// Mask covering the three legacy boolean flag bits (`0..=2`).
pub const TELEMETRY_LEGACY_FLAGS_MASK: u32 =
    TELEMETRY_FLAG_STALLED_50MS | TELEMETRY_FLAG_CONGESTED | TELEMETRY_FLAG_MTU_CHANGED;

/// [`PathTelemetry::flags`] bit 3: factored path metrics are packed into bits `4..=31`.
///
/// Legacy emitters leave bits `3..=31` as zero; readers inspect this bit to
/// distinguish genuine zero metrics from an older emitter that did not populate them.
pub const TELEMETRY_FLAG_HAS_FACTORED: u32 = 1 << 3;

/// Bit shift of `queue_delay_ms` (`u10`, `0..=1023` ms) in [`PathTelemetry::flags`] (bits `4..=13`).
pub const TELEMETRY_QUEUE_DELAY_SHIFT: u32 = 4;
/// Bit mask of `queue_delay_ms` in [`PathTelemetry::flags`] (bits `4..=13`).
pub const TELEMETRY_QUEUE_DELAY_MASK: u32 = 0x3FF << TELEMETRY_QUEUE_DELAY_SHIFT;
/// Maximum representable `queue_delay_ms` (`1023` ms; saturated above).
pub const TELEMETRY_QUEUE_DELAY_MAX: u16 = 1023;

/// Bit shift of `loss_permille` (`u10`, `0..=1000` ‰) in [`PathTelemetry::flags`] (bits `14..=23`).
pub const TELEMETRY_LOSS_PERMILLE_SHIFT: u32 = 14;
/// Bit mask of `loss_permille` in [`PathTelemetry::flags`] (bits `14..=23`).
pub const TELEMETRY_LOSS_PERMILLE_MASK: u32 = 0x3FF << TELEMETRY_LOSS_PERMILLE_SHIFT;
/// Maximum representable `loss_permille` (`1000` = 100.0%; saturated above).
pub const TELEMETRY_LOSS_PERMILLE_MAX: u16 = 1000;

/// Bit shift of `cc_events_delta` (`u8`, `0..=255`) in [`PathTelemetry::flags`] (bits `24..=31`).
pub const TELEMETRY_CC_EVENTS_SHIFT: u32 = 24;
/// Bit mask of `cc_events_delta` in [`PathTelemetry::flags`] (bits `24..=31`).
pub const TELEMETRY_CC_EVENTS_MASK: u32 = 0xFF << TELEMETRY_CC_EVENTS_SHIFT;
/// Maximum representable `cc_events_delta` (`255`; saturated above).
pub const TELEMETRY_CC_EVENTS_MAX: u8 = 255;

/// Default bounded FIFO capacity for sequential real-time datagram channels
/// (e.g. `stage.desk.rt/*`, 32 frames = 80 ms burst capacity at 2.5 ms Opus cadence).
pub const DEFAULT_RT_DATAGRAM_FIFO_CAP: usize = 32;

/// Default maximum age for queued frames in a sequential RT datagram FIFO (`25 ms`).
pub const DEFAULT_RT_DATAGRAM_MAX_AGE: Duration = Duration::from_millis(25);

/// Factored path telemetry metrics packed into the 29 upper bits (`3..=31`) of
/// [`PathTelemetry::flags`] with zero extra wire bytes.
///
/// Exact bit layout inside `PathTelemetry::flags: u32`:
/// - Bits `0..=2`: legacy flags (`STALLED_50MS`, `CONGESTED`, `MTU_CHANGED`) — untouched.
/// - Bit `3`: [`TELEMETRY_FLAG_HAS_FACTORED`] (`1` when bits `4..=31` are populated).
/// - Bits `4..=13` (`u10`): `queue_delay_ms` (`0..=1023` ms).
/// - Bits `14..=23` (`u10`): `loss_permille` (`0..=1000` ‰, where `15` = 1.5%).
/// - Bits `24..=31` (`u8`): `cc_events_delta` (`0..=255` CC events since prior snapshot).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct FactoredPathMetrics {
    /// Queuing delay estimate `(srtt_us - min_rtt_us) / 1000`, saturated to `0..=1023` ms.
    pub queue_delay_ms: u16,
    /// Interval packet loss rate in permille (`0..=1000`), saturated to `1000`.
    pub loss_permille: u16,
    /// Congestion controller events delta since the prior snapshot (`0..=255`).
    pub cc_events_delta: u8,
}

impl FactoredPathMetrics {
    /// Pack into bits `3..=31` (setting [`TELEMETRY_FLAG_HAS_FACTORED`],
    /// saturating `queue_delay_ms` to `1023` and `loss_permille` to `1000`,
    /// and leaving legacy bits `0..=2` clear).
    #[must_use]
    pub const fn pack_flags(self) -> u32 {
        let q = if self.queue_delay_ms > TELEMETRY_QUEUE_DELAY_MAX {
            TELEMETRY_QUEUE_DELAY_MAX
        } else {
            self.queue_delay_ms
        };
        let loss = if self.loss_permille > TELEMETRY_LOSS_PERMILLE_MAX {
            TELEMETRY_LOSS_PERMILLE_MAX
        } else {
            self.loss_permille
        };
        TELEMETRY_FLAG_HAS_FACTORED
            | ((q as u32) << TELEMETRY_QUEUE_DELAY_SHIFT)
            | ((loss as u32) << TELEMETRY_LOSS_PERMILLE_SHIFT)
            | ((self.cc_events_delta as u32) << TELEMETRY_CC_EVENTS_SHIFT)
    }

    /// Unpack from [`PathTelemetry::flags`]; returns `None` when bit 3
    /// ([`TELEMETRY_FLAG_HAS_FACTORED`]) is clear (legacy emitter).
    #[must_use]
    pub const fn unpack_flags(flags: u32) -> Option<Self> {
        if (flags & TELEMETRY_FLAG_HAS_FACTORED) == 0 {
            return None;
        }
        let queue_delay_ms =
            ((flags & TELEMETRY_QUEUE_DELAY_MASK) >> TELEMETRY_QUEUE_DELAY_SHIFT) as u16;
        let raw_loss =
            ((flags & TELEMETRY_LOSS_PERMILLE_MASK) >> TELEMETRY_LOSS_PERMILLE_SHIFT) as u16;
        let loss_permille = if raw_loss > TELEMETRY_LOSS_PERMILLE_MAX {
            TELEMETRY_LOSS_PERMILLE_MAX
        } else {
            raw_loss
        };
        let cc_events_delta =
            ((flags & TELEMETRY_CC_EVENTS_MASK) >> TELEMETRY_CC_EVENTS_SHIFT) as u8;
        Some(Self {
            queue_delay_ms,
            loss_permille,
            cc_events_delta,
        })
    }
}

/// Typed direction selector for [`DataFrame::StreamReset`].
///
/// NOTE: On the wire (`[direction: u32 LE][error_code: u32 LE]`), the first
/// `u32` is strictly a direction selector (`0`/`1`/`2`), never a media GOP ID.
/// Enforcing this enum makes invalid directions unrepresentable on encode and
/// rejected on decode across both `rmuxai` and `glyph3d-rs`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[repr(u32)]
pub enum ResetDirection {
    /// Cancel both active inbound and active outbound `latest_wins` uni-streams (`0`).
    Both = RESET_BOTH,
    /// Cancel only the active inbound `latest_wins` uni-stream (`1`).
    Inbound = RESET_INBOUND,
    /// Cancel only the active outbound `latest_wins` uni-stream (`2`).
    Outbound = RESET_OUTBOUND,
}

impl ResetDirection {
    /// Parses a wire `u32` direction selector (`0`, `1`, or `2`).
    #[must_use]
    pub const fn from_u32(v: u32) -> Option<Self> {
        match v {
            RESET_BOTH => Some(Self::Both),
            RESET_INBOUND => Some(Self::Inbound),
            RESET_OUTBOUND => Some(Self::Outbound),
            _ => None,
        }
    }

    /// Raw wire `u32` direction selector.
    #[must_use]
    pub const fn as_u32(self) -> u32 {
        self as u32
    }
}

/// Typed `data_fd` operation tag (`0x01..=0x05`).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[repr(u8)]
pub enum DataFrameOp {
    Datagram = OP_DATAGRAM,
    StreamNew = OP_STREAM_NEW,
    StreamAppend = OP_STREAM_APPEND,
    StreamReset = OP_STREAM_RESET,
    PathTelemetry = OP_PATH_TELEMETRY,
}

impl DataFrameOp {
    /// Parse a wire opcode byte.
    #[must_use]
    pub const fn from_u8(op: u8) -> Option<Self> {
        match op {
            OP_DATAGRAM => Some(Self::Datagram),
            OP_STREAM_NEW => Some(Self::StreamNew),
            OP_STREAM_APPEND => Some(Self::StreamAppend),
            OP_STREAM_RESET => Some(Self::StreamReset),
            OP_PATH_TELEMETRY => Some(Self::PathTelemetry),
            _ => None,
        }
    }

    /// Raw wire opcode byte.
    #[must_use]
    pub const fn as_u8(self) -> u8 {
        self as u8
    }
}

/// Piggybacked 24-byte little-endian path telemetry (`0x05 PATH_TELEMETRY`, `PLAN.md §4.1`, `M5`).
///
/// Exact byte layout (24 bytes LE):
/// - `0..4`: `srtt_us: u32` — smoothed RTT in microseconds.
/// - `4..8`: `cwnd_bytes: u32` — active congestion window in bytes.
/// - `8..12`: `lost_packets: u32` — cumulative/window lost packet count.
/// - `12..14`: `max_datagram_payload: u16` — usable datagram payload (`max_datagram_size - 2`).
/// - `14..16`: `tx_queue_age_ms: u16` — `busd`-derived TX queue age in milliseconds (`M5`).
/// - `16..20`: `flags: u32` — bits `0..=2` hold legacy flags
///   ([`TELEMETRY_FLAG_STALLED_50MS`] / [`TELEMETRY_FLAG_CONGESTED`] /
///   [`TELEMETRY_FLAG_MTU_CHANGED`]); bits `3..=31` carry optional packed
///   [`FactoredPathMetrics`] gated by [`TELEMETRY_FLAG_HAS_FACTORED`].
/// - `20..24`: `pacing_rate_kbps: u32` — estimated bottleneck/pacing rate in kbps (`0` if unknown).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct PathTelemetry {
    pub srtt_us: u32,
    pub cwnd_bytes: u32,
    pub lost_packets: u32,
    pub max_datagram_payload: u16,
    pub tx_queue_age_ms: u16,
    pub flags: u32,
    pub pacing_rate_kbps: u32,
}

impl PathTelemetry {
    /// Fixed wire size in bytes (`24`).
    pub const WIRE_LEN: usize = PATH_TELEMETRY_WIRE_LEN;

    /// Encode into the exact 24-byte little-endian wire representation.
    #[must_use]
    pub fn to_bytes(self) -> [u8; Self::WIRE_LEN] {
        let mut out = [0u8; Self::WIRE_LEN];
        out[0..4].copy_from_slice(&self.srtt_us.to_le_bytes());
        out[4..8].copy_from_slice(&self.cwnd_bytes.to_le_bytes());
        out[8..12].copy_from_slice(&self.lost_packets.to_le_bytes());
        out[12..14].copy_from_slice(&self.max_datagram_payload.to_le_bytes());
        out[14..16].copy_from_slice(&self.tx_queue_age_ms.to_le_bytes());
        out[16..20].copy_from_slice(&self.flags.to_le_bytes());
        out[20..24].copy_from_slice(&self.pacing_rate_kbps.to_le_bytes());
        out
    }

    /// Decode from an exact 24-byte little-endian slice.
    pub fn from_bytes(bytes: &[u8]) -> Result<Self, DataFrameError> {
        if bytes.len() != Self::WIRE_LEN {
            return Err(DataFrameError::BadTelemetryLen(bytes.len()));
        }
        Ok(Self {
            srtt_us: u32::from_le_bytes(bytes[0..4].try_into().expect("4 bytes")),
            cwnd_bytes: u32::from_le_bytes(bytes[4..8].try_into().expect("4 bytes")),
            lost_packets: u32::from_le_bytes(bytes[8..12].try_into().expect("4 bytes")),
            max_datagram_payload: u16::from_le_bytes(bytes[12..14].try_into().expect("2 bytes")),
            tx_queue_age_ms: u16::from_le_bytes(bytes[14..16].try_into().expect("2 bytes")),
            flags: u32::from_le_bytes(bytes[16..20].try_into().expect("4 bytes")),
            pacing_rate_kbps: u32::from_le_bytes(bytes[20..24].try_into().expect("4 bytes")),
        })
    }

    /// True when the path signaled a `>= 50 ms` TX stall (`STALLED_50MS`).
    #[must_use]
    pub const fn is_stalled_50ms(self) -> bool {
        (self.flags & TELEMETRY_FLAG_STALLED_50MS) != 0 || self.tx_queue_age_ms >= 50
    }

    /// True when the path signaled active congestion.
    #[must_use]
    pub const fn is_congested(self) -> bool {
        (self.flags & TELEMETRY_FLAG_CONGESTED) != 0
    }

    /// True when bits `4..=31` of `flags` carry [`FactoredPathMetrics`].
    #[must_use]
    pub const fn has_factored_metrics(self) -> bool {
        (self.flags & TELEMETRY_FLAG_HAS_FACTORED) != 0
    }

    /// Unpacks [`FactoredPathMetrics`] from bits `3..=31` of `flags`, or
    /// returns `None` when emitted by a legacy peer without bit 3 set.
    #[must_use]
    pub const fn factored_metrics(self) -> Option<FactoredPathMetrics> {
        FactoredPathMetrics::unpack_flags(self.flags)
    }

    /// Packs `metrics` into bits `3..=31` of `self.flags`, preserving legacy
    /// bits `0..=2` unchanged.
    pub fn set_factored_metrics(&mut self, metrics: FactoredPathMetrics) {
        self.flags = (self.flags & TELEMETRY_LEGACY_FLAGS_MASK) | metrics.pack_flags();
    }

    /// Returns a copy of `self` with `metrics` packed into bits `3..=31` of
    /// `flags`, preserving legacy bits `0..=2` unchanged.
    #[must_use]
    pub const fn with_factored_metrics(mut self, metrics: FactoredPathMetrics) -> Self {
        self.flags = (self.flags & TELEMETRY_LEGACY_FLAGS_MASK) | metrics.pack_flags();
        self
    }

    /// Packed queuing delay in milliseconds (`0..=1023`), or `None` if absent.
    #[must_use]
    pub const fn queue_delay_ms(self) -> Option<u16> {
        match self.factored_metrics() {
            Some(m) => Some(m.queue_delay_ms),
            None => None,
        }
    }

    /// Packed interval loss rate in permille (`0..=1000`), or `None` if absent.
    #[must_use]
    pub const fn loss_permille(self) -> Option<u16> {
        match self.factored_metrics() {
            Some(m) => Some(m.loss_permille),
            None => None,
        }
    }

    /// Packed interval congestion-controller event count (`0..=255`), or `None` if absent.
    #[must_use]
    pub const fn cc_events_delta(self) -> Option<u8> {
        match self.factored_metrics() {
            Some(m) => Some(m.cc_events_delta),
            None => None,
        }
    }
}

/// Decoded `data_fd` frame (`0x01..=0x05`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum DataFrame {
    /// `0x01`: unreliable RFC 9221 datagram payload.
    Datagram(Vec<u8>),
    /// `0x02`: open a new `latest_wins` uni-stream (payload starts the stream).
    StreamNew(Vec<u8>),
    /// `0x03`: append payload bytes to the active `latest_wins` uni-stream.
    StreamAppend(Vec<u8>),
    /// `0x04`: reset/stop-sending a stale uni-stream along [`ResetDirection`].
    StreamReset {
        direction: ResetDirection,
        error_code: u32,
    },
    /// `0x05`: piggybacked 24-byte path telemetry snapshot.
    PathTelemetry(PathTelemetry),
}

impl DataFrame {
    /// Operation code of this frame.
    #[must_use]
    pub const fn op(&self) -> DataFrameOp {
        match self {
            Self::Datagram(_) => DataFrameOp::Datagram,
            Self::StreamNew(_) => DataFrameOp::StreamNew,
            Self::StreamAppend(_) => DataFrameOp::StreamAppend,
            Self::StreamReset { .. } => DataFrameOp::StreamReset,
            Self::PathTelemetry(_) => DataFrameOp::PathTelemetry,
        }
    }

    /// Payload length in bytes (excluding the 5-byte `[op: u8][len: u32 LE]` frame header).
    #[must_use]
    pub fn payload_len(&self) -> usize {
        match self {
            Self::Datagram(p) | Self::StreamNew(p) | Self::StreamAppend(p) => p.len(),
            Self::StreamReset { .. } => STREAM_RESET_WIRE_LEN,
            Self::PathTelemetry(_) => PATH_TELEMETRY_WIRE_LEN,
        }
    }

    /// Encode this frame into its complete `[op: u8][len: u32 LE][payload]` wire bytes.
    pub fn encode_wire(&self) -> Result<Vec<u8>, DataFrameError> {
        let len = self.payload_len();
        if len > MAX_DATA_FRAME_PAYLOAD {
            return Err(DataFrameError::PayloadTooLarge(len));
        }
        let mut out = Vec::with_capacity(DATA_FRAME_HEADER_LEN + len);
        out.push(self.op().as_u8());
        out.extend_from_slice(&(len as u32).to_le_bytes());
        match self {
            Self::Datagram(p) | Self::StreamNew(p) | Self::StreamAppend(p) => {
                out.extend_from_slice(p);
            }
            Self::StreamReset {
                direction,
                error_code,
            } => {
                out.extend_from_slice(&direction.as_u32().to_le_bytes());
                out.extend_from_slice(&error_code.to_le_bytes());
            }
            Self::PathTelemetry(t) => {
                out.extend_from_slice(&t.to_bytes());
            }
        }
        Ok(out)
    }

    /// Decode a frame from its opcode byte and payload slice.
    pub fn decode_payload(op: u8, payload: &[u8]) -> Result<Self, DataFrameError> {
        if payload.len() > MAX_DATA_FRAME_PAYLOAD {
            return Err(DataFrameError::PayloadTooLarge(payload.len()));
        }
        let Some(kind) = DataFrameOp::from_u8(op) else {
            return Err(DataFrameError::UnknownOp(op));
        };
        match kind {
            DataFrameOp::Datagram => Ok(Self::Datagram(payload.to_vec())),
            DataFrameOp::StreamNew => Ok(Self::StreamNew(payload.to_vec())),
            DataFrameOp::StreamAppend => Ok(Self::StreamAppend(payload.to_vec())),
            DataFrameOp::StreamReset => Self::decode_stream_reset(payload),
            DataFrameOp::PathTelemetry => {
                PathTelemetry::from_bytes(payload).map(Self::PathTelemetry)
            }
        }
    }

    /// Decode a frame from its opcode byte and an owned payload `Vec<u8>`,
    /// transferring buffer ownership directly into `Datagram`, `StreamNew`, and
    /// `StreamAppend` without allocating or copying a second buffer.
    pub fn decode_owned_payload(op: u8, payload: Vec<u8>) -> Result<Self, DataFrameError> {
        if payload.len() > MAX_DATA_FRAME_PAYLOAD {
            return Err(DataFrameError::PayloadTooLarge(payload.len()));
        }
        let Some(kind) = DataFrameOp::from_u8(op) else {
            return Err(DataFrameError::UnknownOp(op));
        };
        match kind {
            DataFrameOp::Datagram => Ok(Self::Datagram(payload)),
            DataFrameOp::StreamNew => Ok(Self::StreamNew(payload)),
            DataFrameOp::StreamAppend => Ok(Self::StreamAppend(payload)),
            DataFrameOp::StreamReset => Self::decode_stream_reset(&payload),
            DataFrameOp::PathTelemetry => {
                PathTelemetry::from_bytes(&payload).map(Self::PathTelemetry)
            }
        }
    }

    fn decode_stream_reset(payload: &[u8]) -> Result<Self, DataFrameError> {
        if payload.len() != STREAM_RESET_WIRE_LEN {
            return Err(DataFrameError::BadResetLen(payload.len()));
        }
        let raw_dir = u32::from_le_bytes(payload[0..4].try_into().expect("4 bytes"));
        let direction = ResetDirection::from_u32(raw_dir)
            .ok_or(DataFrameError::InvalidResetDirection(raw_dir))?;
        Ok(Self::StreamReset {
            direction,
            error_code: u32::from_le_bytes(payload[4..8].try_into().expect("4 bytes")),
        })
    }
}

/// Errors produced when encoding or decoding `data_fd` frames.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum DataFrameError {
    UnknownOp(u8),
    PayloadTooLarge(usize),
    BadResetLen(usize),
    InvalidResetDirection(u32),
    BadTelemetryLen(usize),
}

impl fmt::Display for DataFrameError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::UnknownOp(op) => write!(f, "unknown data_fd opcode 0x{op:02x}"),
            Self::PayloadTooLarge(n) => write!(
                f,
                "data_fd payload {n} bytes exceeds max {MAX_DATA_FRAME_PAYLOAD}"
            ),
            Self::BadResetLen(n) => write!(
                f,
                "STREAM_RESET payload is {n} bytes (expected {STREAM_RESET_WIRE_LEN})"
            ),
            Self::InvalidResetDirection(dir) => write!(
                f,
                "STREAM_RESET direction selector {dir} is invalid (expected 0=both, 1=inbound, 2=outbound)"
            ),
            Self::BadTelemetryLen(n) => write!(
                f,
                "PATH_TELEMETRY payload is {n} bytes (expected {PATH_TELEMETRY_WIRE_LEN})"
            ),
        }
    }
}

impl std::error::Error for DataFrameError {}

/// Write one [`DataFrame`] completely to a blocking writer without heap allocation.
pub fn write_data_frame<W: Write>(writer: &mut W, frame: &DataFrame) -> io::Result<()> {
    let len = frame.payload_len();
    if len > MAX_DATA_FRAME_PAYLOAD {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            DataFrameError::PayloadTooLarge(len),
        ));
    }
    let mut hdr = [0u8; DATA_FRAME_HEADER_LEN];
    hdr[0] = frame.op().as_u8();
    hdr[1..5].copy_from_slice(&(len as u32).to_le_bytes());
    match frame {
        DataFrame::Datagram(p) | DataFrame::StreamNew(p) | DataFrame::StreamAppend(p) => {
            write_all_vectored(writer, &hdr, p)
        }
        DataFrame::StreamReset {
            direction,
            error_code,
        } => {
            let mut buf = [0u8; DATA_FRAME_HEADER_LEN + STREAM_RESET_WIRE_LEN];
            buf[0..5].copy_from_slice(&hdr);
            buf[5..9].copy_from_slice(&direction.as_u32().to_le_bytes());
            buf[9..13].copy_from_slice(&error_code.to_le_bytes());
            writer.write_all(&buf)
        }
        DataFrame::PathTelemetry(t) => {
            let mut buf = [0u8; DATA_FRAME_HEADER_LEN + PATH_TELEMETRY_WIRE_LEN];
            buf[0..5].copy_from_slice(&hdr);
            buf[5..29].copy_from_slice(&t.to_bytes());
            writer.write_all(&buf)
        }
    }
}

fn write_all_vectored<W: Write>(
    writer: &mut W,
    mut head: &[u8],
    mut tail: &[u8],
) -> io::Result<()> {
    while !head.is_empty() || !tail.is_empty() {
        let res = if head.is_empty() {
            writer.write(tail)
        } else if tail.is_empty() {
            writer.write(head)
        } else {
            let bufs = [IoSlice::new(head), IoSlice::new(tail)];
            writer.write_vectored(&bufs)
        };
        match res {
            Ok(0) => {
                return Err(io::Error::new(
                    io::ErrorKind::WriteZero,
                    "data_fd write returned 0 bytes",
                ));
            }
            Ok(n) => {
                if n <= head.len() {
                    head = &head[n..];
                } else {
                    let rem = n - head.len();
                    head = &[];
                    tail = &tail[rem..];
                }
            }
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(e),
        }
    }
    Ok(())
}

/// Read one [`DataFrame`] completely from a blocking reader.
pub fn read_data_frame<R: Read>(reader: &mut R) -> io::Result<DataFrame> {
    let mut hdr = [0u8; DATA_FRAME_HEADER_LEN];
    read_exact_eintr(reader, &mut hdr)?;
    let op = hdr[0];
    let len = u32::from_le_bytes(hdr[1..5].try_into().expect("4 bytes")) as usize;
    if len > MAX_DATA_FRAME_PAYLOAD {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            DataFrameError::PayloadTooLarge(len),
        ));
    }
    let mut payload = vec![0u8; len];
    if len > 0 {
        read_exact_eintr(reader, &mut payload)?;
    }
    DataFrame::decode_owned_payload(op, payload)
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))
}

fn read_exact_eintr<R: Read>(reader: &mut R, mut buf: &mut [u8]) -> io::Result<()> {
    while !buf.is_empty() {
        match reader.read(buf) {
            Ok(0) => {
                return Err(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "data_fd closed before frame completed",
                ));
            }
            Ok(n) => buf = &mut buf[n..],
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(e),
        }
    }
    Ok(())
}

/// Per-channel queueing policy for `0x01 DATAGRAM` frames inside [`DataFrameOutbox`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum DatagramQueuePolicy {
    /// State-replacement semantics (1-slot overwrite; default, preserving
    /// Profile 3A `scene://` and legacy `1+1` behavior identically).
    #[default]
    LatestWins,
    /// Sequential real-time stream semantics (e.g. `stage.desk.rt/*` Opus audio):
    /// preserve up to `cap` pending datagrams in FIFO order, dropping the oldest
    /// only when `len >= cap` or when a queued head exceeds `max_age`.
    BoundedFifo { cap: usize, max_age: Duration },
}

/// Non-blocking `I10` partial-write outbox for `data_fd` (`SOCK_STREAM` socketpair).
///
/// Invariants:
/// 1. At most **1 in-progress frame** (`active`) is currently mid-write; it is NEVER truncated or
///    evicted once its first byte has entered the kernel socket buffer. Promoted `OP_STREAM_RESET`,
///    `OP_PATH_TELEMETRY`, and `OP_DATAGRAM` frames at `offset == 0` are NEVER evicted by stream
///    control operations.
/// 2. Uni-stream (`pending_stream`) and datagram (`pending_datagrams`) lanes are strictly
///    separated so pushing a datagram can NEVER overwrite a queued `StreamNew` / `StreamAppend`
///    frame (and vice versa). Under [`DatagramQueuePolicy::LatestWins`] (default), datagrams use
///    1-slot overwrite; under [`DatagramQueuePolicy::BoundedFifo`], datagrams queue in a bounded
///    age-expired FIFO without evicting sequential frames on transient `WouldBlock`.
/// 3. `0x04 STREAM_RESET` (`pending_reset` / `pending_outbound_reset`) is queued in its own slot
///    and emitted strictly AFTER `active` finishes and strictly BEFORE any subsequent
///    `pending_stream` frame — never injected mid-frame.
/// 4. `0x05 PATH_TELEMETRY` (`pending_telemetry`) keeps only the latest piggybacked snapshot in
///    its own 29-byte slot so telemetry never evicts a queued media/state frame and vice versa.
#[derive(Debug)]
pub struct DataFrameOutbox {
    datagram_policy: DatagramQueuePolicy,
    active: Option<(Vec<u8>, usize)>,
    active_datagram_enqueued_at: Option<Instant>,
    pending_reset: Option<Vec<u8>>,
    pending_outbound_reset: Option<Vec<u8>>,
    pending_telemetry: Option<Vec<u8>>,
    pending_datagrams: VecDeque<(Vec<u8>, Instant)>,
    pending_stream: Option<Vec<u8>>,
    last_promoted_datagram: bool,
    evicted_count: u64,
}

impl Default for DataFrameOutbox {
    fn default() -> Self {
        Self::new()
    }
}

impl DataFrameOutbox {
    /// Create an empty `1+1` outbox with default [`DatagramQueuePolicy::LatestWins`].
    #[must_use]
    pub const fn new() -> Self {
        Self::with_datagram_policy(DatagramQueuePolicy::LatestWins)
    }

    /// Create an empty outbox configured with `datagram_policy`.
    ///
    /// For [`DatagramQueuePolicy::BoundedFifo`], a zero `cap` is clamped to `1`
    /// so every pushed datagram has at least one slot.
    #[must_use]
    pub const fn with_datagram_policy(datagram_policy: DatagramQueuePolicy) -> Self {
        let normalized = match datagram_policy {
            DatagramQueuePolicy::LatestWins => DatagramQueuePolicy::LatestWins,
            DatagramQueuePolicy::BoundedFifo { cap, max_age } => DatagramQueuePolicy::BoundedFifo {
                cap: if cap == 0 { 1 } else { cap },
                max_age,
            },
        };
        Self {
            datagram_policy: normalized,
            active: None,
            active_datagram_enqueued_at: None,
            pending_reset: None,
            pending_outbound_reset: None,
            pending_telemetry: None,
            pending_datagrams: VecDeque::new(),
            pending_stream: None,
            last_promoted_datagram: false,
            evicted_count: 0,
        }
    }

    /// Returns this outbox's configured [`DatagramQueuePolicy`].
    #[must_use]
    pub const fn datagram_policy(&self) -> DatagramQueuePolicy {
        self.datagram_policy
    }

    /// Number of unstarted pending frames evicted or expired before writing began.
    #[must_use]
    pub const fn evicted_count(&self) -> u64 {
        self.evicted_count
    }

    /// Number of unstarted datagrams currently queued in the pending datagram lane.
    #[must_use]
    pub fn pending_datagram_len(&self) -> usize {
        self.pending_datagrams.len()
    }

    /// Returns `true` when this outbox uses [`DatagramQueuePolicy::BoundedFifo`]
    /// and its pending datagram FIFO has reached capacity (backpressure signal).
    ///
    /// Always returns `false` under [`DatagramQueuePolicy::LatestWins`] so newer
    /// state snapshots continue replacing stale ones without stalling readers.
    #[must_use]
    pub fn is_datagram_queue_full(&self) -> bool {
        match self.datagram_policy {
            DatagramQueuePolicy::LatestWins => false,
            DatagramQueuePolicy::BoundedFifo { cap, .. } => {
                self.pending_datagrams.len() >= cap.max(1)
            }
        }
    }

    /// Whether any bytes remain to flush.
    #[must_use]
    pub fn has_pending(&self) -> bool {
        self.active.is_some()
            || self.pending_reset.is_some()
            || self.pending_outbound_reset.is_some()
            || self.pending_telemetry.is_some()
            || !self.pending_datagrams.is_empty()
            || self.pending_stream.is_some()
    }

    /// Whether the evictable uni-stream data slot (`pending_stream`) is currently empty.
    #[must_use]
    pub fn pending_data_is_empty(&self) -> bool {
        self.pending_stream.is_none()
    }

    /// Drops queued head datagrams older than `max_age` under
    /// [`DatagramQueuePolicy::BoundedFifo`], returning how many expired.
    ///
    /// Strictly never touches `active` (preserving `I10` mid-write frame integrity).
    pub fn expire_stale_datagrams(&mut self, now: Instant) -> u64 {
        let DatagramQueuePolicy::BoundedFifo { max_age, .. } = self.datagram_policy else {
            return 0;
        };
        let mut expired = 0u64;
        while let Some((_, enqueued_at)) = self.pending_datagrams.front() {
            if now.saturating_duration_since(*enqueued_at) > max_age {
                self.pending_datagrams.pop_front();
                self.evicted_count += 1;
                expired += 1;
            } else {
                break;
            }
        }
        expired
    }

    fn active_is_evictable_stream_frame(&self) -> bool {
        self.active.as_ref().is_some_and(|(buf, off)| {
            *off == 0 && matches!(buf.first().copied(), Some(OP_STREAM_NEW | OP_STREAM_APPEND))
        })
    }

    /// Enqueue a [`DataFrame`] following the `I10` partial-write contract at `Instant::now()`.
    pub fn push(&mut self, frame: &DataFrame) -> Result<(), DataFrameError> {
        self.push_at(frame, Instant::now())
    }

    /// Enqueue a [`DataFrame`] at an explicit timestamp `now` (enabling deterministic
    /// `max_age` expiration tests without wall-clock sleeps).
    pub fn push_at(&mut self, frame: &DataFrame, now: Instant) -> Result<(), DataFrameError> {
        let wire = frame.encode_wire()?;
        match frame {
            DataFrame::StreamReset { direction, .. } => {
                if *direction == ResetDirection::Outbound {
                    self.pending_outbound_reset = Some(wire);
                } else {
                    if self.active_is_evictable_stream_frame() {
                        self.active = None;
                        self.active_datagram_enqueued_at = None;
                        self.evicted_count += 1;
                    }
                    if self.pending_stream.take().is_some() {
                        self.evicted_count += 1;
                    }
                    self.pending_reset = Some(wire);
                }
            }
            DataFrame::PathTelemetry(_) => {
                if self.active.is_none()
                    && self.pending_reset.is_none()
                    && self.pending_outbound_reset.is_none()
                    && self.pending_telemetry.is_none()
                    && self.pending_datagrams.is_empty()
                    && self.pending_stream.is_none()
                {
                    self.active = Some((wire, 0));
                    self.active_datagram_enqueued_at = None;
                } else {
                    self.pending_telemetry = Some(wire);
                }
            }
            DataFrame::StreamNew(_) => {
                if self.active_is_evictable_stream_frame() {
                    self.active = None;
                    self.active_datagram_enqueued_at = None;
                    self.evicted_count += 1;
                }
                if self.active.is_none()
                    && self.pending_reset.is_none()
                    && self.pending_outbound_reset.is_none()
                    && self.pending_telemetry.is_none()
                    && self.pending_datagrams.is_empty()
                {
                    if self.pending_stream.take().is_some() {
                        self.evicted_count += 1;
                    }
                    self.active = Some((wire, 0));
                    self.active_datagram_enqueued_at = None;
                } else if self.pending_stream.replace(wire).is_some() {
                    self.evicted_count += 1;
                }
            }
            DataFrame::StreamAppend(_) => {
                if self.active.is_none()
                    && self.pending_reset.is_none()
                    && self.pending_outbound_reset.is_none()
                    && self.pending_telemetry.is_none()
                    && self.pending_datagrams.is_empty()
                    && self.pending_stream.is_none()
                {
                    self.active = Some((wire, 0));
                    self.active_datagram_enqueued_at = None;
                } else if self
                    .pending_stream
                    .as_ref()
                    .is_some_and(|buf| buf.first().copied() == Some(OP_STREAM_NEW))
                {
                    // Never let an append overwrite an unstarted StreamNew header.
                    self.evicted_count += 1;
                } else if self.pending_stream.replace(wire).is_some() {
                    self.evicted_count += 1;
                }
            }
            DataFrame::Datagram(_) => match self.datagram_policy {
                DatagramQueuePolicy::LatestWins => {
                    if self.active.is_none()
                        && self.pending_reset.is_none()
                        && self.pending_outbound_reset.is_none()
                        && self.pending_telemetry.is_none()
                        && self.pending_datagrams.is_empty()
                        && self.pending_stream.is_none()
                    {
                        self.active = Some((wire, 0));
                        self.active_datagram_enqueued_at = None;
                    } else {
                        if !self.pending_datagrams.is_empty() {
                            self.pending_datagrams.clear();
                            self.evicted_count += 1;
                        }
                        self.pending_datagrams.push_back((wire, now));
                    }
                }
                DatagramQueuePolicy::BoundedFifo { cap, .. } => {
                    self.expire_stale_datagrams(now);
                    let limit = cap.max(1);
                    while self.pending_datagrams.len() >= limit {
                        self.pending_datagrams.pop_front();
                        self.evicted_count += 1;
                    }
                    self.pending_datagrams.push_back((wire, now));
                }
            },
        }
        Ok(())
    }

    fn promote_next(&mut self, now: Instant) -> bool {
        if self.active.is_some() {
            return true;
        }
        if let Some(reset) = self.pending_reset.take() {
            self.active = Some((reset, 0));
            self.active_datagram_enqueued_at = None;
            return true;
        }
        if let Some(out_reset) = self.pending_outbound_reset.take() {
            self.active = Some((out_reset, 0));
            self.active_datagram_enqueued_at = None;
            return true;
        }
        if let Some(telem) = self.pending_telemetry.take() {
            self.active = Some((telem, 0));
            self.active_datagram_enqueued_at = None;
            return true;
        }
        self.expire_stale_datagrams(now);
        let take_dgram = match (
            !self.pending_datagrams.is_empty(),
            self.pending_stream.is_some(),
        ) {
            (true, true) => !self.last_promoted_datagram,
            (true, false) => true,
            (false, true) => false,
            (false, false) => return false,
        };
        if take_dgram {
            self.last_promoted_datagram = true;
            if let Some((wire, enqueued_at)) = self.pending_datagrams.pop_front() {
                self.active = Some((wire, 0));
                self.active_datagram_enqueued_at = matches!(
                    self.datagram_policy,
                    DatagramQueuePolicy::BoundedFifo { .. }
                )
                .then_some(enqueued_at);
            }
        } else {
            self.last_promoted_datagram = false;
            self.active = self.pending_stream.take().map(|b| (b, 0));
            self.active_datagram_enqueued_at = None;
        }
        self.active.is_some()
    }

    /// Flush as many bytes as `write_fn` accepts non-blockingly at `Instant::now()`.
    /// Returns `Ok(true)` when completely drained, `Ok(false)` on `WouldBlock`.
    pub fn flush_with<F>(&mut self, write_fn: F) -> io::Result<bool>
    where
        F: FnMut(&[u8]) -> io::Result<usize>,
    {
        self.flush_with_at(Instant::now(), write_fn)
    }

    /// Flush as many bytes as `write_fn` accepts non-blockingly using timestamp `now`
    /// for [`DatagramQueuePolicy::BoundedFifo`] staleness checks.
    /// Returns `Ok(true)` when completely drained, `Ok(false)` on `WouldBlock`.
    pub fn flush_with_at<F>(&mut self, now: Instant, mut write_fn: F) -> io::Result<bool>
    where
        F: FnMut(&[u8]) -> io::Result<usize>,
    {
        self.expire_stale_datagrams(now);
        loop {
            let prev_last_promoted = self.last_promoted_datagram;
            if !self.promote_next(now) {
                return Ok(true);
            }
            let Some((bytes, offset)) = self.active.as_mut() else {
                unreachable!("active populated by promote_next");
            };
            while *offset < bytes.len() {
                match write_fn(&bytes[*offset..]) {
                    Ok(0) => {
                        return Err(io::Error::new(
                            io::ErrorKind::WriteZero,
                            "data_fd write returned 0 bytes",
                        ));
                    }
                    Ok(n) => *offset += n,
                    Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                    Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                        // If a BoundedFifo datagram hit WouldBlock before a single byte
                        // entered the socket (`offset == 0`), return it to the FIFO head
                        // with its original timestamp so `max_age` and `cap` stay exact
                        // without ever touching a partially written (`offset > 0`) frame.
                        if *offset == 0
                            && let Some(enqueued_at) = self.active_datagram_enqueued_at.take()
                            && let Some((wire, _)) = self.active.take()
                        {
                            self.pending_datagrams.push_front((wire, enqueued_at));
                            self.last_promoted_datagram = prev_last_promoted;
                        }
                        return Ok(false);
                    }
                    Err(e) => return Err(e),
                }
            }
            self.active = None;
            self.active_datagram_enqueued_at = None;
        }
    }

    /// Flush as many bytes as a generic non-blocking [`Write`] accepts.
    /// Returns `Ok(true)` when completely drained, `Ok(false)` on `WouldBlock`.
    pub fn flush<W: Write>(&mut self, writer: &mut W) -> io::Result<bool> {
        self.flush_with(|slice| writer.write(slice))
    }

    /// Flush as many bytes as a generic non-blocking [`Write`] accepts at timestamp `now`.
    /// Returns `Ok(true)` when completely drained, `Ok(false)` on `WouldBlock`.
    pub fn flush_at<W: Write>(&mut self, now: Instant, writer: &mut W) -> io::Result<bool> {
        self.flush_with_at(now, |slice| writer.write(slice))
    }
}

/// Result of attempting to read one complete [`DataFrame`] non-blockingly.
#[derive(Debug, PartialEq, Eq)]
pub enum DataFrameReadStep {
    Frame(DataFrame),
    WouldBlock,
    Eof,
}

/// Pure-`std` incremental non-blocking [`DataFrame`] reader usable with both
/// blocking/non-blocking `std` sockets and async `tokio` `try_io` closures.
#[derive(Debug, Default)]
pub struct DataFrameReader {
    hdr: [u8; DATA_FRAME_HEADER_LEN],
    hdr_off: usize,
    payload: Vec<u8>,
    payload_off: usize,
    reading_payload: bool,
}

impl DataFrameReader {
    #[must_use]
    pub const fn new() -> Self {
        Self {
            hdr: [0u8; DATA_FRAME_HEADER_LEN],
            hdr_off: 0,
            payload: Vec::new(),
            payload_off: 0,
            reading_payload: false,
        }
    }

    /// Attempt to read at most one complete [`DataFrame`] using `read_fn`.
    pub fn try_read_with<F>(&mut self, mut read_fn: F) -> io::Result<DataFrameReadStep>
    where
        F: FnMut(&mut [u8]) -> io::Result<usize>,
    {
        if !self.reading_payload {
            while self.hdr_off < DATA_FRAME_HEADER_LEN {
                let dst = &mut self.hdr[self.hdr_off..];
                match read_fn(dst) {
                    Ok(0) => {
                        if self.hdr_off == 0 {
                            return Ok(DataFrameReadStep::Eof);
                        }
                        return Err(io::Error::new(
                            io::ErrorKind::UnexpectedEof,
                            "data_fd closed mid-header",
                        ));
                    }
                    Ok(n) => self.hdr_off += n,
                    Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                    Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                        return Ok(DataFrameReadStep::WouldBlock);
                    }
                    Err(e) => return Err(e),
                }
            }
            let len = u32::from_le_bytes(self.hdr[1..5].try_into().expect("4 bytes")) as usize;
            if len > MAX_DATA_FRAME_PAYLOAD {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    DataFrameError::PayloadTooLarge(len),
                ));
            }
            self.payload = vec![0u8; len];
            self.payload_off = 0;
            self.reading_payload = true;
        }

        while self.payload_off < self.payload.len() {
            let dst = &mut self.payload[self.payload_off..];
            match read_fn(dst) {
                Ok(0) => {
                    return Err(io::Error::new(
                        io::ErrorKind::UnexpectedEof,
                        "data_fd closed mid-payload",
                    ));
                }
                Ok(n) => self.payload_off += n,
                Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                    return Ok(DataFrameReadStep::WouldBlock);
                }
                Err(e) => return Err(e),
            }
        }

        let op = self.hdr[0];
        let payload = std::mem::take(&mut self.payload);
        self.hdr_off = 0;
        self.payload_off = 0;
        self.reading_payload = false;

        let frame = DataFrame::decode_owned_payload(op, payload)
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
        Ok(DataFrameReadStep::Frame(frame))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn all_five_ops_roundtrip_and_invalid_reset_direction_is_rejected() {
        let telem = PathTelemetry {
            srtt_us: 4_200,
            cwnd_bytes: 131_072,
            lost_packets: 3,
            max_datagram_payload: 1200,
            tx_queue_age_ms: 55,
            flags: TELEMETRY_FLAG_STALLED_50MS | TELEMETRY_FLAG_CONGESTED,
            pacing_rate_kbps: 24_000,
        };
        assert!(telem.is_stalled_50ms());
        assert!(telem.is_congested());

        let frames = [
            DataFrame::Datagram(b"hello".to_vec()),
            DataFrame::StreamNew(b"gop0".to_vec()),
            DataFrame::StreamAppend(b"au1".to_vec()),
            DataFrame::StreamReset {
                direction: ResetDirection::Inbound,
                error_code: 7,
            },
            DataFrame::PathTelemetry(telem),
        ];
        let mut wire = Vec::new();
        for f in &frames {
            write_data_frame(&mut wire, f).expect("write");
        }
        let mut cursor = io::Cursor::new(wire);
        for want in &frames {
            let got = read_data_frame(&mut cursor).expect("read");
            assert_eq!(&got, want);
        }

        // Invalid direction selector (e.g. a media GOP ID = 42) must fail closed on decode.
        let mut bad = Vec::new();
        bad.extend_from_slice(&42u32.to_le_bytes());
        bad.extend_from_slice(&1u32.to_le_bytes());
        assert_eq!(
            DataFrame::decode_payload(OP_STREAM_RESET, &bad),
            Err(DataFrameError::InvalidResetDirection(42))
        );
    }

    #[test]
    fn outbox_preserves_mid_write_frame_and_orders_reset_before_new_stream() {
        struct ShortWriter {
            buf: Vec<u8>,
            budget: usize,
        }
        impl Write for ShortWriter {
            fn write(&mut self, data: &[u8]) -> io::Result<usize> {
                if self.budget == 0 {
                    return Err(io::Error::new(io::ErrorKind::WouldBlock, "full"));
                }
                let n = data.len().min(self.budget);
                self.buf.extend_from_slice(&data[..n]);
                self.budget -= n;
                Ok(n)
            }
            fn flush(&mut self) -> io::Result<()> {
                Ok(())
            }
        }

        let mut outbox = DataFrameOutbox::new();
        outbox.push(&DataFrame::StreamNew(vec![0xAA; 16])).unwrap();

        // Write 3 bytes of the active frame, then hit WouldBlock.
        let mut w = ShortWriter {
            buf: Vec::new(),
            budget: 3,
        };
        assert!(!outbox.flush(&mut w).unwrap());

        // Queue reset + superseding StreamNew + datagram while active frame is mid-write.
        outbox
            .push(&DataFrame::StreamReset {
                direction: ResetDirection::Inbound,
                error_code: 1,
            })
            .unwrap();
        outbox
            .push(&DataFrame::StreamNew(b"fresh".to_vec()))
            .unwrap();
        outbox
            .push(&DataFrame::Datagram(b"audio".to_vec()))
            .unwrap();

        // Drain everything and verify exact frame integrity + ordering.
        w.budget = 1024;
        assert!(outbox.flush(&mut w).unwrap());
        let mut cursor = io::Cursor::new(w.buf);
        assert_eq!(
            read_data_frame(&mut cursor).unwrap(),
            DataFrame::StreamNew(vec![0xAA; 16])
        );
        assert_eq!(
            read_data_frame(&mut cursor).unwrap(),
            DataFrame::StreamReset {
                direction: ResetDirection::Inbound,
                error_code: 1,
            }
        );
        assert_eq!(
            read_data_frame(&mut cursor).unwrap(),
            DataFrame::Datagram(b"audio".to_vec())
        );
        assert_eq!(
            read_data_frame(&mut cursor).unwrap(),
            DataFrame::StreamNew(b"fresh".to_vec())
        );
    }

    #[test]
    fn stream_reset_golden_wire_bytes_pin_direction_and_error_code() {
        let frame = DataFrame::StreamReset {
            direction: ResetDirection::Inbound,
            error_code: 7,
        };
        let wire = frame.encode_wire().unwrap();
        assert_eq!(
            wire,
            vec![
                0x04, // DataFrameOp::StreamReset
                0x08, 0x00, 0x00, 0x00, // len = 8 LE
                0x01, 0x00, 0x00, 0x00, // direction = ResetDirection::Inbound (1) LE
                0x07, 0x00, 0x00, 0x00, // error_code = 7 LE
            ]
        );
        let mut cursor = io::Cursor::new(&wire);
        assert_eq!(read_data_frame(&mut cursor).unwrap(), frame);
    }

    #[test]
    fn data_frame_reader_handles_partial_header_partial_payload_and_oversize() {
        let wire = DataFrame::Datagram(b"hello-world".to_vec())
            .encode_wire()
            .unwrap();

        // Feed 1 byte at a time across both header and payload boundaries.
        let mut reader = DataFrameReader::new();
        let mut pos = 0usize;
        let mut decoded = None;
        while pos < wire.len() {
            let byte = wire[pos];
            pos += 1;
            let mut fed = false;
            match reader.try_read_with(|dst| {
                if fed {
                    Err(io::Error::new(io::ErrorKind::WouldBlock, "wait"))
                } else {
                    fed = true;
                    dst[0] = byte;
                    Ok(1)
                }
            }) {
                Ok(DataFrameReadStep::Frame(f)) => {
                    decoded = Some(f);
                    break;
                }
                Ok(DataFrameReadStep::WouldBlock) => {}
                other => panic!("unexpected decode step at byte {pos}: {other:?}"),
            }
        }
        assert_eq!(decoded, Some(DataFrame::Datagram(b"hello-world".to_vec())));

        // Clean EOF at frame boundary returns Eof; mid-header EOF returns UnexpectedEof.
        assert_eq!(
            reader.try_read_with(|_| Ok(0)).unwrap(),
            DataFrameReadStep::Eof
        );
        let mut mid = DataFrameReader::new();
        let mut sent_one = false;
        let err = mid
            .try_read_with(|dst| {
                if !sent_one {
                    sent_one = true;
                    dst[0] = DataFrameOp::Datagram as u8;
                    Ok(1)
                } else {
                    Ok(0)
                }
            })
            .expect_err("mid-header EOF must fail");
        assert_eq!(err.kind(), io::ErrorKind::UnexpectedEof);

        // Oversize frame must be rejected cleanly with InvalidData / PayloadTooLarge.
        let bad_hdr = [
            DataFrameOp::Datagram as u8,
            0xFF,
            0xFF,
            0xFF,
            0x7F, // huge u32 len
        ];
        let mut off = 0usize;
        let mut ov = DataFrameReader::new();
        let err = ov
            .try_read_with(|dst| {
                let n = dst.len().min(bad_hdr.len() - off);
                dst[..n].copy_from_slice(&bad_hdr[off..off + n]);
                off += n;
                Ok(n)
            })
            .expect_err("oversize must fail");
        assert_eq!(err.kind(), io::ErrorKind::InvalidData);
        assert!(err.to_string().contains("exceeds max"), "{err}");
    }

    #[test]
    fn factored_path_telemetry_bitfields_roundtrip_boundaries_and_legacy_compat() {
        // Verify disjoint bitfield layout covering all 32 bits with zero overlap.
        let masks = [
            TELEMETRY_LEGACY_FLAGS_MASK,
            TELEMETRY_FLAG_HAS_FACTORED,
            TELEMETRY_QUEUE_DELAY_MASK,
            TELEMETRY_LOSS_PERMILLE_MASK,
            TELEMETRY_CC_EVENTS_MASK,
        ];
        for i in 0..masks.len() {
            for j in (i + 1)..masks.len() {
                assert_eq!(masks[i] & masks[j], 0, "masks {i} and {j} overlap");
            }
        }
        assert_eq!(masks.into_iter().fold(0u32, |a, b| a | b), u32::MAX);

        // Legacy emitter (bit 3 clear): returns None for factored metrics, bits 0..=2 intact.
        let legacy = PathTelemetry {
            srtt_us: 8_000,
            cwnd_bytes: 65_536,
            lost_packets: 1,
            max_datagram_payload: 1_200,
            tx_queue_age_ms: 52,
            flags: TELEMETRY_FLAG_STALLED_50MS
                | TELEMETRY_FLAG_CONGESTED
                | TELEMETRY_FLAG_MTU_CHANGED,
            pacing_rate_kbps: 16_000,
        };
        assert!(!legacy.has_factored_metrics());
        assert_eq!(legacy.factored_metrics(), None);
        assert_eq!(legacy.queue_delay_ms(), None);
        assert_eq!(legacy.loss_permille(), None);
        assert_eq!(legacy.cc_events_delta(), None);
        assert!(legacy.is_stalled_50ms());
        assert!(legacy.is_congested());
        let raw_legacy = legacy.to_bytes();
        assert_eq!(raw_legacy.len(), PATH_TELEMETRY_WIRE_LEN);
        assert_eq!(PathTelemetry::from_bytes(&raw_legacy).unwrap(), legacy);

        // Round-trip 0, typical, max boundary, and saturation across every legacy-bit combo.
        let cases = [
            (
                FactoredPathMetrics {
                    queue_delay_ms: 0,
                    loss_permille: 0,
                    cc_events_delta: 0,
                },
                FactoredPathMetrics {
                    queue_delay_ms: 0,
                    loss_permille: 0,
                    cc_events_delta: 0,
                },
            ),
            (
                FactoredPathMetrics {
                    queue_delay_ms: 17,
                    loss_permille: 25,
                    cc_events_delta: 3,
                },
                FactoredPathMetrics {
                    queue_delay_ms: 17,
                    loss_permille: 25,
                    cc_events_delta: 3,
                },
            ),
            (
                FactoredPathMetrics {
                    queue_delay_ms: TELEMETRY_QUEUE_DELAY_MAX,
                    loss_permille: TELEMETRY_LOSS_PERMILLE_MAX,
                    cc_events_delta: TELEMETRY_CC_EVENTS_MAX,
                },
                FactoredPathMetrics {
                    queue_delay_ms: 1023,
                    loss_permille: 1000,
                    cc_events_delta: 255,
                },
            ),
            (
                FactoredPathMetrics {
                    queue_delay_ms: 5_000,
                    loss_permille: 9_999,
                    cc_events_delta: 255,
                },
                FactoredPathMetrics {
                    queue_delay_ms: 1023,
                    loss_permille: 1000,
                    cc_events_delta: 255,
                },
            ),
        ];

        for legacy_bits in 0..=TELEMETRY_LEGACY_FLAGS_MASK {
            for (input, expected) in cases {
                let mut t = PathTelemetry {
                    srtt_us: 12_345,
                    cwnd_bytes: 98_304,
                    lost_packets: 7,
                    max_datagram_payload: 1_380,
                    tx_queue_age_ms: 12,
                    flags: legacy_bits,
                    pacing_rate_kbps: 20_000,
                };
                t.set_factored_metrics(input);
                assert_eq!(t.flags & TELEMETRY_LEGACY_FLAGS_MASK, legacy_bits);
                assert!(t.has_factored_metrics());
                assert_eq!(t.factored_metrics(), Some(expected));
                assert_eq!(t.queue_delay_ms(), Some(expected.queue_delay_ms));
                assert_eq!(t.loss_permille(), Some(expected.loss_permille));
                assert_eq!(t.cc_events_delta(), Some(expected.cc_events_delta));
                assert_eq!(t.with_factored_metrics(input), t);

                // Verify exact 24-byte wire round-trip through DataFrame framing.
                let mut wire = Vec::new();
                write_data_frame(&mut wire, &DataFrame::PathTelemetry(t)).unwrap();
                assert_eq!(wire.len(), DATA_FRAME_HEADER_LEN + PATH_TELEMETRY_WIRE_LEN);
                let mut cur = io::Cursor::new(wire);
                let decoded = read_data_frame(&mut cur).unwrap();
                assert_eq!(decoded, DataFrame::PathTelemetry(t));
            }
        }

        // Raw corrupt loss bits (`1023` in bits 14..=23) clamp safely to `1000` on unpack.
        let corrupt_flags = TELEMETRY_FLAG_HAS_FACTORED | (0x3FF << TELEMETRY_LOSS_PERMILLE_SHIFT);
        assert_eq!(
            FactoredPathMetrics::unpack_flags(corrupt_flags)
                .unwrap()
                .loss_permille,
            TELEMETRY_LOSS_PERMILLE_MAX
        );
    }

    #[test]
    fn bounded_fifo_outbox_preserves_32_datagrams_expires_stale_and_protects_partial_write() {
        struct ShortWriter {
            buf: Vec<u8>,
            budget: usize,
        }
        impl Write for ShortWriter {
            fn write(&mut self, data: &[u8]) -> io::Result<usize> {
                if self.budget == 0 {
                    return Err(io::Error::new(io::ErrorKind::WouldBlock, "full"));
                }
                let n = data.len().min(self.budget);
                self.buf.extend_from_slice(&data[..n]);
                self.budget -= n;
                Ok(n)
            }
            fn flush(&mut self) -> io::Result<()> {
                Ok(())
            }
        }

        let t0 = Instant::now();
        let policy = DatagramQueuePolicy::BoundedFifo {
            cap: DEFAULT_RT_DATAGRAM_FIFO_CAP,
            max_age: DEFAULT_RT_DATAGRAM_MAX_AGE,
        };

        // 1. All 32 sequential datagrams survive WouldBlock with 0 evictions in exact FIFO order.
        let mut outbox = DataFrameOutbox::with_datagram_policy(policy);
        for i in 0..32u8 {
            outbox
                .push_at(&DataFrame::Datagram(vec![i; 48]), t0)
                .unwrap();
        }
        assert_eq!(outbox.pending_datagram_len(), 32);
        assert!(outbox.is_datagram_queue_full());
        assert_eq!(outbox.evicted_count(), 0);

        let mut w = ShortWriter {
            buf: Vec::new(),
            budget: 0,
        };
        assert!(!outbox.flush_at(t0, &mut w).unwrap());
        assert_eq!(outbox.pending_datagram_len(), 32);
        assert_eq!(outbox.evicted_count(), 0);

        w.budget = usize::MAX;
        assert!(
            outbox
                .flush_at(t0 + Duration::from_millis(5), &mut w)
                .unwrap()
        );
        assert!(!outbox.has_pending());
        let mut cur = io::Cursor::new(w.buf);
        for i in 0..32u8 {
            assert_eq!(
                read_data_frame(&mut cur).unwrap(),
                DataFrame::Datagram(vec![i; 48])
            );
        }

        // 2. Active partial write is NEVER corrupted when FIFO hits cap (33rd drops oldest pending).
        let mut outbox2 = DataFrameOutbox::with_datagram_policy(policy);
        outbox2
            .push_at(&DataFrame::Datagram(vec![0xFF; 20]), t0)
            .unwrap();
        let mut w2 = ShortWriter {
            buf: Vec::new(),
            budget: 3,
        };
        assert!(!outbox2.flush_at(t0, &mut w2).unwrap());
        assert_eq!(w2.buf.len(), 3);

        for i in 1..=32u8 {
            outbox2
                .push_at(&DataFrame::Datagram(vec![i; 12]), t0)
                .unwrap();
        }
        assert_eq!(outbox2.evicted_count(), 0);
        assert!(outbox2.is_datagram_queue_full());
        // 33rd pending frame evicts pending frame #1, leaving active 0xFF frame untouched.
        outbox2
            .push_at(&DataFrame::Datagram(vec![33u8; 12]), t0)
            .unwrap();
        assert_eq!(outbox2.evicted_count(), 1);

        w2.budget = usize::MAX;
        assert!(outbox2.flush_at(t0, &mut w2).unwrap());
        let mut cur2 = io::Cursor::new(w2.buf);
        assert_eq!(
            read_data_frame(&mut cur2).unwrap(),
            DataFrame::Datagram(vec![0xFF; 20])
        );
        for i in 2..=33u8 {
            assert_eq!(
                read_data_frame(&mut cur2).unwrap(),
                DataFrame::Datagram(vec![i; 12])
            );
        }

        // 3. Stale frames > max_age expire without corrupting a mid-write active frame.
        let mut outbox3 = DataFrameOutbox::with_datagram_policy(policy);
        outbox3
            .push_at(&DataFrame::Datagram(b"active-mid".to_vec()), t0)
            .unwrap();
        let mut w3 = ShortWriter {
            buf: Vec::new(),
            budget: 4,
        };
        assert!(!outbox3.flush_at(t0, &mut w3).unwrap());
        outbox3
            .push_at(&DataFrame::Datagram(b"stale-1".to_vec()), t0)
            .unwrap();
        outbox3
            .push_at(
                &DataFrame::Datagram(b"stale-2".to_vec()),
                t0 + Duration::from_millis(2),
            )
            .unwrap();
        let t_late = t0 + Duration::from_millis(28);
        outbox3
            .push_at(&DataFrame::Datagram(b"fresh-3".to_vec()), t_late)
            .unwrap();
        assert_eq!(outbox3.evicted_count(), 2);

        w3.budget = usize::MAX;
        assert!(outbox3.flush_at(t_late, &mut w3).unwrap());
        let mut cur3 = io::Cursor::new(w3.buf);
        assert_eq!(
            read_data_frame(&mut cur3).unwrap(),
            DataFrame::Datagram(b"active-mid".to_vec())
        );
        assert_eq!(
            read_data_frame(&mut cur3).unwrap(),
            DataFrame::Datagram(b"fresh-3".to_vec())
        );
        assert_eq!(cur3.position() as usize, cur3.get_ref().len());

        // 4. Unstarted datagram that hit WouldBlock at offset 0 expires cleanly when > max_age.
        let mut outbox4 = DataFrameOutbox::with_datagram_policy(policy);
        outbox4
            .push_at(&DataFrame::Datagram(b"unstarted-stale".to_vec()), t0)
            .unwrap();
        let mut w4 = ShortWriter {
            buf: Vec::new(),
            budget: 0,
        };
        assert!(!outbox4.flush_at(t0, &mut w4).unwrap());
        w4.budget = usize::MAX;
        assert!(
            outbox4
                .flush_at(t0 + Duration::from_millis(30), &mut w4)
                .unwrap()
        );
        assert_eq!(outbox4.evicted_count(), 1);
        assert!(w4.buf.is_empty());

        // 5. LatestWins (default, scene://) still evicts old datagrams identically.
        let mut lw = DataFrameOutbox::new();
        assert!(!lw.is_datagram_queue_full());
        lw.push_at(&DataFrame::Datagram(b"s0".to_vec()), t0)
            .unwrap();
        lw.push_at(&DataFrame::Datagram(b"s1".to_vec()), t0)
            .unwrap();
        lw.push_at(&DataFrame::Datagram(b"s2".to_vec()), t0)
            .unwrap();
        lw.push_at(&DataFrame::Datagram(b"s3".to_vec()), t0)
            .unwrap();
        assert!(!lw.is_datagram_queue_full());
        assert_eq!(lw.evicted_count(), 2);
        let mut w_lw = ShortWriter {
            buf: Vec::new(),
            budget: usize::MAX,
        };
        assert!(lw.flush_at(t0, &mut w_lw).unwrap());
        let mut cur_lw = io::Cursor::new(w_lw.buf);
        assert_eq!(
            read_data_frame(&mut cur_lw).unwrap(),
            DataFrame::Datagram(b"s0".to_vec())
        );
        assert_eq!(
            read_data_frame(&mut cur_lw).unwrap(),
            DataFrame::Datagram(b"s3".to_vec())
        );
        assert_eq!(cur_lw.position() as usize, cur_lw.get_ref().len());
    }

    #[test]
    fn decode_owned_payload_avoids_copy_and_vectored_write_handles_partial_writes() {
        // Counterfactual check: decode_owned_payload must transfer the exact Vec buffer
        // without allocating or copying a second buffer.
        for (op, expect_kind) in [
            (OP_DATAGRAM, DataFrameOp::Datagram),
            (OP_STREAM_NEW, DataFrameOp::StreamNew),
            (OP_STREAM_APPEND, DataFrameOp::StreamAppend),
        ] {
            let payload = vec![0x5A; 128];
            let ptr = payload.as_ptr();
            let frame = DataFrame::decode_owned_payload(op, payload).unwrap();
            assert_eq!(frame.op(), expect_kind);
            let out_ptr = match &frame {
                DataFrame::Datagram(p) | DataFrame::StreamNew(p) | DataFrame::StreamAppend(p) => {
                    p.as_ptr()
                }
                _ => unreachable!(),
            };
            assert_eq!(
                out_ptr, ptr,
                "decode_owned_payload must move Vec without copying"
            );
        }

        // Verify vectored write_data_frame survives partial writes across the 5-byte header seam
        // (including empty payload and non-empty payload).
        struct TinyChunkWriter {
            max_chunk: usize,
            out: Vec<u8>,
        }
        impl Write for TinyChunkWriter {
            fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
                let n = buf.len().min(self.max_chunk);
                self.out.extend_from_slice(&buf[..n]);
                Ok(n)
            }
            fn write_vectored(&mut self, bufs: &[IoSlice<'_>]) -> io::Result<usize> {
                let mut left = self.max_chunk;
                let mut written = 0;
                for slice in bufs {
                    if left == 0 {
                        break;
                    }
                    let n = slice.len().min(left);
                    self.out.extend_from_slice(&slice[..n]);
                    left -= n;
                    written += n;
                }
                Ok(written)
            }
            fn flush(&mut self) -> io::Result<()> {
                Ok(())
            }
        }

        let frames = [
            DataFrame::Datagram(Vec::new()),
            DataFrame::Datagram(b"opus-2.5ms-frame".to_vec()),
            DataFrame::StreamNew(vec![0xCC; 37]),
            DataFrame::StreamAppend(vec![0xDD; 19]),
        ];
        for max_chunk in [1usize, 3, 7, 64] {
            let mut w = TinyChunkWriter {
                max_chunk,
                out: Vec::new(),
            };
            for f in &frames {
                write_data_frame(&mut w, f).unwrap();
            }
            let mut cur = io::Cursor::new(w.out);
            for want in &frames {
                assert_eq!(&read_data_frame(&mut cur).unwrap(), want);
            }
        }
    }
}
