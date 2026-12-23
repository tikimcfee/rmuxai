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

use std::fmt;
use std::io::{self, Read, Write};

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
/// - `16..20`: `flags: u32` — [`TELEMETRY_FLAG_STALLED_50MS`] / [`TELEMETRY_FLAG_CONGESTED`] /
///   [`TELEMETRY_FLAG_MTU_CHANGED`].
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
            DataFrameOp::StreamReset => {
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
            DataFrameOp::PathTelemetry => {
                PathTelemetry::from_bytes(payload).map(Self::PathTelemetry)
            }
        }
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

/// Write one [`DataFrame`] completely to a blocking writer.
pub fn write_data_frame<W: Write>(writer: &mut W, frame: &DataFrame) -> io::Result<()> {
    let wire = frame
        .encode_wire()
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e))?;
    writer.write_all(&wire)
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
    DataFrame::decode_payload(op, &payload)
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

/// Non-blocking `I10` `1+1` partial-write outbox for `data_fd` (`SOCK_STREAM` socketpair).
///
/// Invariants:
/// 1. At most **1 in-progress frame** (`active`) is currently mid-write; it is NEVER truncated or
///    evicted once its first byte has entered the kernel socket buffer. Promoted `OP_STREAM_RESET`,
///    `OP_PATH_TELEMETRY`, and `OP_DATAGRAM` frames at `offset == 0` are NEVER evicted by stream
///    control operations.
/// 2. Uni-stream (`pending_stream`) and datagram (`pending_datagram`) lanes each have their own
///    1-slot pending buffer so pushing a datagram can NEVER overwrite a queued `StreamNew` /
///    `StreamAppend` frame (and vice versa).
/// 3. `0x04 STREAM_RESET` (`pending_reset` / `pending_outbound_reset`) is queued in its own slot
///    and emitted strictly AFTER `active` finishes and strictly BEFORE any subsequent
///    `pending_stream` frame — never injected mid-frame.
/// 4. `0x05 PATH_TELEMETRY` (`pending_telemetry`) keeps only the latest piggybacked snapshot in
///    its own 29-byte slot so telemetry never evicts a queued media/state frame and vice versa.
#[derive(Debug, Default)]
pub struct DataFrameOutbox {
    active: Option<(Vec<u8>, usize)>,
    pending_reset: Option<Vec<u8>>,
    pending_outbound_reset: Option<Vec<u8>>,
    pending_telemetry: Option<Vec<u8>>,
    pending_datagram: Option<Vec<u8>>,
    pending_stream: Option<Vec<u8>>,
    last_promoted_datagram: bool,
    evicted_count: u64,
}

impl DataFrameOutbox {
    /// Create an empty `1+1` outbox.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            active: None,
            pending_reset: None,
            pending_outbound_reset: None,
            pending_telemetry: None,
            pending_datagram: None,
            pending_stream: None,
            last_promoted_datagram: false,
            evicted_count: 0,
        }
    }

    /// Number of unstarted pending frames replaced before writing began.
    #[must_use]
    pub const fn evicted_count(&self) -> u64 {
        self.evicted_count
    }

    /// Whether any bytes remain to flush.
    #[must_use]
    pub fn has_pending(&self) -> bool {
        self.active.is_some()
            || self.pending_reset.is_some()
            || self.pending_outbound_reset.is_some()
            || self.pending_telemetry.is_some()
            || self.pending_datagram.is_some()
            || self.pending_stream.is_some()
    }

    /// Whether the evictable uni-stream data slot (`pending_stream`) is currently empty.
    #[must_use]
    pub fn pending_data_is_empty(&self) -> bool {
        self.pending_stream.is_none()
    }

    fn active_is_evictable_stream_frame(&self) -> bool {
        self.active.as_ref().is_some_and(|(buf, off)| {
            *off == 0 && matches!(buf.first().copied(), Some(OP_STREAM_NEW | OP_STREAM_APPEND))
        })
    }

    /// Enqueue a [`DataFrame`] following the `I10` `1+1` partial-write contract.
    pub fn push(&mut self, frame: &DataFrame) -> Result<(), DataFrameError> {
        let wire = frame.encode_wire()?;
        match frame {
            DataFrame::StreamReset { direction, .. } => {
                if *direction == ResetDirection::Outbound {
                    self.pending_outbound_reset = Some(wire);
                } else {
                    if self.active_is_evictable_stream_frame() {
                        self.active = None;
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
                    && self.pending_datagram.is_none()
                    && self.pending_stream.is_none()
                {
                    self.active = Some((wire, 0));
                } else {
                    self.pending_telemetry = Some(wire);
                }
            }
            DataFrame::StreamNew(_) => {
                if self.active_is_evictable_stream_frame() {
                    self.active = None;
                    self.evicted_count += 1;
                }
                if self.active.is_none()
                    && self.pending_reset.is_none()
                    && self.pending_outbound_reset.is_none()
                    && self.pending_telemetry.is_none()
                    && self.pending_datagram.is_none()
                {
                    if self.pending_stream.take().is_some() {
                        self.evicted_count += 1;
                    }
                    self.active = Some((wire, 0));
                } else if self.pending_stream.replace(wire).is_some() {
                    self.evicted_count += 1;
                }
            }
            DataFrame::StreamAppend(_) => {
                if self.active.is_none()
                    && self.pending_reset.is_none()
                    && self.pending_outbound_reset.is_none()
                    && self.pending_telemetry.is_none()
                    && self.pending_datagram.is_none()
                    && self.pending_stream.is_none()
                {
                    self.active = Some((wire, 0));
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
            DataFrame::Datagram(_) => {
                if self.active.is_none()
                    && self.pending_reset.is_none()
                    && self.pending_outbound_reset.is_none()
                    && self.pending_telemetry.is_none()
                    && self.pending_datagram.is_none()
                    && self.pending_stream.is_none()
                {
                    self.active = Some((wire, 0));
                } else if self.pending_datagram.replace(wire).is_some() {
                    self.evicted_count += 1;
                }
            }
        }
        Ok(())
    }

    fn promote_next(&mut self) -> bool {
        if self.active.is_some() {
            return true;
        }
        if let Some(reset) = self.pending_reset.take() {
            self.active = Some((reset, 0));
            return true;
        }
        if let Some(out_reset) = self.pending_outbound_reset.take() {
            self.active = Some((out_reset, 0));
            return true;
        }
        if let Some(telem) = self.pending_telemetry.take() {
            self.active = Some((telem, 0));
            return true;
        }
        let take_dgram = match (
            self.pending_datagram.is_some(),
            self.pending_stream.is_some(),
        ) {
            (true, true) => !self.last_promoted_datagram,
            (true, false) => true,
            (false, true) => false,
            (false, false) => return false,
        };
        if take_dgram {
            self.last_promoted_datagram = true;
            self.active = self.pending_datagram.take().map(|b| (b, 0));
        } else {
            self.last_promoted_datagram = false;
            self.active = self.pending_stream.take().map(|b| (b, 0));
        }
        self.active.is_some()
    }

    /// Flush as many bytes as `write_fn` accepts non-blockingly.
    /// Returns `Ok(true)` when completely drained, `Ok(false)` on `WouldBlock`.
    pub fn flush_with<F>(&mut self, mut write_fn: F) -> io::Result<bool>
    where
        F: FnMut(&[u8]) -> io::Result<usize>,
    {
        loop {
            if !self.promote_next() {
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
                    Err(e) if e.kind() == io::ErrorKind::WouldBlock => return Ok(false),
                    Err(e) => return Err(e),
                }
            }
            self.active = None;
        }
    }

    /// Flush as many bytes as a generic non-blocking [`Write`] accepts.
    /// Returns `Ok(true)` when completely drained, `Ok(false)` on `WouldBlock`.
    pub fn flush<W: Write>(&mut self, writer: &mut W) -> io::Result<bool> {
        self.flush_with(|slice| writer.write(slice))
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

        let frame = DataFrame::decode_payload(op, &payload)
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
}
