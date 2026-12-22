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

use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::fmt;
use std::io;
use std::net::Shutdown;
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd};
use std::os::unix::net::UnixStream;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};
use zenoh::Wait;
use zenoh::matching::MatchingListener;
use zenoh::pubsub::{Publisher, Subscriber};
use zenoh::qos::{CongestionControl, Priority};
use zenoh::query::ConsolidationMode;
use zenoh::sample::Sample;

use crate::client::{
    AliveToken, CallbackSubscription, Conn, DEFAULT_RPC_TIMEOUT, Msg, SubscribeKey,
};
use crate::contract::{
    MAX_STREAMS_PER_CALLER, MAX_STREAMS_PER_HOST, OP_STREAM, PROBE_REASON_MANUAL,
    PROBE_REASON_NETWORK, PROBE_REASON_WAKE, ProbeRequest, SERVES_DP, STREAM_CHUNK_MAX,
    STREAM_DIR_C2S, STREAM_DIR_S2C, STREAM_ERR_BAD_REQUEST, STREAM_ERR_BUS_DOWN,
    STREAM_ERR_HOST_OFFLINE, STREAM_ERR_LOCAL, STREAM_ERR_NO_HOST, STREAM_ERR_NOT_FOUND,
    STREAM_ERR_NOT_READY, STREAM_ERR_REFUSED, STREAM_ERR_TIMEOUT, STREAM_ERR_TOO_MANY,
    STREAM_WIN_THRESHOLD, STREAM_WINDOW, StreamCounts, StreamOpenReply, StreamOpenRequest,
    host_of_key, serves_dp_key, stream_open_caller_of, stream_token_parts, subject_alive,
    subject_local, subject_serves, subject_stream_data, subject_stream_open,
    subject_stream_open_any_caller, subject_stream_token, validate_host, validate_stream_id,
    validate_stream_service,
};
use crate::identity::{canonical_host, load_peers};
use crate::runtime::{CancelFn, Context, ContextError, block_on};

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

/// Maximum recently-deleted stream IDs remembered per caller by [`StreamTarget`]
/// to close the window where a caller crashes and its token `DELETE` arrives
/// before its `stream/open` query is registered without letting unrelated mesh
/// churn flush another caller's ring.
const RECENTLY_DELETED_PER_CALLER: usize = 64;
/// Maximum distinct callers tracked in [`StreamTarget`]'s deleted-token map.
const RECENTLY_DELETED_MAX_CALLERS: usize = 256;

/// Bounded event queue per `watch_links` subscriber; overflowing disconnects
/// the slow watcher so it can never block [`LinkTracker`].
const WATCH_LINKS_QUEUE_CAP: usize = 256;

/// Margin added to Zenoh's internal get timeout so our own [`Context`] deadline
/// decides first.
const OPEN_GET_TIMEOUT_MARGIN: Duration = Duration::from_secs(1);

/// Max `DATA` chunks read per pump loop iteration before re-checking inbound
/// writes and `WIN` credits, keeping bidirectional traffic responsive under flood.
const MAX_READ_CHUNKS_PER_TURN: usize = 4;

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

/// Machine-readable error code for `stream.sock` dial replies and remote
/// `stream/open` replies.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StreamErrorCode {
    NoHost,
    HostOffline,
    NotReady,
    Local,
    Refused,
    NotFound,
    TooMany,
    BusDown,
    Timeout,
    BadRequest,
}

impl StreamErrorCode {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::NoHost => STREAM_ERR_NO_HOST,
            Self::HostOffline => STREAM_ERR_HOST_OFFLINE,
            Self::NotReady => STREAM_ERR_NOT_READY,
            Self::Local => STREAM_ERR_LOCAL,
            Self::Refused => STREAM_ERR_REFUSED,
            Self::NotFound => STREAM_ERR_NOT_FOUND,
            Self::TooMany => STREAM_ERR_TOO_MANY,
            Self::BusDown => STREAM_ERR_BUS_DOWN,
            Self::Timeout => STREAM_ERR_TIMEOUT,
            Self::BadRequest => STREAM_ERR_BAD_REQUEST,
        }
    }

    pub fn parse(s: &str) -> Self {
        match s {
            STREAM_ERR_NO_HOST => Self::NoHost,
            STREAM_ERR_HOST_OFFLINE => Self::HostOffline,
            STREAM_ERR_NOT_READY => Self::NotReady,
            STREAM_ERR_LOCAL => Self::Local,
            STREAM_ERR_REFUSED => Self::Refused,
            STREAM_ERR_NOT_FOUND => Self::NotFound,
            STREAM_ERR_TOO_MANY => Self::TooMany,
            STREAM_ERR_BUS_DOWN => Self::BusDown,
            STREAM_ERR_TIMEOUT => Self::Timeout,
            STREAM_ERR_BAD_REQUEST => Self::BadRequest,
            _ => Self::Refused,
        }
    }
}

impl fmt::Display for StreamErrorCode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Structured failure returned when dialing or opening a bus byte stream.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{code}: {message}")]
pub struct StreamDialError {
    pub code: StreamErrorCode,
    pub message: String,
}

impl StreamDialError {
    pub fn new(code: StreamErrorCode, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
        }
    }

    pub fn to_open_reply(&self) -> StreamOpenReply {
        StreamOpenReply::err(self.code.as_str(), self.message.clone())
    }
}

/// One event emitted on the `watch_links` NDJSON stream.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "ev", rename_all = "snake_case")]
pub enum LinkFeedEvent {
    Bus {
        up: bool,
    },
    Link {
        host: String,
        up: bool,
        #[serde(skip_serializing_if = "Option::is_none")]
        reason: Option<String>,
        ver: u64,
    },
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

// ---------------------------------------------------------------------------
// Low-level non-blocking OS helpers (Linux + macOS, zero SIGPIPE)
// ---------------------------------------------------------------------------

fn nonblocking_pipe() -> io::Result<(OwnedFd, OwnedFd)> {
    let mut fds = [0 as libc::c_int; 2];
    // SAFETY: `fds` is a valid 2-int array.
    if unsafe { libc::pipe(fds.as_mut_ptr()) } != 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: both descriptors were freshly allocated by `pipe`.
    let rd = unsafe { OwnedFd::from_raw_fd(fds[0]) };
    let wr = unsafe { OwnedFd::from_raw_fd(fds[1]) };
    for fd in [rd.as_raw_fd(), wr.as_raw_fd()] {
        // SAFETY: `fd` is owned and open.
        let fl = unsafe { libc::fcntl(fd, libc::F_GETFL) };
        if fl < 0 {
            return Err(io::Error::last_os_error());
        }
        if unsafe { libc::fcntl(fd, libc::F_SETFL, fl | libc::O_NONBLOCK) } < 0 {
            return Err(io::Error::last_os_error());
        }
        let fd_fl = unsafe { libc::fcntl(fd, libc::F_GETFD) };
        if fd_fl < 0 {
            return Err(io::Error::last_os_error());
        }
        if unsafe { libc::fcntl(fd, libc::F_SETFD, fd_fl | libc::FD_CLOEXEC) } < 0 {
            return Err(io::Error::last_os_error());
        }
    }
    Ok((rd, wr))
}

fn drain_pipe(fd: libc::c_int) {
    let mut buf = [0u8; 64];
    loop {
        // SAFETY: reading from an open non-blocking pipe fd into a stack buffer.
        let n = unsafe { libc::read(fd, buf.as_mut_ptr().cast(), buf.len()) };
        if n <= 0 {
            break;
        }
    }
}

/// Configures `sock` non-blocking and installs `SO_NOSIGPIPE` on macOS.
/// Returns `Ok(true)` if macOS reports the peer already closed (`EINVAL` /
/// `ENOTCONN` / `EPIPE` on `setsockopt(SO_NOSIGPIPE)`), so the pump latches
/// `local_wr_shutdown` and `local_peer_closed` (avoiding `send()`/`SIGPIPE`)
/// while still draining any unread final bytes to EOF + `FIN`.
fn configure_local_socket(sock: &UnixStream) -> io::Result<bool> {
    sock.set_nonblocking(true)?;
    #[cfg(target_os = "macos")]
    {
        let on: libc::c_int = 1;
        // SAFETY: valid sockopt on owned UnixStream fd.
        let rc = unsafe {
            libc::setsockopt(
                sock.as_raw_fd(),
                libc::SOL_SOCKET,
                libc::SO_NOSIGPIPE,
                (&raw const on).cast(),
                std::mem::size_of::<libc::c_int>() as libc::socklen_t,
            )
        };
        if rc != 0 {
            let err = io::Error::last_os_error();
            if matches!(
                err.raw_os_error(),
                Some(libc::EINVAL | libc::ENOTCONN | libc::EPIPE)
            ) {
                return Ok(true);
            }
            return Err(err);
        }
    }
    Ok(false)
}

/// Non-blocking write on a `UnixStream` without ever triggering `SIGPIPE`.
fn send_nonblocking_nosigpipe(sock: &UnixStream, buf: &[u8]) -> io::Result<usize> {
    #[cfg(target_os = "linux")]
    let flags = libc::MSG_NOSIGNAL | libc::MSG_DONTWAIT;
    #[cfg(not(target_os = "linux"))]
    let flags = libc::MSG_DONTWAIT;
    // SAFETY: `sock` is an open connected socket fd and `buf` is valid for `buf.len()` bytes.
    let n = unsafe { libc::send(sock.as_raw_fd(), buf.as_ptr().cast(), buf.len(), flags) };
    if n < 0 {
        Err(io::Error::last_os_error())
    } else {
        Ok(n as usize)
    }
}

/// Non-blocking read on a `UnixStream`.
fn recv_nonblocking(sock: &UnixStream, buf: &mut [u8]) -> io::Result<usize> {
    // SAFETY: `sock` is an open socket fd and `buf` is valid for `buf.len()` writable bytes.
    let n = unsafe {
        libc::recv(
            sock.as_raw_fd(),
            buf.as_mut_ptr().cast(),
            buf.len(),
            libc::MSG_DONTWAIT,
        )
    };
    if n < 0 {
        Err(io::Error::last_os_error())
    } else {
        Ok(n as usize)
    }
}

/// Returns `true` when the local Unix peer has closed its read side (`close()`,
/// `SIGKILL`, or `shutdown(SHUT_RD)`), distinguishing a full peer close from a
/// write-side half-close (`shutdown(SHUT_WR)`) on both Linux and macOS.
fn is_local_peer_write_closed(sock: &UnixStream) -> bool {
    match send_nonblocking_nosigpipe(sock, &[]) {
        Ok(_) => false,
        Err(e) => matches!(
            e.kind(),
            io::ErrorKind::BrokenPipe | io::ErrorKind::ConnectionReset
        ),
    }
}

/// Coalesced non-blocking self-pipe sender that wakes a `poll(2)` / `kqueue(2)` loop.
#[derive(Clone)]
struct WakeSender {
    wr: Arc<OwnedFd>,
    pending: Arc<AtomicBool>,
}

impl WakeSender {
    fn wake(&self) {
        if !self.pending.swap(true, Ordering::SeqCst) {
            let b = [1u8];
            // SAFETY: non-blocking 1-byte write to owned pipe write end.
            let _ = unsafe { libc::write(self.wr.as_raw_fd(), b.as_ptr().cast(), 1) };
        }
    }

    /// Drains the wake pipe BEFORE clearing `pending` so a concurrent `wake()`
    /// can never write a byte that gets swallowed while leaving `pending` stuck
    /// `true` (M1). Callers MUST drain their event queue AFTER calling this and
    /// re-check [`WakeSender::is_pending`] before blocking in `poll`/`kevent`.
    fn drain_and_clear(&self, rd_fd: libc::c_int) {
        drain_pipe(rd_fd);
        self.pending.store(false, Ordering::SeqCst);
    }

    #[cfg(test)]
    fn drain_and_clear_with_hook(&self, rd_fd: libc::c_int, between: impl FnOnce()) {
        drain_pipe(rd_fd);
        between();
        self.pending.store(false, Ordering::SeqCst);
    }

    fn is_pending(&self) -> bool {
        self.pending.load(Ordering::SeqCst)
    }
}

fn wake_pipe() -> io::Result<(OwnedFd, WakeSender)> {
    let (rd, wr) = nonblocking_pipe()?;
    Ok((
        rd,
        WakeSender {
            wr: Arc::new(wr),
            pending: Arc::new(AtomicBool::new(false)),
        },
    ))
}

/// Cloneable handle used by liveliness watchers and server shutdown to abort
/// an active or in-flight stream immediately.
#[derive(Clone)]
struct StreamAbort {
    aborted: Arc<AtomicBool>,
    reason: Arc<Mutex<Option<&'static str>>>,
    cancel: CancelFn,
    wake: WakeSender,
}

impl StreamAbort {
    fn new(parent: &Context, wake: WakeSender) -> (Self, Context) {
        let (ctx, cancel) = Context::with_cancel(parent);
        (
            Self {
                aborted: Arc::new(AtomicBool::new(false)),
                reason: Arc::new(Mutex::new(None)),
                cancel,
                wake,
            },
            ctx,
        )
    }

    fn trigger(&self, why: &'static str) {
        {
            let mut r = self.reason.lock().unwrap_or_else(|e| e.into_inner());
            if r.is_none() {
                *r = Some(why);
            }
        }
        self.aborted.store(true, Ordering::SeqCst);
        self.cancel.cancel();
        self.wake.wake();
    }

    fn is_aborted(&self) -> bool {
        self.aborted.load(Ordering::SeqCst)
    }

    fn reason(&self) -> &'static str {
        self.reason
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .unwrap_or("aborted")
    }
}

// ---------------------------------------------------------------------------
// Per-stream RX state & Publisher matching watch
// ---------------------------------------------------------------------------

struct RxInner {
    expected_seq: u64,
    buffered_bytes: usize,
    data_queue: VecDeque<Vec<u8>>,
    max_win_acked: u64,
    remote_fin: bool,
    remote_rst: bool,
    protocol_err: Option<&'static str>,
    /// Optional `PubMatch` watch sender woken on `FIN` or `RST` so
    /// `PubMatch::wait_matched` cannot time out if Zenoh's async
    /// `MatchingListener` coalesces a fast `false -> true -> false` peer
    /// lifecycle into zero callbacks.
    peer_terminal_tx: Option<tokio::sync::watch::Sender<bool>>,
}

struct RxState {
    window_limit: u32,
    wake: WakeSender,
    inner: Mutex<RxInner>,
    /// Test-only seam to drop the next `N` inbound `WIN` frames and verify
    /// cumulative `WIN` heals on the next one (L3).
    #[cfg(test)]
    drop_next_wins: AtomicU64,
}

impl RxState {
    fn new(window_limit: u32, wake: WakeSender) -> Arc<Self> {
        Arc::new(Self {
            window_limit,
            wake,
            inner: Mutex::new(RxInner {
                expected_seq: 1,
                buffered_bytes: 0,
                data_queue: VecDeque::new(),
                max_win_acked: 0,
                remote_fin: false,
                remote_rst: false,
                protocol_err: None,
                peer_terminal_tx: None,
            }),
            #[cfg(test)]
            drop_next_wins: AtomicU64::new(0),
        })
    }

    /// Invoked from Zenoh's subscriber callback: leaf mutex only, O(1), never blocks.
    fn on_sample(&self, sample: &Sample) {
        let raw = sample.payload().to_bytes();
        let mut st = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        if st.protocol_err.is_some() || st.remote_rst {
            return;
        }
        match StreamFrame::decode(&raw) {
            Err(_) => {
                st.protocol_err = Some("malformed_frame");
            }
            Ok(StreamFrame::Data { seq, payload }) => {
                if st.remote_fin {
                    st.protocol_err = Some("data_after_fin");
                } else if seq != st.expected_seq {
                    st.protocol_err = Some("seq_gap");
                } else if st.buffered_bytes.saturating_add(payload.len())
                    > self.window_limit as usize
                {
                    st.protocol_err = Some("window_overflow");
                } else if let Some(next_seq) = st.expected_seq.checked_add(1) {
                    st.expected_seq = next_seq;
                    st.buffered_bytes += payload.len();
                    st.data_queue.push_back(payload);
                } else {
                    st.protocol_err = Some("seq_overflow");
                }
            }
            Ok(StreamFrame::Win { acked_total }) => {
                #[cfg(test)]
                {
                    let prev =
                        self.drop_next_wins
                            .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |v| {
                                if v > 0 { Some(v - 1) } else { None }
                            });
                    if prev.is_ok() {
                        return;
                    }
                }
                if acked_total > st.max_win_acked {
                    st.max_win_acked = acked_total;
                }
            }
            Ok(StreamFrame::Fin) => {
                st.remote_fin = true;
                if let Some(tx) = st.peer_terminal_tx.take() {
                    let _ = tx.send(true);
                }
            }
            Ok(StreamFrame::Rst) => {
                st.remote_rst = true;
                if let Some(tx) = st.peer_terminal_tx.take() {
                    let _ = tx.send(true);
                }
            }
        }
        drop(st);
        self.wake.wake();
    }

    /// Registers a `PubMatch` watch sender to be signaled `true` on `FIN` or
    /// `RST` (or immediately if `FIN`/`RST` has already arrived).
    fn notify_on_peer_terminal(&self, tx: tokio::sync::watch::Sender<bool>) {
        let mut st = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        if st.remote_fin || st.remote_rst {
            let _ = tx.send(true);
        } else {
            st.peer_terminal_tx = Some(tx);
        }
    }

    fn note_written(&self, n: usize) {
        let mut st = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        st.buffered_bytes = st.buffered_bytes.saturating_sub(n);
    }

    #[cfg(feature = "test-seams")]
    fn buffered_bytes(&self) -> usize {
        self.inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .buffered_bytes
    }
}

struct PubMatch {
    tx: tokio::sync::watch::Sender<bool>,
    rx: tokio::sync::watch::Receiver<bool>,
    peer_gone: Arc<AtomicBool>,
    _listener: MatchingListener<()>,
}

impl PubMatch {
    fn attach(pub_: &Publisher<'static>, wake: WakeSender) -> anyhow::Result<Self> {
        // Monotonic latch (`false -> true` only): once the peer's subscriber
        // has matched at least once (or `FIN`/`RST` arrives via
        // `terminal_notifier`), `rx` stays `true`.
        //
        // Zenoh's `declare_matches_listener_inner` checks live
        // `matching_status()` synchronously before `.wait()` returns and sets
        // its internal `current = true` + calls `callback(true)` when already
        // matched. Driving `ever_matched` solely from this callback keeps it in
        // lockstep with Zenoh's internal `current` flag.
        let (tx, rx) = tokio::sync::watch::channel(false);
        let ever_matched = Arc::new(AtomicBool::new(false));
        let peer_gone = Arc::new(AtomicBool::new(false));
        let ever_cl = Arc::clone(&ever_matched);
        let gone_cl = Arc::clone(&peer_gone);
        let wake_cb = wake;
        let tx_cl = tx.clone();
        let listener = pub_
            .matching_listener()
            .callback(move |status| {
                let m = status.matching();
                if m {
                    ever_cl.store(true, Ordering::Release);
                    let _ = tx_cl.send(true);
                } else if ever_cl.load(Ordering::Acquire) {
                    gone_cl.store(true, Ordering::Release);
                    wake_cb.wake();
                }
            })
            .wait()
            .map_err(|e| anyhow::anyhow!("attaching matching listener: {e}"))?;
        Ok(Self {
            tx,
            rx,
            peer_gone,
            _listener: listener,
        })
    }

    /// Watch sender that `RxState::notify_on_peer_terminal` signals on `FIN` or
    /// `RST` so `wait_matched` cannot stall when Zenoh coalesces a fast
    /// `false -> true -> false` matching lifecycle into zero callbacks.
    fn terminal_notifier(&self) -> tokio::sync::watch::Sender<bool> {
        self.tx.clone()
    }

    /// Single synchronous check/re-arm called **once** by `run_stream_pump`
    /// after `remote_fin && write_buf.is_empty()` when `is_peer_gone()` is
    /// still `false`.
    ///
    /// Zenoh 1.10.2's `update_matching_status` dispatches transitions
    /// asynchronously on `ZRuntime::Net` and re-checks live `matching_status()`
    /// before flipping its listener's `current` flag; if a short-lived peer
    /// declares its subscriber, sends `FIN`, and drops its subscriber before
    /// `ZRuntime::Net` runs the `true` task, both `true` and `false` callbacks
    /// are dropped and `peer_gone` stays `false` forever.
    ///
    /// Attaching a fresh `MatchingListener` here executes Zenoh's synchronous
    /// `matching_status()` check under `current.lock()` inside
    /// `declare_matches_listener_inner`:
    /// - If the peer's subscriber is already absent (`matched_at_attach == false`
    ///   on return), peer departure is proven (we already received its `FIN`),
    ///   so we latch `peer_gone = true` and return `true`.
    /// - If the peer's subscriber is still present (true half-close or about to
    ///   drop), Zenoh synchronously sets the fresh listener's `current = true`
    ///   and invokes its callback with `true` (`matched_at_attach == true`).
    ///   Installing that fresh listener into `self._listener` guarantees that
    ///   **this fresh listener's callback** will receive `matching == false`,
    ///   latch `self.peer_gone = true`, and call `wake.wake()` when the peer
    ///   drops its subscriber later.
    fn confirm_or_rearm_after_fin(&mut self, pub_: &Publisher<'static>, wake: &WakeSender) -> bool {
        if self.is_peer_gone() {
            return true;
        }
        let matched_at_attach = Arc::new(AtomicBool::new(false));
        let matched_cl = Arc::clone(&matched_at_attach);
        let gone_cl = Arc::clone(&self.peer_gone);
        let wake_cb = wake.clone();
        let fresh_listener = match pub_
            .matching_listener()
            .callback(move |status| {
                if status.matching() {
                    matched_cl.store(true, Ordering::Release);
                } else if matched_cl.load(Ordering::Acquire) {
                    gone_cl.store(true, Ordering::Release);
                    wake_cb.wake();
                }
            })
            .wait()
        {
            Ok(l) => l,
            Err(_) => {
                // Session closed: peer cannot remain matched.
                self.peer_gone.store(true, Ordering::Release);
                return true;
            }
        };
        if !matched_at_attach.load(Ordering::Acquire) {
            drop(fresh_listener);
            self.peer_gone.store(true, Ordering::Release);
            return true;
        }
        self._listener = fresh_listener;
        self.is_peer_gone()
    }

    fn wait_matched(&mut self, ctx: &Context) -> Result<(), ContextError> {
        if *self.rx.borrow() {
            return Ok(());
        }
        block_on(async {
            loop {
                if *self.rx.borrow() {
                    return Ok(());
                }
                tokio::select! {
                    biased;
                    cerr = ctx.done() => return Err(cerr),
                    res = self.rx.changed() => {
                        if res.is_err() {
                            return Err(ContextError::Canceled);
                        }
                    }
                }
            }
        })
    }

    fn is_peer_gone(&self) -> bool {
        self.peer_gone.load(Ordering::Acquire)
    }
}

/// Publishes one encoded frame on `tx_pub` (`Priority::DataLow`,
/// `CongestionControl::Block`). Zenoh's put future runs synchronously when
/// waited on, so an abort checks before/after `wait()`; a `put` blocked on a
/// full transport queue is bounded by Zenoh's `wait_before_close` (5 s default).
/// Returns `Err((reason, put_failed))` where `put_failed` is `true` iff the
/// underlying Zenoh `put()` returned an error (so the epilogue skips a second
/// `RST` `put()`).
fn publish_frame(
    tx_pub: &Publisher<'static>,
    bytes: Vec<u8>,
    abort: &StreamAbort,
    abort_ctx: &Context,
) -> Result<(), (&'static str, bool)> {
    if abort.is_aborted() || abort_ctx.is_done() {
        return Err((abort.reason(), false));
    }
    match tx_pub.put(bytes).wait() {
        Ok(()) => Ok(()),
        Err(_) => {
            if abort.is_aborted() || abort_ctx.is_done() {
                Err((abort.reason(), true))
            } else {
                Err(("publish_error", true))
            }
        }
    }
}

/// Portable event waiter over `[local_sock, wake_rd]` (M4, M5):
/// - Never infers full close from `POLLHUP` / `EV_EOF` alone (distinguishes
///   write-side half-close `shutdown(SHUT_WR)` from full peer `close()`/`SIGKILL`).
/// - Detects full peer close even when `send_credit == 0` (backpressured).
/// - Stops watching `local_sock` once full close (`local_peer_closed`) is latched
///   so a target waiting for `WIN` to drain remaining buffered bytes never spins.
enum LocalWakeEvent {
    Wake,
    Error,
}

#[cfg(not(target_os = "macos"))]
struct LocalWaiter {
    muted_hup_after_wr_shutdown: bool,
}

#[cfg(not(target_os = "macos"))]
impl LocalWaiter {
    fn open(_local_fd: RawFd, _wake_fd: RawFd, _peer_already_closed: bool) -> io::Result<Self> {
        Ok(Self {
            muted_hup_after_wr_shutdown: false,
        })
    }

    fn check_peer_write_closed(&self, local_sock: &UnixStream) -> bool {
        is_local_peer_write_closed(local_sock)
    }

    fn wait(
        &mut self,
        local_sock: &UnixStream,
        wake_fd: RawFd,
        need_read: bool,
        need_write: bool,
        local_wr_shutdown: bool,
        local_peer_closed: &mut bool,
    ) -> LocalWakeEvent {
        // M4: once full peer close is latched (or both directions are shut down
        // at zero credit after our own SHUT_WR), pass `fd: -1` so `poll(2)` does
        // not busy-spin on permanent `POLLHUP` while waiting for `WIN`.
        let mute_local = *local_peer_closed
            || (local_wr_shutdown && self.muted_hup_after_wr_shutdown && !need_read);
        let mut local_events: libc::c_short = 0;
        if need_read {
            local_events |= libc::POLLIN;
        }
        if need_write {
            local_events |= libc::POLLOUT;
        }
        let mut fds = [
            libc::pollfd {
                fd: if mute_local {
                    -1
                } else {
                    local_sock.as_raw_fd()
                },
                events: local_events,
                revents: 0,
            },
            libc::pollfd {
                fd: wake_fd,
                events: libc::POLLIN,
                revents: 0,
            },
        ];
        // SAFETY: valid 2-element pollfd array pointing at owned open fds (or -1).
        let rc = unsafe { libc::poll(fds.as_mut_ptr(), fds.len() as libc::nfds_t, -1) };
        if rc < 0 {
            if io::Error::last_os_error().kind() == io::ErrorKind::Interrupted {
                return LocalWakeEvent::Wake;
            }
            return LocalWakeEvent::Error;
        }
        if (fds[0].revents & (libc::POLLHUP | libc::POLLERR | libc::POLLNVAL)) != 0 {
            if !local_wr_shutdown {
                if self.check_peer_write_closed(local_sock) {
                    *local_peer_closed = true;
                }
            } else {
                self.muted_hup_after_wr_shutdown = true;
            }
        }
        LocalWakeEvent::Wake
    }
}

#[cfg(target_os = "macos")]
struct LocalWaiter {
    kq: OwnedFd,
    local_fd: RawFd,
    read_enabled: bool,
    write_enabled: bool,
}

#[cfg(target_os = "macos")]
impl LocalWaiter {
    fn open(local_fd: RawFd, wake_fd: RawFd, peer_already_closed: bool) -> io::Result<Self> {
        // SAFETY: creating a kqueue fd and setting FD_CLOEXEC.
        let kq_raw = unsafe { libc::kqueue() };
        if kq_raw < 0 {
            return Err(io::Error::last_os_error());
        }
        // SAFETY: freshly created owned kqueue fd.
        let kq = unsafe { OwnedFd::from_raw_fd(kq_raw) };
        unsafe {
            let flags = libc::fcntl(kq.as_raw_fd(), libc::F_GETFD);
            if flags >= 0 {
                let _ = libc::fcntl(kq.as_raw_fd(), libc::F_SETFD, flags | libc::FD_CLOEXEC);
            }
        }
        // Register `wake_rd` (level-triggered) and, when the peer is still open,
        // `local_sock` `EVFILT_READ` + `EVFILT_WRITE` with `EV_CLEAR`:
        // - Unreadable bytes at zero credit never spin while peer `close()`
        //   still fires `EV_EOF` immediately.
        // - `EVFILT_WRITE | EV_CLEAR` fires `EV_EOF` strictly on full peer
        //   close (even after an earlier `shutdown(SHUT_WR)` or at zero credit),
        //   and is disabled once we call `shutdown(SHUT_WR)` (`local_wr_shutdown`).
        let changes = [
            libc::kevent {
                ident: wake_fd as usize,
                filter: libc::EVFILT_READ,
                flags: libc::EV_ADD | libc::EV_ENABLE,
                fflags: 0,
                data: 0,
                udata: std::ptr::null_mut(),
            },
            libc::kevent {
                ident: local_fd as usize,
                filter: libc::EVFILT_READ,
                flags: libc::EV_ADD | libc::EV_ENABLE | libc::EV_CLEAR,
                fflags: 0,
                data: 0,
                udata: std::ptr::null_mut(),
            },
            libc::kevent {
                ident: local_fd as usize,
                filter: libc::EVFILT_WRITE,
                flags: libc::EV_ADD | libc::EV_ENABLE | libc::EV_CLEAR,
                fflags: 0,
                data: 0,
                udata: std::ptr::null_mut(),
            },
        ];
        let nchanges = if peer_already_closed {
            1
        } else {
            changes.len()
        };
        // SAFETY: valid kevent changelist slice on owned kqueue fd.
        let rc = unsafe {
            libc::kevent(
                kq.as_raw_fd(),
                changes.as_ptr(),
                nchanges as libc::c_int,
                std::ptr::null_mut(),
                0,
                std::ptr::null(),
            )
        };
        if rc < 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(Self {
            kq,
            local_fd,
            read_enabled: !peer_already_closed,
            write_enabled: !peer_already_closed,
        })
    }

    fn check_peer_write_closed(&self, local_sock: &UnixStream) -> bool {
        if is_local_peer_write_closed(local_sock) {
            return true;
        }
        // Fallback probe on XNU: `EVFILT_WRITE` sets `EV_EOF` strictly when
        // `SBS_CANTSENDMORE` is set (full peer close, never `shutdown(SHUT_WR)`).
        // SAFETY: creating a scratch kqueue fd for a 0-timeout probe.
        let kq_raw = unsafe { libc::kqueue() };
        if kq_raw < 0 {
            return false;
        }
        // SAFETY: freshly created owned kqueue fd.
        let probe_kq = unsafe { OwnedFd::from_raw_fd(kq_raw) };
        let add = libc::kevent {
            ident: self.local_fd as usize,
            filter: libc::EVFILT_WRITE,
            flags: libc::EV_ADD | libc::EV_ONESHOT,
            fflags: 0,
            data: 0,
            udata: std::ptr::null_mut(),
        };
        let mut out = libc::kevent {
            ident: 0,
            filter: 0,
            flags: 0,
            fflags: 0,
            data: 0,
            udata: std::ptr::null_mut(),
        };
        let zero = libc::timespec {
            tv_sec: 0,
            tv_nsec: 0,
        };
        // SAFETY: valid kevent structs on owned probe kqueue fd.
        let rc = unsafe { libc::kevent(probe_kq.as_raw_fd(), &add, 1, &mut out, 1, &zero) };
        rc > 0 && (out.flags & libc::EV_EOF) != 0
    }

    fn wait(
        &mut self,
        local_sock: &UnixStream,
        _wake_fd: RawFd,
        _need_read: bool,
        _need_write: bool,
        local_wr_shutdown: bool,
        local_peer_closed: &mut bool,
    ) -> LocalWakeEvent {
        let mut changes = [libc::kevent {
            ident: 0,
            filter: 0,
            flags: 0,
            fflags: 0,
            data: 0,
            udata: std::ptr::null_mut(),
        }; 2];
        let mut nchanges = 0usize;

        let want_read = !*local_peer_closed;
        if want_read != self.read_enabled {
            changes[nchanges] = libc::kevent {
                ident: self.local_fd as usize,
                filter: libc::EVFILT_READ,
                flags: if want_read {
                    libc::EV_ENABLE | libc::EV_CLEAR
                } else {
                    libc::EV_DISABLE
                },
                fflags: 0,
                data: 0,
                udata: std::ptr::null_mut(),
            };
            nchanges += 1;
            self.read_enabled = want_read;
        }
        let want_write = !*local_peer_closed && !local_wr_shutdown;
        if want_write != self.write_enabled {
            changes[nchanges] = libc::kevent {
                ident: self.local_fd as usize,
                filter: libc::EVFILT_WRITE,
                flags: if want_write {
                    libc::EV_ENABLE | libc::EV_CLEAR
                } else {
                    libc::EV_DISABLE
                },
                fflags: 0,
                data: 0,
                udata: std::ptr::null_mut(),
            };
            nchanges += 1;
            self.write_enabled = want_write;
        }

        let mut events = [libc::kevent {
            ident: 0,
            filter: 0,
            flags: 0,
            fflags: 0,
            data: 0,
            udata: std::ptr::null_mut(),
        }; 4];
        // SAFETY: valid kevent changelist/eventlist on owned kqueue fd.
        let rc = unsafe {
            libc::kevent(
                self.kq.as_raw_fd(),
                if nchanges > 0 {
                    changes.as_ptr()
                } else {
                    std::ptr::null()
                },
                nchanges as libc::c_int,
                events.as_mut_ptr(),
                events.len() as libc::c_int,
                std::ptr::null(),
            )
        };
        if rc < 0 {
            if io::Error::last_os_error().kind() == io::ErrorKind::Interrupted {
                return LocalWakeEvent::Wake;
            }
            return LocalWakeEvent::Error;
        }
        if !local_wr_shutdown {
            for ev in &events[..rc as usize] {
                if ev.ident == self.local_fd as usize
                    && (ev.flags & libc::EV_EOF) != 0
                    && (ev.filter == libc::EVFILT_WRITE
                        || (ev.filter == libc::EVFILT_READ
                            && self.check_peer_write_closed(local_sock)))
                {
                    *local_peer_closed = true;
                }
            }
        }
        LocalWakeEvent::Wake
    }
}

fn declare_stream_publisher(conn: &Conn, key: &str) -> anyhow::Result<Publisher<'static>> {
    conn.session()
        .declare_publisher(key.to_string())
        .congestion_control(CongestionControl::Block)
        .priority(STREAM_PRIORITY)
        .wait()
        .map_err(|e| anyhow::anyhow!("declaring stream publisher on {key}: {e}"))
}

fn declare_stream_subscriber(
    conn: &Conn,
    key: &str,
    rx_state: Arc<RxState>,
) -> anyhow::Result<Subscriber<()>> {
    conn.session()
        .declare_subscriber(key.to_string())
        .callback(move |s| rx_state.on_sample(&s))
        .wait()
        .map_err(|e| anyhow::anyhow!("declaring stream subscriber on {key}: {e}"))
}

fn random_stream_id() -> anyhow::Result<String> {
    use std::io::Read as _;
    let mut b = [0u8; 16];
    std::fs::File::open("/dev/urandom")
        .and_then(|mut f| f.read_exact(&mut b))
        .map_err(|e| anyhow::anyhow!("reading /dev/urandom: {e}"))?;
    Ok(b.iter().map(|x| format!("{x:02x}")).collect())
}

// ---------------------------------------------------------------------------
// StreamPump: symmetric per-stream non-blocking poll(2) byte pump (B4, B5)
// ---------------------------------------------------------------------------

#[derive(Clone, Copy, PartialEq, Eq)]
enum PumpRole {
    Caller,
    Target,
}

struct PumpParts {
    role: PumpRole,
    tx_pub: Publisher<'static>,
    pub_match: PubMatch,
    _rx_sub: Subscriber<()>,
    stream_token: Option<AliveToken>,
    rx_state: Arc<RxState>,
    wake_rd: OwnedFd,
    abort: StreamAbort,
    abort_ctx: Context,
    peer_init_window: u32,
    rx_window_limit: u32,
    #[cfg(test)]
    loop_iters: Option<Arc<AtomicU64>>,
    #[cfg(test)]
    on_drain_mid: Option<Box<dyn FnMut() + Send>>,
    #[cfg(any(test, feature = "test-seams"))]
    suppress_rst: Option<Arc<AtomicBool>>,
}

fn run_stream_pump(
    mut parts: PumpParts,
    local_sock: UnixStream,
    initial_rx_from_local: Vec<u8>,
) -> &'static str {
    let peer_already_closed = match configure_local_socket(&local_sock) {
        Ok(closed) => closed,
        Err(_) => {
            let _ = parts.tx_pub.put(StreamFrame::encode_rst()).wait();
            if let Some(mut tok) = parts.stream_token.take() {
                let _ = tok.undeclare();
            }
            return "local_socket_error";
        }
    };
    let mut waiter = match LocalWaiter::open(
        local_sock.as_raw_fd(),
        parts.wake_rd.as_raw_fd(),
        peer_already_closed,
    ) {
        Ok(w) => w,
        Err(_) => {
            let _ = parts.tx_pub.put(StreamFrame::encode_rst()).wait();
            if let Some(mut tok) = parts.stream_token.take() {
                let _ = tok.undeclare();
            }
            return "poll_error";
        }
    };

    let peer_window = parts.peer_init_window as u64;
    let mut tx_sent_total: u64 = 0;
    let mut peer_acked_total: u64 = 0;
    let mut tx_seq: u64 = 0;
    let mut local_rd_eof = false;
    let mut checked_eof_close = false;
    let mut local_peer_closed = peer_already_closed;
    let mut sent_fin = false;
    let mut remote_fin = false;
    let mut checked_peer_after_fin = false;
    let mut local_wr_shutdown = peer_already_closed;
    let mut put_failed = false;
    let mut write_buf: VecDeque<(Vec<u8>, usize)> = VecDeque::new();
    let mut rx_written_total: u64 = 0;
    let mut rx_acked_total: u64 = 0;
    let win_threshold: u64 = (parts.rx_window_limit / 4).clamp(1, STREAM_WIN_THRESHOLD) as u64;

    let mut initial_tx = initial_rx_from_local;
    let mut initial_tx_off: usize = 0;
    let mut read_buf = vec![0u8; STREAM_CHUNK_MAX];

    let close_reason: &'static str = 'pump: loop {
        #[cfg(test)]
        if let Some(ref c) = parts.loop_iters {
            c.fetch_add(1, Ordering::Relaxed);
        }

        // 1. Drain wake pipe BEFORE clearing pending (M1), then check abort
        //    and collect inbound Zenoh state. Checking abort strictly AFTER
        //    `drain_and_clear` (paired with `SeqCst` on `aborted` and
        //    `pending`) guarantees a concurrent `StreamAbort::trigger` that
        //    coalesced into an already-pending wake cannot be lost before we
        //    park in `LocalWaiter::wait`.
        #[cfg(test)]
        if let Some(hook) = parts.on_drain_mid.as_mut() {
            parts
                .rx_state
                .wake
                .drain_and_clear_with_hook(parts.wake_rd.as_raw_fd(), hook);
        } else {
            parts
                .rx_state
                .wake
                .drain_and_clear(parts.wake_rd.as_raw_fd());
        }
        #[cfg(not(test))]
        parts
            .rx_state
            .wake
            .drain_and_clear(parts.wake_rd.as_raw_fd());
        if parts.abort.is_aborted() || parts.abort_ctx.is_done() {
            break 'pump parts.abort.reason();
        }
        {
            let mut st = parts
                .rx_state
                .inner
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            if let Some(err) = st.protocol_err {
                // Fail-closed EOF immediately without writing corrupted bytes.
                break 'pump err;
            }
            if st.remote_rst {
                // Peer sent abortive RST: immediate fail-closed EOF, no drain promised (M2).
                break 'pump "remote_rst";
            }
            if st.max_win_acked > peer_acked_total {
                if st.max_win_acked > tx_sent_total {
                    break 'pump "credit_overflow";
                }
                peer_acked_total = st.max_win_acked;
            }
            while let Some(chunk) = st.data_queue.pop_front() {
                write_buf.push_back((chunk, 0));
            }
            if st.remote_fin {
                remote_fin = true;
            }
        }

        // 2. Non-blocking write of buffered inbound bytes to local UnixStream (B5).
        if local_wr_shutdown && !write_buf.is_empty() {
            let mut dropped = 0usize;
            while let Some((c, o)) = write_buf.pop_front() {
                dropped += c.len().saturating_sub(o);
            }
            if dropped > 0 {
                parts.rx_state.note_written(dropped);
            }
        }
        while let Some((chunk, off)) = write_buf.front_mut() {
            if local_wr_shutdown {
                break;
            }
            match send_nonblocking_nosigpipe(&local_sock, &chunk[*off..]) {
                Ok(0) => {
                    let mut dropped = 0usize;
                    while let Some((c, o)) = write_buf.pop_front() {
                        dropped += c.len().saturating_sub(o);
                    }
                    if dropped > 0 {
                        parts.rx_state.note_written(dropped);
                    }
                    local_wr_shutdown = true;
                    local_peer_closed = true;
                    break;
                }
                Ok(n) => {
                    *off += n;
                    if *off >= chunk.len() {
                        write_buf.pop_front();
                    }
                    parts.rx_state.note_written(n);
                    rx_written_total = rx_written_total.saturating_add(n as u64);
                    if rx_written_total.saturating_sub(rx_acked_total) >= win_threshold {
                        rx_acked_total = rx_written_total;
                        if let Ok(frame) = StreamFrame::encode_win(rx_acked_total)
                            && let Err((e, pf)) =
                                publish_frame(&parts.tx_pub, frame, &parts.abort, &parts.abort_ctx)
                        {
                            put_failed = pf;
                            break 'pump e;
                        }
                    }
                }
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => break,
                Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                Err(e)
                    if matches!(
                        e.kind(),
                        io::ErrorKind::BrokenPipe | io::ErrorKind::ConnectionReset
                    ) =>
                {
                    // Local peer closed its read side (e.g. target service wrote
                    // `ERROR restart` and closed while c2s bytes arrived): drop
                    // write_buf with `note_written` accounting and break out of
                    // the write loop only so Step 5 still drains unread service
                    // bytes to EOF + FIN without sending RST.
                    let mut dropped = 0usize;
                    while let Some((c, o)) = write_buf.pop_front() {
                        dropped += c.len().saturating_sub(o);
                    }
                    if dropped > 0 {
                        parts.rx_state.note_written(dropped);
                    }
                    local_wr_shutdown = true;
                    local_peer_closed = true;
                    break;
                }
                Err(_) => {
                    let mut dropped = 0usize;
                    while let Some((c, o)) = write_buf.pop_front() {
                        dropped += c.len().saturating_sub(o);
                    }
                    if dropped > 0 {
                        parts.rx_state.note_written(dropped);
                    }
                    break 'pump "local_write_error";
                }
            }
        }
        // Replenish on drain-to-empty with unacked bytes so every lost `WIN`
        // except the very last one before a stall recovers on the burst tail.
        if write_buf.is_empty()
            && !local_wr_shutdown
            && !remote_fin
            && rx_written_total > rx_acked_total
        {
            rx_acked_total = rx_written_total;
            if let Ok(frame) = StreamFrame::encode_win(rx_acked_total)
                && let Err((e, pf)) =
                    publish_frame(&parts.tx_pub, frame, &parts.abort, &parts.abort_ctx)
            {
                put_failed = pf;
                break 'pump e;
            }
        }

        // 3. Deliver clean directional EOF to local peer once pre-FIN bytes are flushed.
        if remote_fin && write_buf.is_empty() && !local_wr_shutdown {
            let _ = local_sock.shutdown(Shutdown::Write);
            local_wr_shutdown = true;
        }

        let mut send_credit = peer_acked_total
            .saturating_add(peer_window)
            .saturating_sub(tx_sent_total)
            .min(peer_window) as u32;

        // 4. Flush any pipelined bytes that arrived right after the dial JSON line.
        while initial_tx_off < initial_tx.len() && send_credit > 0 {
            let take = (initial_tx.len() - initial_tx_off)
                .min(send_credit as usize)
                .min(STREAM_CHUNK_MAX);
            tx_seq = tx_seq.saturating_add(1);
            let frame = match StreamFrame::encode_data(
                tx_seq,
                &initial_tx[initial_tx_off..initial_tx_off + take],
            ) {
                Ok(f) => f,
                Err(_) => break 'pump "encode_error",
            };
            if let Err((e, pf)) =
                publish_frame(&parts.tx_pub, frame, &parts.abort, &parts.abort_ctx)
            {
                put_failed = pf;
                break 'pump e;
            }
            tx_sent_total = tx_sent_total.saturating_add(take as u64);
            send_credit -= take as u32;
            initial_tx_off += take;
            if initial_tx_off == initial_tx.len() {
                initial_tx.clear();
                initial_tx_off = 0;
            }
        }

        // 5. Read local UnixStream while send_credit > 0 (capped chunks per turn).
        let mut chunks_this_turn = 0usize;
        while !local_rd_eof
            && initial_tx.is_empty()
            && send_credit > 0
            && chunks_this_turn < MAX_READ_CHUNKS_PER_TURN
        {
            let cap = (send_credit as usize).min(STREAM_CHUNK_MAX);
            match recv_nonblocking(&local_sock, &mut read_buf[..cap]) {
                Ok(0) => {
                    local_rd_eof = true;
                    if !sent_fin {
                        sent_fin = true;
                        if let Err((e, pf)) = publish_frame(
                            &parts.tx_pub,
                            StreamFrame::encode_fin(),
                            &parts.abort,
                            &parts.abort_ctx,
                        ) {
                            put_failed = pf;
                            break 'pump e;
                        }
                    }
                    break;
                }
                Ok(n) => {
                    tx_seq = tx_seq.saturating_add(1);
                    let frame = match StreamFrame::encode_data(tx_seq, &read_buf[..n]) {
                        Ok(f) => f,
                        Err(_) => break 'pump "encode_error",
                    };
                    if let Err((e, pf)) =
                        publish_frame(&parts.tx_pub, frame, &parts.abort, &parts.abort_ctx)
                    {
                        put_failed = pf;
                        break 'pump e;
                    }
                    tx_sent_total = tx_sent_total.saturating_add(n as u64);
                    send_credit -= n as u32;
                    chunks_this_turn += 1;
                }
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => break,
                Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                Err(e) if e.kind() == io::ErrorKind::ConnectionReset => {
                    // When a local peer closes its Unix socket with unread bytes
                    // still in its receive buffer (e.g. a target service writes
                    // `ERROR restart` and closes while the caller is still
                    // streaming c2s bytes), Linux/BSD delivers all readable bytes
                    // first and then reports `ECONNRESET` instead of `Ok(0)`.
                    local_peer_closed = true;
                    if parts.role == PumpRole::Target {
                        local_rd_eof = true;
                        if !sent_fin {
                            sent_fin = true;
                            if let Err((e, pf)) = publish_frame(
                                &parts.tx_pub,
                                StreamFrame::encode_fin(),
                                &parts.abort,
                                &parts.abort_ctx,
                            ) {
                                put_failed = pf;
                                break 'pump e;
                            }
                        }
                    }
                    break;
                }
                Err(_) => {
                    break 'pump "local_read_error";
                }
            }
        }

        // 6. Distinguish half-close (`shutdown(SHUT_WR)`) from full close (`close()`)
        //    once read EOF is seen (M5), then check completion conditions.
        if local_rd_eof && !checked_eof_close {
            checked_eof_close = true;
            if !local_peer_closed
                && !local_wr_shutdown
                && waiter.check_peer_write_closed(&local_sock)
            {
                local_peer_closed = true;
            }
        }
        if local_rd_eof && remote_fin && write_buf.is_empty() {
            break 'pump "eof";
        }
        if remote_fin && write_buf.is_empty() {
            if !checked_peer_after_fin && !parts.pub_match.is_peer_gone() {
                checked_peer_after_fin = true;
                parts
                    .pub_match
                    .confirm_or_rearm_after_fin(&parts.tx_pub, &parts.rx_state.wake);
            }
            if parts.pub_match.is_peer_gone() {
                // Peer finished sending (FIN) AND dropped its inbound subscriber
                // (full close rather than half-close), and we already flushed every
                // pre-FIN byte and called shutdown(SHUT_WR) on our local socket.
                // `is_peer_gone()` alone never closes the caller without FIN: FIN
                // and RST share the same publisher and priority as DATA, so they
                // arrive in order behind it, and a lost RST can only come from
                // Zenoh closing the transport, which fires the `alive` (or
                // stream-token) DELETE that aborts the pump.
                break 'pump "remote_eof";
            }
        }
        if local_peer_closed {
            match parts.role {
                PumpRole::Caller => {
                    // Viewer closed/SIGKILLed stream.sock completely (abortive
                    // full close, L4): tear down immediately (sending RST if
                    // FIN wasn't already sent) so `rmux/<caller>/stream/<id>`
                    // undeclares without waiting for credit.
                    break 'pump "local_close";
                }
                PumpRole::Target => {
                    // On target, exit once all readable bytes (e.g. ERROR
                    // restart) have been drained to `local_rd_eof` (FIN sent);
                    // if backpressured (`send_credit == 0`), park with `local_sock`
                    // disabled (M4) until WIN or caller abort.
                    if local_rd_eof {
                        break 'pump "local_close";
                    }
                }
            }
        }

        // If we stopped reading solely due to MAX_READ_CHUNKS_PER_TURN and still
        // have credit or queued rx, loop immediately without parking.
        if chunks_this_turn >= MAX_READ_CHUNKS_PER_TURN && !local_rd_eof && send_credit > 0 {
            continue;
        }
        // Re-check abort and pending wake before parking so no event is missed (M1).
        if parts.abort.is_aborted() || parts.abort_ctx.is_done() {
            break 'pump parts.abort.reason();
        }
        if parts.rx_state.wake.is_pending() {
            continue;
        }

        // 7. Park event-driven in `LocalWaiter` (zero timers, zero spin).
        let need_read = !local_rd_eof && initial_tx.is_empty() && send_credit > 0;
        let need_write = !write_buf.is_empty() && !local_wr_shutdown;
        if let LocalWakeEvent::Error = waiter.wait(
            &local_sock,
            parts.wake_rd.as_raw_fd(),
            need_read,
            need_write,
            local_wr_shutdown,
            &mut local_peer_closed,
        ) {
            break 'pump "poll_error";
        }
    };

    // M2 + D: notify peer with best-effort `0x04 RST` on the same publisher and
    // priority as `DATA`/`FIN` on every fail-closed, error, shutdown, or abortive
    // close exit not already triggered by peer DELETE/RST or a prior failed `put()`.
    #[cfg(any(test, feature = "test-seams"))]
    let rst_suppressed = parts
        .suppress_rst
        .as_ref()
        .is_some_and(|f| f.load(Ordering::SeqCst));
    #[cfg(not(any(test, feature = "test-seams")))]
    let rst_suppressed = false;
    let send_rst = !put_failed
        && !rst_suppressed
        && !matches!(
            close_reason,
            "eof"
                | "remote_eof"
                | "token_delete"
                | "alive_delete"
                | "remote_rst"
                | "bus_down"
                | "publish_error"
        )
        && !(close_reason == "local_close" && sent_fin);
    if send_rst {
        let _ = parts.tx_pub.put(StreamFrame::encode_rst()).wait();
    }

    // Epilogue: on clean remote EOF (`remote_eof` / `eof`), shut down read+write
    // and drain any unread local-writer bytes before closing `local_sock` so the
    // OS kernel does not convert the local reader's trailing EOF into `ECONNRESET`
    // when a viewer was still writing keystrokes as the remote service closed.
    if matches!(close_reason, "remote_eof" | "eof") {
        let _ = local_sock.shutdown(Shutdown::Both);
        let mut scratch = [0u8; 4096];
        while let Ok(n) = recv_nonblocking(&local_sock, &mut scratch) {
            if n == 0 {
                break;
            }
        }
    }

    // Close kqueue waiter (macOS) before local socket, then undeclare
    // subscriber & stream token.
    #[allow(clippy::drop_non_drop)]
    drop(waiter);
    drop(local_sock);
    drop(parts._rx_sub);
    if let Some(mut tok) = parts.stream_token.take() {
        let _ = tok.undeclare();
    }
    drop(parts.pub_match);
    drop(parts.tx_pub);
    close_reason
}

// ---------------------------------------------------------------------------
// StreamTarget: target-host stream acceptor (B1, B2, B3, B6)
// ---------------------------------------------------------------------------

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

/// Configuration for [`StreamTarget`].
#[derive(Debug, Clone)]
pub struct StreamTargetConfig {
    pub host: String,
    pub max_streams_per_host: usize,
    pub max_streams_per_caller: usize,
    pub window: u32,
    pub open_timeout: Duration,
    /// Whether `StreamTarget::start` immediately declares `rmux/<host>/serves/stream`
    /// after declaring `rmux/<host>/stream/open/*` (default `true`; tests can set
    /// `false` to verify B1 gating before calling [`StreamTarget::declare_serves_stream`]).
    pub declare_serves: bool,
    /// Optional shared incoming stream cap counter shared across Zenoh + QUIC (`I4`).
    /// When `None`, [`StreamTarget::start`] creates a standalone counter sized from
    /// `max_streams_per_host` / `max_streams_per_caller`.
    pub shared_caps: Option<Arc<SharedStreamCaps>>,
}

impl StreamTargetConfig {
    pub fn new(host: impl Into<String>) -> Self {
        Self {
            host: host.into(),
            max_streams_per_host: MAX_STREAMS_PER_HOST,
            max_streams_per_caller: MAX_STREAMS_PER_CALLER,
            window: STREAM_WINDOW,
            open_timeout: DEFAULT_RPC_TIMEOUT,
            declare_serves: true,
            shared_caps: None,
        }
    }
}

#[derive(Default)]
struct CallerDeletedRing {
    order: VecDeque<String>,
    set: HashSet<String>,
}

struct TargetRegistry {
    stopped: bool,
    active: HashMap<(String, String), StreamAbort>,
    by_caller_ids: HashMap<String, HashSet<String>>,
    /// Per-caller bounded FIFO rings of recently-deleted stream tokens so mesh
    /// churn from unrelated callers cannot evict an early DELETE (L6).
    deleted_by_caller: HashMap<String, CallerDeletedRing>,
    deleted_callers_order: VecDeque<String>,
    active_workers: usize,
    #[cfg(feature = "test-seams")]
    rx_states: HashMap<(String, String), Arc<RxState>>,
}

impl TargetRegistry {
    fn new() -> Self {
        Self {
            stopped: false,
            active: HashMap::new(),
            by_caller_ids: HashMap::new(),
            deleted_by_caller: HashMap::new(),
            deleted_callers_order: VecDeque::new(),
            active_workers: 0,
            #[cfg(feature = "test-seams")]
            rx_states: HashMap::new(),
        }
    }

    fn record_deleted_token(&mut self, caller: String, id: String) {
        if !self.deleted_by_caller.contains_key(&caller) {
            while self.deleted_callers_order.len() >= RECENTLY_DELETED_MAX_CALLERS {
                if let Some(old_caller) = self.deleted_callers_order.pop_front() {
                    self.deleted_by_caller.remove(&old_caller);
                }
            }
            self.deleted_callers_order.push_back(caller.clone());
            self.deleted_by_caller
                .insert(caller.clone(), CallerDeletedRing::default());
        }
        if let Some(ring) = self.deleted_by_caller.get_mut(&caller)
            && ring.set.insert(id.clone())
        {
            ring.order.push_back(id);
            while ring.order.len() > RECENTLY_DELETED_PER_CALLER {
                if let Some(old) = ring.order.pop_front() {
                    ring.set.remove(&old);
                }
            }
        }
    }

    fn is_deleted_token(&self, caller: &str, id: &str) -> bool {
        self.deleted_by_caller
            .get(caller)
            .is_some_and(|ring| ring.set.contains(id))
    }
}

struct TargetShared {
    cfg: StreamTargetConfig,
    conn: Conn,
    resolver: Arc<dyn ServiceResolver>,
    caps: Arc<SharedStreamCaps>,
    stop_ctx: Context,
    reg: Mutex<TargetRegistry>,
    workers_cv: Condvar,
    #[cfg(feature = "test-seams")]
    suppress_rst: Arc<AtomicBool>,
}

struct TargetSlotGuard {
    shared: Arc<TargetShared>,
    caller: String,
    stream_id: String,
    _cap_guard: SharedStreamSlotGuard,
}

impl Drop for TargetSlotGuard {
    fn drop(&mut self) {
        let mut reg = self.shared.reg.lock().unwrap_or_else(|e| e.into_inner());
        let key = (self.caller.clone(), self.stream_id.clone());
        reg.active.remove(&key);
        #[cfg(feature = "test-seams")]
        reg.rx_states.remove(&key);
        if let Some(ids) = reg.by_caller_ids.get_mut(&self.caller) {
            ids.remove(&self.stream_id);
            if ids.is_empty() {
                reg.by_caller_ids.remove(&self.caller);
            }
        }
    }
}

struct WorkerCountGuard {
    shared: Arc<TargetShared>,
}

impl Drop for WorkerCountGuard {
    fn drop(&mut self) {
        let mut reg = self.shared.reg.lock().unwrap_or_else(|e| e.into_inner());
        reg.active_workers = reg.active_workers.saturating_sub(1);
        if reg.active_workers == 0 {
            self.shared.workers_cv.notify_all();
        }
    }
}

/// Target-side stream server for one host: serves `rmux/<host>/stream/open/*`,
/// enforces B6 caps and B3 liveliness teardown, and advertises
/// `rmux/<host>/serves/stream` strictly after its queryable is ready (B1).
pub struct StreamTarget {
    shared: Arc<TargetShared>,
    stop_cancel: CancelFn,
    serves_token: Mutex<Option<AliveToken>>,
    open_sub: Mutex<Option<CallbackSubscription>>,
    watcher_thread: Mutex<Option<JoinHandle<()>>>,
}

impl StreamTarget {
    /// Starts serving incoming streams on `conn` using `resolver`.
    ///
    /// Strict B1 order: starts liveliness watcher -> declares `stream/open/*`
    /// queryable -> flushes router -> declares `serves/stream` (if enabled).
    pub fn start(
        conn: Conn,
        cfg: StreamTargetConfig,
        resolver: Arc<dyn ServiceResolver>,
    ) -> anyhow::Result<Self> {
        validate_host(&cfg.host)?;
        if cfg.window == 0 || cfg.window > STREAM_WINDOW {
            anyhow::bail!("invalid stream window {}", cfg.window);
        }

        let (stop_ctx, stop_cancel) = Context::with_cancel(&Context::background());
        let caps = cfg.shared_caps.clone().unwrap_or_else(|| {
            SharedStreamCaps::new(cfg.max_streams_per_host, cfg.max_streams_per_caller)
        });
        let shared = Arc::new(TargetShared {
            cfg: cfg.clone(),
            conn: conn.clone(),
            resolver,
            caps,
            stop_ctx: stop_ctx.clone(),
            reg: Mutex::new(TargetRegistry::new()),
            workers_cv: Condvar::new(),
            #[cfg(feature = "test-seams")]
            suppress_rst: Arc::new(AtomicBool::new(false)),
        });

        // 1. Subscribe to both host `alive` and per-stream `stream/<id>` liveliness
        //    on one FIFO subscription (B3: DELETE events only, never `alive_now`).
        let mut watch_sub = conn.subscribe_keys(&[
            SubscribeKey::Alive(subject_alive("*")),
            SubscribeKey::Alive(subject_stream_token("*", "*")),
        ])?;
        let watch_shared = Arc::clone(&shared);
        let watch_ctx = stop_ctx.clone();
        let watcher_thread = std::thread::Builder::new()
            .name("bus-stream-target-watch".to_string())
            .spawn(move || {
                while let Ok(msg) = watch_sub.next_msg_ctx(&watch_ctx) {
                    // L5: if any liveliness event was dropped, abort all active
                    // streams fail-closed so a missed DELETE can never leak one.
                    if watch_sub.take_dropped() {
                        let aborts: Vec<StreamAbort> = {
                            let reg = watch_shared.reg.lock().unwrap_or_else(|e| e.into_inner());
                            reg.active.values().cloned().collect()
                        };
                        for a in aborts {
                            a.trigger("liveliness_dropped");
                        }
                    }
                    if !msg.is_delete() {
                        continue;
                    }
                    if let Some((caller, stream_id)) = stream_token_parts(&msg.subject) {
                        let abort = {
                            let mut reg =
                                watch_shared.reg.lock().unwrap_or_else(|e| e.into_inner());
                            reg.record_deleted_token(caller.to_string(), stream_id.to_string());
                            reg.active
                                .get(&(caller.to_string(), stream_id.to_string()))
                                .cloned()
                        };
                        if let Some(a) = abort {
                            a.trigger("token_delete");
                        }
                        continue;
                    }
                    let host = host_of_key(&msg.subject, "alive");
                    if !host.is_empty() {
                        let aborts: Vec<StreamAbort> = {
                            let reg = watch_shared.reg.lock().unwrap_or_else(|e| e.into_inner());
                            reg.by_caller_ids
                                .get(host)
                                .map(|ids| {
                                    ids.iter()
                                        .filter_map(|id| {
                                            reg.active.get(&(host.to_string(), id.clone())).cloned()
                                        })
                                        .collect()
                                })
                                .unwrap_or_default()
                        };
                        for a in aborts {
                            a.trigger("alive_delete");
                        }
                    }
                }
            })
            .map_err(|e| anyhow::anyhow!("spawning stream target watcher: {e}"))?;

        // 2. Declare the `rmux/<host>/stream/open/*` queryable.
        let open_shared = Arc::clone(&shared);
        let open_sub = match conn.serve(&subject_stream_open_any_caller(&cfg.host), move |msg| {
            handle_target_open(&open_shared, msg);
        }) {
            Ok(s) => s,
            Err(e) => {
                stop_cancel.cancel();
                let _ = watcher_thread.join();
                return Err(e);
            }
        };

        // 3. Flush router so both liveliness sub and `stream/open/*` queryable
        //    are installed BEFORE advertising `serves/stream` (B1).
        if let Err(e) = conn.flush_timeout(cfg.open_timeout) {
            drop(open_sub);
            stop_cancel.cancel();
            let _ = watcher_thread.join();
            return Err(e);
        }

        // 4. Declare `rmux/<host>/serves/stream` strictly AFTER queryable is ready.
        let serves_token = if cfg.declare_serves {
            match conn.declare_alive(&subject_serves(&cfg.host, OP_STREAM)) {
                Ok(tok) => {
                    let _ = conn.flush_timeout(cfg.open_timeout);
                    Some(tok)
                }
                Err(e) => {
                    drop(open_sub);
                    stop_cancel.cancel();
                    let _ = watcher_thread.join();
                    return Err(e);
                }
            }
        } else {
            None
        };

        Ok(Self {
            shared,
            stop_cancel,
            serves_token: Mutex::new(serves_token),
            open_sub: Mutex::new(Some(open_sub)),
            watcher_thread: Mutex::new(Some(watcher_thread)),
        })
    }

    /// Declares `rmux/<host>/serves/stream` if not already held (used by tests
    /// verifying B1 readiness gating).
    #[doc(hidden)]
    pub fn declare_serves_stream(&self) -> anyhow::Result<()> {
        {
            let guard = self.serves_token.lock().unwrap_or_else(|e| e.into_inner());
            if guard.is_some() {
                return Ok(());
            }
        }
        let mut tok = Some(
            self.shared
                .conn
                .declare_alive(&subject_serves(&self.shared.cfg.host, OP_STREAM))?,
        );
        {
            let mut guard = self.serves_token.lock().unwrap_or_else(|e| e.into_inner());
            if !self.shared.stop_ctx.is_done() && guard.is_none() {
                *guard = tok.take();
            }
        }
        if let Some(mut extra) = tok {
            let _ = extra.undeclare();
            return Ok(());
        }
        self.shared
            .conn
            .flush_timeout(self.shared.cfg.open_timeout)?;
        Ok(())
    }

    /// Undeclares `rmux/<host>/serves/stream` immediately.
    #[doc(hidden)]
    pub fn undeclare_serves_stream(&self) -> anyhow::Result<()> {
        let tok = self
            .serves_token
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take();
        if let Some(mut tok) = tok {
            tok.undeclare()?;
            let _ = self.shared.conn.flush_timeout(self.shared.cfg.open_timeout);
        }
        Ok(())
    }

    /// Current active incoming stream count and breakdown by verified caller host
    /// (combined across Zenoh and QUIC when backed by [`SharedStreamCaps`]).
    pub fn counts(&self) -> (usize, BTreeMap<String, usize>) {
        self.shared.caps.counts()
    }

    /// Waits on `workers_cv` until all active incoming stream workers have
    /// exited and released their cap slots, or until `timeout` elapses.
    pub fn wait_idle(&self, timeout: Duration) -> bool {
        let deadline = Instant::now() + timeout;
        let mut reg = self.shared.reg.lock().unwrap_or_else(|e| e.into_inner());
        while reg.active_workers > 0 {
            let rem = deadline.saturating_duration_since(Instant::now());
            if rem.is_zero() {
                return false;
            }
            let (g, _) = self
                .shared
                .workers_cv
                .wait_timeout(reg, rem)
                .unwrap_or_else(|e| e.into_inner());
            reg = g;
        }
        true
    }

    /// Suppresses epilogue `0x04 RST` frames on target stream exits (`test-seams`
    /// hook verifying that `is_peer_gone()` alone does not close the caller and
    /// that a lost `RST` closes on `alive` / stream-token `DELETE`).
    #[cfg(feature = "test-seams")]
    #[doc(hidden)]
    pub fn set_suppress_rst(&self, suppress: bool) {
        self.shared.suppress_rst.store(suppress, Ordering::SeqCst);
    }

    /// Current userspace buffered bytes on a specific target stream (`test-seams`).
    #[cfg(feature = "test-seams")]
    #[doc(hidden)]
    pub fn max_buffered_bytes(&self) -> usize {
        let reg = self.shared.reg.lock().unwrap_or_else(|e| e.into_inner());
        reg.rx_states
            .values()
            .map(|r| r.buffered_bytes())
            .max()
            .unwrap_or(0)
    }

    /// Stops serving incoming streams cleanly: undeclares `serves/stream` first,
    /// then stops the queryable, aborts active streams, and joins all threads.
    pub fn stop(&self) {
        // 1. Undeclare `serves/stream` FIRST so peers stop dialing right away.
        let tok = self
            .serves_token
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take();
        if let Some(mut tok) = tok {
            let _ = tok.undeclare();
        }
        // 2. Undeclare `stream/open/*` queryable.
        let sub = self
            .open_sub
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take();
        if let Some(mut sub) = sub {
            let _ = sub.unsubscribe();
        }
        // 3. Mark stopped and abort every active stream.
        let aborts: Vec<StreamAbort> = {
            let mut reg = self.shared.reg.lock().unwrap_or_else(|e| e.into_inner());
            reg.stopped = true;
            reg.active.values().cloned().collect()
        };
        self.stop_cancel.cancel();
        for a in aborts {
            a.trigger("shutdown");
        }
        // 4. Join liveliness watcher and wait for all worker/pump threads.
        if let Some(t) = self
            .watcher_thread
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take()
        {
            let _ = t.join();
        }
        let mut reg = self.shared.reg.lock().unwrap_or_else(|e| e.into_inner());
        while reg.active_workers > 0 {
            reg = self
                .shared
                .workers_cv
                .wait(reg)
                .unwrap_or_else(|e| e.into_inner());
        }
    }
}

impl Drop for StreamTarget {
    fn drop(&mut self) {
        self.stop();
    }
}

fn send_open_reply(msg: &Msg, reply: &StreamOpenReply) {
    if !msg.wants_reply() {
        return;
    }
    if let Ok(bytes) = serde_json::to_vec(reply) {
        let _ = msg.respond(bytes);
    }
}

fn handle_target_open(shared: &Arc<TargetShared>, msg: Msg) {
    // 1. Verify caller strictly from the ACL-protected key.
    let caller = match stream_open_caller_of(&msg.subject) {
        Ok(c) => c.to_string(),
        Err(e) => {
            send_open_reply(
                &msg,
                &StreamOpenReply::err(StreamErrorCode::BadRequest.as_str(), format!("{e:#}")),
            );
            return;
        }
    };
    if caller.eq_ignore_ascii_case(&shared.cfg.host) {
        send_open_reply(
            &msg,
            &StreamOpenReply::err(
                StreamErrorCode::Local.as_str(),
                format!(
                    "dial the local service directly instead of streaming to self host {}",
                    shared.cfg.host
                ),
            ),
        );
        return;
    }

    // 2. Decode and validate request payload.
    let req: StreamOpenRequest = match serde_json::from_slice(&msg.data) {
        Ok(r) => r,
        Err(e) => {
            send_open_reply(
                &msg,
                &StreamOpenReply::err(
                    StreamErrorCode::BadRequest.as_str(),
                    format!("invalid stream open request: {e}"),
                ),
            );
            return;
        }
    };
    if let Err(e) = validate_stream_id(&req.stream_id) {
        send_open_reply(
            &msg,
            &StreamOpenReply::err(StreamErrorCode::BadRequest.as_str(), format!("{e:#}")),
        );
        return;
    }
    if let Err(e) = validate_stream_service(&req.service) {
        send_open_reply(
            &msg,
            &StreamOpenReply::err(StreamErrorCode::BadRequest.as_str(), format!("{e:#}")),
        );
        return;
    }
    if req.init_window == 0 || req.init_window > STREAM_WINDOW {
        send_open_reply(
            &msg,
            &StreamOpenReply::err(
                StreamErrorCode::BadRequest.as_str(),
                format!("init_window must be 1..={STREAM_WINDOW}"),
            ),
        );
        return;
    }

    // 3. Allocate wake pipe + abort handle and reserve cap slot atomically (B6).
    let (wake_rd, wake_tx) = match wake_pipe() {
        Ok(p) => p,
        Err(e) => {
            send_open_reply(
                &msg,
                &StreamOpenReply::err(
                    StreamErrorCode::Refused.as_str(),
                    format!("allocating stream wake pipe: {e}"),
                ),
            );
            return;
        }
    };
    let (abort, abort_ctx) = StreamAbort::new(&shared.stop_ctx, wake_tx.clone());
    let rx_state = RxState::new(shared.cfg.window, wake_tx.clone());

    // L1: build any rejection reply under the registry lock, send outside it.
    let reserved = {
        let mut reg = shared.reg.lock().unwrap_or_else(|e| e.into_inner());
        let key = (caller.clone(), req.stream_id.clone());
        if reg.stopped {
            Err(StreamOpenReply::err(
                StreamErrorCode::BusDown.as_str(),
                "stream target stopping",
            ))
        } else if reg.is_deleted_token(&caller, &req.stream_id) {
            Err(StreamOpenReply::err(
                StreamErrorCode::HostOffline.as_str(),
                "caller stream token already closed",
            ))
        } else if reg.active.contains_key(&key) {
            Err(StreamOpenReply::err(
                StreamErrorCode::Refused.as_str(),
                "duplicate stream id already open",
            ))
        } else {
            match shared.caps.try_acquire(&caller) {
                Err(err) => Err(err.to_open_reply()),
                Ok(cap_guard) => {
                    reg.active.insert(key.clone(), abort.clone());
                    #[cfg(feature = "test-seams")]
                    reg.rx_states.insert(key, Arc::clone(&rx_state));
                    reg.by_caller_ids
                        .entry(caller.clone())
                        .or_default()
                        .insert(req.stream_id.clone());
                    reg.active_workers += 1;
                    Ok((
                        TargetSlotGuard {
                            shared: Arc::clone(shared),
                            caller: caller.clone(),
                            stream_id: req.stream_id.clone(),
                            _cap_guard: cap_guard,
                        },
                        WorkerCountGuard {
                            shared: Arc::clone(shared),
                        },
                    ))
                }
            }
        }
    };
    let (slot_guard, worker_guard) = match reserved {
        Ok(guards) => guards,
        Err(reply) => {
            send_open_reply(&msg, &reply);
            return;
        }
    };

    // 4. Run B2 open handshake + StreamPump on one dedicated stream thread
    //    (bounded by max_streams_per_host, so the queryable callback never stalls).
    let shared_cl = Arc::clone(shared);
    let short_id: String = req.stream_id.chars().take(8).collect();
    if let Err(e) = std::thread::Builder::new()
        .name(format!("bus-stream-in-{short_id}"))
        .spawn(move || {
            let _worker_guard = worker_guard;
            let _slot_guard = slot_guard;
            run_target_stream(
                &shared_cl, msg, caller, req, wake_rd, wake_tx, abort, abort_ctx, rx_state,
            );
        })
    {
        // Note: on spawn failure, `slot_guard` and `worker_guard` were moved into
        // the closure and dropped when `spawn` returned `Err`, releasing the slot.
        let _ = e;
    }
}

#[allow(clippy::too_many_arguments)]
fn run_target_stream(
    shared: &Arc<TargetShared>,
    msg: Msg,
    caller: String,
    req: StreamOpenRequest,
    wake_rd: OwnedFd,
    wake_tx: WakeSender,
    abort: StreamAbort,
    abort_ctx: Context,
    rx_state: Arc<RxState>,
) {
    let open_start = Instant::now();
    let host = &shared.cfg.host;
    let c2s_key = subject_stream_data(host, &caller, &req.stream_id, STREAM_DIR_C2S);
    let s2c_key = subject_stream_data(host, &caller, &req.stream_id, STREAM_DIR_S2C);

    // B2 step 2a: declare `c2s` subscriber BEFORE replying ok or waiting on `s2c`.
    let c2s_sub = match declare_stream_subscriber(&shared.conn, &c2s_key, Arc::clone(&rx_state)) {
        Ok(s) => s,
        Err(e) => {
            send_open_reply(
                &msg,
                &StreamOpenReply::err(StreamErrorCode::BusDown.as_str(), format!("{e:#}")),
            );
            return;
        }
    };

    // B2 step 2b: connect local allowlisted service socket BEFORE replying ok.
    let resolved = match shared.resolver.connect(&caller, &req.service) {
        Ok(r) => r,
        Err(e) => {
            send_open_reply(&msg, &e.to_open_reply());
            return;
        }
    };
    let ResolvedService {
        stream: local_sock,
        on_close,
    } = resolved;

    // B2 step 2c: declare `s2c` publisher (`Priority::DataLow`, `CongestionControl::Block`)
    // and attach matching listener.
    let s2c_pub = match declare_stream_publisher(&shared.conn, &s2c_key) {
        Ok(p) => p,
        Err(e) => {
            if let Some(cb) = on_close {
                cb("bus_down", open_start.elapsed());
            }
            send_open_reply(
                &msg,
                &StreamOpenReply::err(StreamErrorCode::BusDown.as_str(), format!("{e:#}")),
            );
            return;
        }
    };
    let mut pub_match = match PubMatch::attach(&s2c_pub, wake_tx) {
        Ok(m) => m,
        Err(e) => {
            if let Some(cb) = on_close {
                cb("bus_down", open_start.elapsed());
            }
            send_open_reply(
                &msg,
                &StreamOpenReply::err(StreamErrorCode::BusDown.as_str(), format!("{e:#}")),
            );
            return;
        }
    };
    rx_state.notify_on_peer_terminal(pub_match.terminal_notifier());

    // Flush router so `c2s` subscriber is installed on our router before replying ok.
    if let Err(e) = shared.conn.flush_timeout(shared.cfg.open_timeout) {
        if let Some(cb) = on_close {
            cb("bus_down", open_start.elapsed());
        }
        send_open_reply(
            &msg,
            &StreamOpenReply::err(StreamErrorCode::BusDown.as_str(), format!("{e:#}")),
        );
        return;
    }

    // B2 step 2d: confirm caller's `s2c` subscriber is routed to us before replying
    // ok (0 extra wait when already present; closes 2-hop hub declaration overtaking).
    let (match_ctx, match_cancel) = Context::with_timeout(&abort_ctx, shared.cfg.open_timeout);
    let match_res = pub_match.wait_matched(&match_ctx);
    match_cancel.cancel();
    if let Err(cerr) = match_res {
        let (code, why) = match cerr {
            ContextError::DeadlineExceeded => (StreamErrorCode::Timeout, "open_timeout"),
            ContextError::Canceled => (StreamErrorCode::HostOffline, abort.reason()),
        };
        if let Some(cb) = on_close {
            cb(why, open_start.elapsed());
        }
        send_open_reply(
            &msg,
            &StreamOpenReply::err(
                code.as_str(),
                format!("caller s2c subscriber not ready: {why}"),
            ),
        );
        return;
    }

    // B2 step 2e: reply ok, then enter StreamPump on this thread.
    send_open_reply(&msg, &StreamOpenReply::ok(shared.cfg.window));
    drop(msg);

    let reason = run_stream_pump(
        PumpParts {
            role: PumpRole::Target,
            tx_pub: s2c_pub,
            pub_match,
            _rx_sub: c2s_sub,
            stream_token: None,
            rx_state,
            wake_rd,
            abort,
            abort_ctx,
            peer_init_window: req.init_window.min(STREAM_WINDOW),
            rx_window_limit: shared.cfg.window,
            #[cfg(test)]
            loop_iters: None,
            #[cfg(test)]
            on_drain_mid: None,
            #[cfg(feature = "test-seams")]
            suppress_rst: Some(Arc::clone(&shared.suppress_rst)),
            #[cfg(all(test, not(feature = "test-seams")))]
            suppress_rst: None,
        },
        local_sock,
        Vec::new(),
    );

    if let Some(cb) = on_close {
        cb(reason, open_start.elapsed());
    }
}

// ---------------------------------------------------------------------------
// LinkTracker & OpenedStream: caller-side dialer, watch_links, and probe
// ---------------------------------------------------------------------------

struct WatcherSlot {
    tx: std::sync::mpsc::SyncSender<LinkFeedEvent>,
    wake: Option<WakeSender>,
}

impl WatcherSlot {
    fn send(&self, ev: LinkFeedEvent) -> bool {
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

struct LinkState {
    bus_up: bool,
    session_id: u64,
    conn: Option<Conn>,
    alive_conn: Option<Conn>,
    alive_hosts: HashSet<String>,
    serves_stream_hosts: HashSet<String>,
    serves_dp_hosts: HashSet<String>,
    seen_hosts: HashSet<String>,
    known_hosts: HashSet<String>,
    ready_hosts: HashSet<String>,
    link_ver: HashMap<String, u64>,
    down_reasons: HashMap<String, &'static str>,
    last_down_at: HashMap<String, Instant>,
    last_up_at: HashMap<String, Instant>,
    /// Per-host down reason armed before `probe("wake" | "network")` tagged with
    /// the probe's generation (L8 + Round 2 E): consumed by that host's next
    /// liveliness DELETE, cleared on its next `up`, or cleared by the session
    /// thread when that probe generation's FIFO barrier arrives.
    pending_probe_down_reason: HashMap<String, (u64, &'static str)>,
    /// Probe generations whose FIFO barrier has been processed by the session
    /// thread and not yet collected by the waiting `probe()` caller.
    cleared_probe_gens: HashSet<u64>,
    next_watcher_id: u64,
    watchers: HashMap<u64, WatcherSlot>,
    outgoing: HashMap<String, HashMap<String, StreamAbort>>,
    active_pumps: usize,
    #[cfg(feature = "test-seams")]
    outgoing_rx: HashMap<(String, String), Arc<RxState>>,
}

/// Deferred `wake-timeline: host_ready` log payload returned by
/// `LinkState::maybe_mark_ready` / `maybe_mark_down` so callers emit tracing
/// I/O strictly after broadcasting, notifying condvars, and dropping the
/// `LinkState` mutex.
struct HostReadyLog {
    host: String,
    up: bool,
    reason: &'static str,
    ver: u64,
    since_down_ms: Option<u64>,
    since_up_ms: Option<u64>,
}

impl HostReadyLog {
    fn emit(&self) {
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
    fn new() -> Self {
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
            pending_probe_down_reason: HashMap::new(),
            cleared_probe_gens: HashSet::new(),
            next_watcher_id: 1,
            watchers: HashMap::new(),
            outgoing: HashMap::new(),
            active_pumps: 0,
            #[cfg(feature = "test-seams")]
            outgoing_rx: HashMap::new(),
        }
    }

    fn bump_ver(&mut self, host: &str) -> u64 {
        let v = self.link_ver.entry(host.to_string()).or_insert(0);
        *v += 1;
        *v
    }

    fn broadcast(&mut self, ev: LinkFeedEvent) {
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

    fn maybe_mark_ready(&mut self, host: &str) -> Option<HostReadyLog> {
        if self.alive_hosts.contains(host)
            && self.serves_stream_hosts.contains(host)
            && self.ready_hosts.insert(host.to_string())
        {
            self.down_reasons.remove(host);
            self.pending_probe_down_reason.remove(host);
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

    fn maybe_mark_down(
        &mut self,
        host: &str,
        explicit_reason: Option<&'static str>,
    ) -> Option<HostReadyLog> {
        let reason = match explicit_reason {
            Some(r) => r,
            None => self
                .pending_probe_down_reason
                .remove(host)
                .map(|(_, r)| r)
                .unwrap_or("host_offline"),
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
            .remove(&self.id);
    }
}

struct OutgoingGuard {
    tracker: Arc<LinkTracker>,
    target: String,
    stream_id: String,
    counted_pump: bool,
}

impl Drop for OutgoingGuard {
    fn drop(&mut self) {
        let mut st = self.tracker.state.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(by_id) = st.outgoing.get_mut(&self.target) {
            by_id.remove(&self.stream_id);
            if by_id.is_empty() {
                st.outgoing.remove(&self.target);
            }
        }
        #[cfg(feature = "test-seams")]
        st.outgoing_rx
            .remove(&(self.target.clone(), self.stream_id.clone()));
        if self.counted_pump {
            st.active_pumps = st.active_pumps.saturating_sub(1);
            if st.active_pumps == 0 {
                self.tracker.pumps_cv.notify_all();
            }
        }
    }
}

/// An opened outgoing bus stream ready to bridge a local [`UnixStream`].
///
/// Dropping without calling [`OpenedStream::run_pump`] cleanly undeclares its
/// subscriber and `rmux/<caller>/stream/<id>` liveliness token and removes it
/// from [`LinkTracker`].
pub struct OpenedStream {
    parts: PumpParts,
    _guard: OutgoingGuard,
}

impl OpenedStream {
    /// Random stream identifier (`rmux/<caller>/stream/<id>`).
    pub fn stream_id(&self) -> &str {
        &self._guard.stream_id
    }

    /// Canonical target host name resolved when opening this stream.
    pub fn target_host(&self) -> &str {
        &self._guard.target
    }

    /// Runs the non-blocking credit-windowed byte pump on the current thread
    /// until EOF, `[FIN]`, `[RST]`, protocol error, liveliness `DELETE`, or shutdown.
    /// `initial_rx` carries any bytes already read from `local_sock` past the
    /// dial header line.
    pub fn run_pump(self, local_sock: UnixStream, initial_rx: Vec<u8>) -> &'static str {
        let _guard = self._guard;
        run_stream_pump(self.parts, local_sock, initial_rx)
    }

    /// Manually undeclares the per-stream liveliness token `rmux/<caller>/stream/<id>`
    /// while leaving the pump running (for tests verifying B3 token DELETE teardown).
    #[cfg(feature = "test-seams")]
    #[doc(hidden)]
    pub fn drop_stream_token_early(&mut self) {
        if let Some(mut tok) = self.parts.stream_token.take() {
            let _ = tok.undeclare();
        }
    }
}

/// Tracks remote host readiness (`alive` AND `serves/stream`), drives
/// `watch_links` and `probe`, and opens outgoing streams with B1/B2/B3 guarantees.
#[cfg(feature = "test-seams")]
type BarrierWaitHook = Arc<dyn Fn() + Send + Sync>;

pub type PeerLinkUpHook = Arc<dyn Fn(&str) + Send + Sync>;

pub struct LinkTracker {
    own_host: String,
    bus_dir: Option<PathBuf>,
    window: u32,
    open_timeout: Duration,
    tracker_nonce: [u8; 16],
    stop_ctx: Context,
    stop_cancel: CancelFn,
    next_session_id: AtomicU64,
    next_probe_gen: AtomicU64,
    state: Mutex<LinkState>,
    state_cv: Condvar,
    pumps_cv: Condvar,
    on_peer_link_up: Mutex<Option<PeerLinkUpHook>>,
    #[cfg(feature = "test-seams")]
    drop_probe_barrier: AtomicBool,
    #[cfg(feature = "test-seams")]
    on_barrier_wait: Mutex<Option<BarrierWaitHook>>,
}

fn random_tracker_nonce() -> [u8; 16] {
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

fn encode_probe_barrier(nonce: &[u8; 16], session_id: u64, pgen: u64) -> [u8; 32] {
    let mut payload = [0u8; 32];
    payload[0..16].copy_from_slice(nonce);
    payload[16..24].copy_from_slice(&session_id.to_be_bytes());
    payload[24..32].copy_from_slice(&pgen.to_be_bytes());
    payload
}

fn parse_probe_barrier(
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

        let flush_key = crate::contract::subject_local(&self.own_host, "flush");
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
        let mut sub = alive_conn.subscribe_keys(&[
            SubscribeKey::Alive(subject_alive("*")),
            SubscribeKey::Alive(subject_serves("*", OP_STREAM)),
            SubscribeKey::Alive(serves_dp_key("*")),
            SubscribeKey::Put(probe_barrier_key.clone()),
        ])?;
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
            st.pending_probe_down_reason.clear();
            st.cleared_probe_gens.clear();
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
                let (aborts, ready_logs): (Vec<StreamAbort>, Vec<HostReadyLog>) = {
                    let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
                    if st.session_id != session_id {
                        break;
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
                    st.pending_probe_down_reason.clear();
                    st.cleared_probe_gens.clear();
                    self.state_cv.notify_all();
                    let aborts = st
                        .outgoing
                        .values()
                        .flat_map(|m| m.values().cloned())
                        .collect();
                    (aborts, logs)
                };
                for a in aborts {
                    a.trigger("liveliness_dropped");
                }
                for log in ready_logs {
                    log.emit();
                }
                drop(sub);
                match alive_conn.subscribe_keys(&[
                    SubscribeKey::Alive(subject_alive("*")),
                    SubscribeKey::Alive(subject_serves("*", OP_STREAM)),
                    SubscribeKey::Alive(serves_dp_key("*")),
                    SubscribeKey::Put(probe_barrier_key.clone()),
                ]) {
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
                #[cfg(feature = "test-seams")]
                if self.drop_probe_barrier.load(Ordering::SeqCst) {
                    continue;
                }
                if let Some(pgen) = parse_probe_barrier(&msg.data, &self.tracker_nonce, session_id)
                {
                    let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
                    if st.session_id == session_id {
                        st.pending_probe_down_reason.retain(|_, (g, _)| *g != pgen);
                        st.cleared_probe_gens.insert(pgen);
                        self.state_cv.notify_all();
                    }
                }
                continue;
            }

            let deleted = msg.is_delete();
            let alive_host = host_of_key(&msg.subject, "alive");
            if !alive_host.is_empty() {
                // L2: never report this bus's own host in `watch_links`.
                if alive_host.eq_ignore_ascii_case(&self.own_host) {
                    continue;
                }
                let (since_down_ms, ready_log, aborts) = {
                    let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
                    if st.session_id != session_id {
                        break;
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
                        let aborts = st
                            .outgoing
                            .get(alive_host)
                            .map(|m| m.values().cloned().collect())
                            .unwrap_or_default();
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
                continue;
            }
            let serves_dp_host = host_of_key(&msg.subject, &serves_dp_suffix);
            if !serves_dp_host.is_empty() {
                if serves_dp_host.eq_ignore_ascii_case(&self.own_host) {
                    continue;
                }
                {
                    let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
                    if st.session_id != session_id {
                        break;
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
                continue;
            }
            let serves_host = host_of_key(&msg.subject, &serves_suffix);
            if !serves_host.is_empty() {
                // L2: never report this bus's own host in `watch_links`.
                if serves_host.eq_ignore_ascii_case(&self.own_host) {
                    continue;
                }
                let (since_down_ms, ready_log) = {
                    let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
                    if st.session_id != session_id {
                        break;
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
                            Some(
                                st.pending_probe_down_reason
                                    .remove(serves_host)
                                    .map(|(_, r)| r)
                                    .unwrap_or("not_ready"),
                            )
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
            }
        }

        self.mark_bus_down(session_id);
        Ok(())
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
            st.pending_probe_down_reason.clear();
            st.cleared_probe_gens.clear();
            st.broadcast(LinkFeedEvent::Bus { up: false });
            self.state_cv.notify_all();
            st.outgoing
                .values()
                .flat_map(|m| m.values().cloned())
                .collect()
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
            let id = st.next_watcher_id;
            st.next_watcher_id += 1;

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
        LinkSubscription {
            tracker: Arc::clone(self),
            id,
            rx,
            wake_rd,
            wake_tx,
        }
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
                for h in hosts {
                    st.pending_probe_down_reason.insert(h, (pgen, dr));
                }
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
                st.pending_probe_down_reason.retain(|_, (g, _)| *g != pgen);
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
                st.pending_probe_down_reason.retain(|_, (g, _)| *g != pgen);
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

    fn wait_probe_barrier(&self, session_id: u64, pgen: u64, mut on_wait: impl FnMut()) {
        let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let deadline = Instant::now() + self.open_timeout;
        while !st.cleared_probe_gens.remove(&pgen)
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
        st.pending_probe_down_reason.retain(|_, (g, _)| *g != pgen);
    }

    fn is_known_host_in_memory(st: &LinkState, host: &str) -> bool {
        st.alive_hosts.contains(host)
            || st.serves_stream_hosts.contains(host)
            || st.seen_hosts.contains(host)
            || st.known_hosts.contains(host)
    }

    /// Returns a link-wait error code only when `LinkTracker`'s own gate
    /// currently considers `host` down or not ready (meaning a `watch_links`
    /// transition backs waiting for it). Returns `None` when `bus_up`,
    /// `alive`, and `serves_stream` are all true and the tracker is not
    /// stopping.
    fn gate_down_code(&self, host: &str) -> Option<StreamErrorCode> {
        if self.stop_ctx.is_done() {
            return Some(StreamErrorCode::BusDown);
        }
        let st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if !st.bus_up {
            Some(StreamErrorCode::BusDown)
        } else if !st.alive_hosts.contains(host) {
            Some(StreamErrorCode::HostOffline)
        } else if !st.serves_stream_hosts.contains(host) {
            Some(StreamErrorCode::NotReady)
        } else {
            None
        }
    }

    /// Clamps non-gate failures (local resource/Zenoh setup errors or remote
    /// `StreamOpenReply` rejections) to `LinkTracker`'s gate state. While the
    /// gate still shows `host` alive and serving, link-wait codes (`BusDown`,
    /// `HostOffline`, `NotReady`) map to [`StreamErrorCode::Refused`] so
    /// callers fail loud with `message` rather than parking on a `watch_links`
    /// transition that will not arrive. In the narrow race where `op_conn`
    /// fails or a stopping remote target replies before `alive_conn` processes
    /// the corresponding bus-down or liveliness-`DELETE` event, this
    /// deliberately accepts failing loud with `Refused` over risking an
    /// unbounded wait.
    fn clamp_error_to_gate(
        &self,
        host: &str,
        code: StreamErrorCode,
        message: impl Into<String>,
    ) -> StreamDialError {
        let final_code = match code {
            StreamErrorCode::BusDown | StreamErrorCode::HostOffline | StreamErrorCode::NotReady => {
                self.gate_down_code(host)
                    .unwrap_or(StreamErrorCode::Refused)
            }
            other => other,
        };
        StreamDialError::new(final_code, message)
    }

    /// Checks B1 readiness (`bus_up`, known host, `alive`, `serves/stream`)
    /// without opening a Zenoh stream yet, returning `(canonical_host,
    /// Ok(peer_serves_dp))` when the host is ready to dial.
    pub fn check_dial_gate(
        &self,
        raw_host: &str,
        service: &str,
    ) -> (String, Result<bool, StreamDialError>) {
        let host = match &self.bus_dir {
            Some(dir) => canonical_host(dir, &self.own_host, raw_host),
            None => raw_host.to_string(),
        };
        if let Err(e) = validate_host(&host) {
            return (
                host,
                Err(StreamDialError::new(
                    StreamErrorCode::NoHost,
                    format!("{e:#}"),
                )),
            );
        }
        if host.eq_ignore_ascii_case(&self.own_host) {
            return (
                host.clone(),
                Err(StreamDialError::new(
                    StreamErrorCode::Local,
                    format!("host {host} is this bus's own host: dial the termd socket directly"),
                )),
            );
        }
        if let Err(e) = validate_stream_service(service) {
            return (
                host,
                Err(StreamDialError::new(
                    StreamErrorCode::BadRequest,
                    format!("{e:#}"),
                )),
            );
        }
        let gate: Result<bool, Option<StreamDialError>> = {
            let st = self.state.lock().unwrap_or_else(|e| e.into_inner());
            if !st.bus_up || st.conn.is_none() {
                Err(Some(StreamDialError::new(
                    StreamErrorCode::BusDown,
                    "local bus is not connected",
                )))
            } else if !Self::is_known_host_in_memory(&st, &host) {
                Err(None)
            } else if !st.alive_hosts.contains(&host) {
                Err(Some(StreamDialError::new(
                    StreamErrorCode::HostOffline,
                    format!("host {host} is offline"),
                )))
            } else if !st.serves_stream_hosts.contains(&host) {
                Err(Some(StreamDialError::new(
                    StreamErrorCode::NotReady,
                    format!("host {host} is not advertising serves/stream yet"),
                )))
            } else {
                Ok(st.serves_dp_hosts.contains(&host))
            }
        };
        let res = match gate {
            Ok(serves_dp) => Ok(serves_dp),
            Err(Some(e)) => Err(e),
            Err(None) => {
                let trusted = self.bus_dir.as_deref().is_some_and(|dir| {
                    load_peers(dir)
                        .unwrap_or_default()
                        .iter()
                        .any(|p| p.host == host)
                });
                if trusted {
                    Err(StreamDialError::new(
                        StreamErrorCode::HostOffline,
                        format!("host {host} is offline"),
                    ))
                } else {
                    Err(StreamDialError::new(
                        StreamErrorCode::NoHost,
                        format!("unknown host {host:?}"),
                    ))
                }
            }
        };
        (host, res)
    }

    /// Opens a remote byte stream to `(raw_host, service)` following strict
    /// B1 readiness checks and B2 open ordering, also returning the canonical
    /// target host resolved once from `bus_dir` so callers do not re-read peer
    /// files on disk for logging.
    pub fn open_with_host(
        self: &Arc<Self>,
        raw_host: &str,
        service: &str,
    ) -> (String, Result<OpenedStream, StreamDialError>) {
        let host = match &self.bus_dir {
            Some(dir) => canonical_host(dir, &self.own_host, raw_host),
            None => raw_host.to_string(),
        };
        let res = self.open_resolved(&host, service);
        (host, res)
    }

    /// Opens a remote byte stream to `(raw_host, service)` following strict
    /// B1 readiness checks and B2 open ordering.
    ///
    /// Returns [`StreamErrorCode::Local`] if `raw_host` resolves to this bus's
    /// own host (local callers dial their termd socket directly),
    /// [`StreamErrorCode::NotReady`] if the host is `alive` without
    /// `serves/stream`, and [`StreamErrorCode::Timeout`] if the one-shot open
    /// query or subscriber matching wait expires while the link stays up.
    pub fn open(
        self: &Arc<Self>,
        raw_host: &str,
        service: &str,
    ) -> Result<OpenedStream, StreamDialError> {
        self.open_with_host(raw_host, service).1
    }

    fn open_resolved(
        self: &Arc<Self>,
        host: &str,
        service: &str,
    ) -> Result<OpenedStream, StreamDialError> {
        if let Err(e) = validate_host(host) {
            return Err(StreamDialError::new(
                StreamErrorCode::NoHost,
                format!("{e:#}"),
            ));
        }
        if host.eq_ignore_ascii_case(&self.own_host) {
            return Err(StreamDialError::new(
                StreamErrorCode::Local,
                format!("host {host} is this bus's own host: dial the termd socket directly"),
            ));
        }
        if let Err(e) = validate_stream_service(service) {
            return Err(StreamDialError::new(
                StreamErrorCode::BadRequest,
                format!("{e:#}"),
            ));
        }

        // B1 readiness gate: check bus_up, known host, alive, and serves/stream.
        // Keep `load_peers` disk I/O strictly outside the `LinkState` lock (Nit 4).
        let gate: Result<Conn, Option<StreamDialError>> = {
            let st = self.state.lock().unwrap_or_else(|e| e.into_inner());
            let Some(conn) = st.conn.clone() else {
                return Err(StreamDialError::new(
                    StreamErrorCode::BusDown,
                    "local bus is not connected",
                ));
            };
            if !Self::is_known_host_in_memory(&st, host) {
                Err(None)
            } else if !st.alive_hosts.contains(host) {
                Err(Some(StreamDialError::new(
                    StreamErrorCode::HostOffline,
                    format!("host {host} is offline"),
                )))
            } else if !st.serves_stream_hosts.contains(host) {
                Err(Some(StreamDialError::new(
                    StreamErrorCode::NotReady,
                    format!("host {host} is not advertising serves/stream yet"),
                )))
            } else {
                Ok(conn)
            }
        };
        let conn = match gate {
            Ok(c) => c,
            Err(Some(e)) => return Err(e),
            Err(None) => {
                let trusted = self.bus_dir.as_deref().is_some_and(|dir| {
                    load_peers(dir)
                        .unwrap_or_default()
                        .iter()
                        .any(|p| p.host == host)
                });
                if trusted {
                    return Err(StreamDialError::new(
                        StreamErrorCode::HostOffline,
                        format!("host {host} is offline"),
                    ));
                }
                return Err(StreamDialError::new(
                    StreamErrorCode::NoHost,
                    format!("unknown host {host:?}"),
                ));
            }
        };

        let caller = conn.caller().to_string();
        let stream_id = random_stream_id().map_err(|e| {
            self.clamp_error_to_gate(host, StreamErrorCode::BusDown, format!("{e:#}"))
        })?;
        let (wake_rd, wake_tx) = wake_pipe().map_err(|e| {
            self.clamp_error_to_gate(
                host,
                StreamErrorCode::BusDown,
                format!("allocating wake pipe: {e}"),
            )
        })?;
        let (abort, abort_ctx) = StreamAbort::new(&self.stop_ctx, wake_tx.clone());
        let rx_state = RxState::new(self.window, wake_tx.clone());

        let c2s_key = subject_stream_data(host, &caller, &stream_id, STREAM_DIR_C2S);
        let s2c_key = subject_stream_data(host, &caller, &stream_id, STREAM_DIR_S2C);
        let token_key = subject_stream_token(&caller, &stream_id);
        let open_key = subject_stream_open(host, &caller);

        // Register outgoing stream BEFORE sending open query so a target `alive`
        // DELETE or local bus drop mid-handshake cancels `abort_ctx` immediately.
        let guard = {
            let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
            if !st.bus_up {
                return Err(StreamDialError::new(
                    StreamErrorCode::BusDown,
                    "local bus disconnected",
                ));
            }
            if !st.alive_hosts.contains(host) {
                return Err(StreamDialError::new(
                    StreamErrorCode::HostOffline,
                    format!("host {host} went offline"),
                ));
            }
            if !st.serves_stream_hosts.contains(host) {
                return Err(StreamDialError::new(
                    StreamErrorCode::NotReady,
                    format!("host {host} stopped advertising serves/stream"),
                ));
            }
            st.outgoing
                .entry(host.to_string())
                .or_default()
                .insert(stream_id.clone(), abort.clone());
            #[cfg(feature = "test-seams")]
            st.outgoing_rx
                .insert((host.to_string(), stream_id.clone()), Arc::clone(&rx_state));
            st.active_pumps += 1;
            OutgoingGuard {
                tracker: Arc::clone(self),
                target: host.to_string(),
                stream_id: stream_id.clone(),
                counted_pump: true,
            }
        };

        let open_deadline = Instant::now() + self.open_timeout;

        // B2 step 1: declare `s2c` subscriber, `c2s` publisher (with matching
        // listener), and `rmux/<caller>/stream/<id>` token, then flush router
        // BEFORE sending the open query.
        let s2c_sub =
            declare_stream_subscriber(&conn, &s2c_key, Arc::clone(&rx_state)).map_err(|e| {
                self.clamp_error_to_gate(host, StreamErrorCode::BusDown, format!("{e:#}"))
            })?;
        let c2s_pub = declare_stream_publisher(&conn, &c2s_key).map_err(|e| {
            self.clamp_error_to_gate(host, StreamErrorCode::BusDown, format!("{e:#}"))
        })?;
        let mut pub_match = PubMatch::attach(&c2s_pub, wake_tx).map_err(|e| {
            self.clamp_error_to_gate(host, StreamErrorCode::BusDown, format!("{e:#}"))
        })?;
        rx_state.notify_on_peer_terminal(pub_match.terminal_notifier());
        let stream_token = conn.declare_alive(&token_key).map_err(|e| {
            self.clamp_error_to_gate(host, StreamErrorCode::BusDown, format!("{e:#}"))
        })?;
        conn.flush_timeout(self.open_timeout).map_err(|e| {
            self.clamp_error_to_gate(host, StreamErrorCode::BusDown, format!("{e:#}"))
        })?;

        // B2 step 2: send one-shot open query bounded by `self.open_timeout`.
        let req_payload = serde_json::to_vec(&StreamOpenRequest {
            service: service.to_string(),
            stream_id: stream_id.clone(),
            init_window: self.window,
        })
        .map_err(|e| {
            StreamDialError::new(
                StreamErrorCode::BadRequest,
                format!("encoding stream open request: {e}"),
            )
        })?;

        let rem = open_deadline.saturating_duration_since(Instant::now());
        if rem.is_zero() {
            return Err(StreamDialError::new(
                StreamErrorCode::Timeout,
                format!("stream open to {host} timed out before sending query"),
            ));
        }
        let replies = conn
            .session()
            .get(&open_key)
            .payload(req_payload)
            .consolidation(ConsolidationMode::None)
            .timeout(rem.saturating_add(OPEN_GET_TIMEOUT_MARGIN))
            .wait()
            .map_err(|e| {
                self.clamp_error_to_gate(host, StreamErrorCode::BusDown, format!("{e}"))
            })?;

        let (query_ctx, query_cancel) = Context::with_timeout(&abort_ctx, rem);
        let reply_bytes = block_on(async {
            let mut err_reply: Option<String> = None;
            loop {
                tokio::select! {
                    biased;
                    cerr = query_ctx.done() => return Err(OpenQueryErr::Context(cerr)),
                    r = replies.recv_async() => match r {
                        Ok(reply) => match reply.result() {
                            Ok(sample) => return Ok(sample.payload().to_bytes().into_owned()),
                            Err(e) => {
                                err_reply = Some(
                                    String::from_utf8_lossy(&e.payload().to_bytes()).into_owned(),
                                );
                            }
                        },
                        Err(_) => {
                            return Err(match err_reply {
                                Some(m) => OpenQueryErr::ErrorReply(m),
                                None => OpenQueryErr::Unanswered,
                            });
                        }
                    },
                }
            }
        });
        query_cancel.cancel();

        let raw_reply = match reply_bytes {
            Ok(b) => b,
            Err(OpenQueryErr::Unanswered) => {
                let st = self.state.lock().unwrap_or_else(|e| e.into_inner());
                if !st.bus_up {
                    return Err(StreamDialError::new(
                        StreamErrorCode::BusDown,
                        "local bus disconnected",
                    ));
                }
                if !st.alive_hosts.contains(host) {
                    return Err(StreamDialError::new(
                        StreamErrorCode::HostOffline,
                        format!("host {host} is offline"),
                    ));
                }
                if !st.serves_stream_hosts.contains(host) {
                    return Err(StreamDialError::new(
                        StreamErrorCode::NotReady,
                        format!("host {host} stopped advertising serves/stream"),
                    ));
                }
                return Err(StreamDialError::new(
                    StreamErrorCode::Refused,
                    format!("host {host} did not answer stream open (ACL or --remote-ops)"),
                ));
            }
            Err(OpenQueryErr::Context(ContextError::DeadlineExceeded)) => {
                return Err(StreamDialError::new(
                    StreamErrorCode::Timeout,
                    format!(
                        "host {host} did not answer stream open within {}s",
                        self.open_timeout.as_secs()
                    ),
                ));
            }
            Err(OpenQueryErr::Context(ContextError::Canceled)) => {
                let code = if self.stop_ctx.is_done() || abort.reason() == "bus_down" {
                    StreamErrorCode::BusDown
                } else {
                    StreamErrorCode::HostOffline
                };
                return Err(StreamDialError::new(
                    code,
                    format!("stream open to {host} aborted: {}", abort.reason()),
                ));
            }
            Err(OpenQueryErr::ErrorReply(m)) => {
                return Err(StreamDialError::new(StreamErrorCode::Refused, m));
            }
        };

        let reply: StreamOpenReply = serde_json::from_slice(&raw_reply).map_err(|e| {
            StreamDialError::new(
                StreamErrorCode::Refused,
                format!("invalid stream open reply from {host}: {e}"),
            )
        })?;
        if !reply.ok {
            let msg = if reply.message.is_empty() {
                format!("host {host} refused stream open ({})", reply.code)
            } else {
                reply.message
            };
            return Err(self.clamp_error_to_gate(host, StreamErrorCode::parse(&reply.code), msg));
        }
        if reply.init_window == 0 || reply.init_window > STREAM_WINDOW {
            return Err(StreamDialError::new(
                StreamErrorCode::Refused,
                format!(
                    "host {host} returned invalid init_window {}",
                    reply.init_window
                ),
            ));
        }

        // B2 step 3: confirm target's `c2s` subscriber is routed to us before
        // returning ok / publishing `DATA` (0 extra wait when already present;
        // closes 2-hop Reply overtaking DeclareSubscriber).
        let rem2 = open_deadline.saturating_duration_since(Instant::now());
        let (match_ctx, match_cancel) = Context::with_timeout(&abort_ctx, rem2);
        let match_res = pub_match.wait_matched(&match_ctx);
        match_cancel.cancel();
        if let Err(cerr) = match_res {
            return Err(match cerr {
                ContextError::DeadlineExceeded => StreamDialError::new(
                    StreamErrorCode::Timeout,
                    format!("timed out waiting for {host} c2s subscriber match"),
                ),
                ContextError::Canceled => {
                    let code = if self.stop_ctx.is_done() || abort.reason() == "bus_down" {
                        StreamErrorCode::BusDown
                    } else {
                        StreamErrorCode::HostOffline
                    };
                    StreamDialError::new(
                        code,
                        format!("stream open to {host} aborted: {}", abort.reason()),
                    )
                }
            });
        }

        Ok(OpenedStream {
            parts: PumpParts {
                role: PumpRole::Caller,
                tx_pub: c2s_pub,
                pub_match,
                _rx_sub: s2c_sub,
                stream_token: Some(stream_token),
                rx_state,
                wake_rd,
                abort,
                abort_ctx,
                peer_init_window: reply.init_window.min(STREAM_WINDOW),
                rx_window_limit: self.window,
                #[cfg(test)]
                loop_iters: None,
                #[cfg(test)]
                on_drain_mid: None,
                #[cfg(any(test, feature = "test-seams"))]
                suppress_rst: None,
            },
            _guard: guard,
        })
    }

    /// Current outgoing stream counts (total and per target host).
    pub fn outgoing_counts(&self) -> (usize, BTreeMap<String, usize>) {
        let st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let mut by_host = BTreeMap::new();
        let mut total = 0usize;
        for (h, m) in &st.outgoing {
            if !m.is_empty() {
                total += m.len();
                by_host.insert(h.clone(), m.len());
            }
        }
        (total, by_host)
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
        st.outgoing_rx
            .values()
            .map(|r| r.buffered_bytes())
            .max()
            .unwrap_or(0)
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
            for (_, slot) in st.watchers.drain() {
                if let Some(w) = slot.wake {
                    w.wake();
                }
            }
            // M1: wake any `probe()` parked in `wait_probe_barrier` (and any
            // `wait_host_alive` waiter) immediately instead of waiting for `open_timeout`.
            self.state_cv.notify_all();
            st.outgoing
                .values()
                .flat_map(|m| m.values().cloned())
                .collect()
        };
        for a in aborts {
            a.trigger("shutdown");
        }
        let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        while st.active_pumps > 0 {
            st = self.pumps_cv.wait(st).unwrap_or_else(|e| e.into_inner());
        }
    }
}

enum OpenQueryErr {
    Unanswered,
    Context(ContextError),
    ErrorReply(String),
}

/// Convenience wrapper running a [`LinkTracker`] on one live bus session (used
/// by tests and single-session callers).
pub struct StreamDialer {
    tracker: Arc<LinkTracker>,
    thread: Mutex<Option<JoinHandle<()>>>,
}

impl StreamDialer {
    /// Starts a [`LinkTracker`] on paired connections `(alive_conn, op_conn)`
    /// and waits until the liveliness subscription is attached and flushed.
    pub fn start(
        own_host: impl Into<String>,
        bus_dir: Option<PathBuf>,
        alive_conn: Conn,
        op_conn: Conn,
    ) -> anyhow::Result<Self> {
        Self::start_with_options(
            own_host,
            bus_dir,
            STREAM_WINDOW,
            DEFAULT_RPC_TIMEOUT,
            alive_conn,
            op_conn,
        )
    }

    pub fn start_with_options(
        own_host: impl Into<String>,
        bus_dir: Option<PathBuf>,
        window: u32,
        open_timeout: Duration,
        alive_conn: Conn,
        op_conn: Conn,
    ) -> anyhow::Result<Self> {
        let tracker = LinkTracker::with_options(own_host, bus_dir, window, open_timeout);
        let ready = tracker.subscribe_links();
        let tracker_cl = Arc::clone(&tracker);
        let thread = std::thread::Builder::new()
            .name("bus-stream-links".to_string())
            .spawn(move || {
                let _ = tracker_cl.run_session(alive_conn, op_conn, &Context::background());
            })
            .map_err(|e| anyhow::anyhow!("spawning stream link tracker: {e}"))?;

        // Wait (event-driven, zero sleeps) for `Bus { up: true }` from `run_session`.
        while let Some(ev) = ready.recv() {
            if ev == (LinkFeedEvent::Bus { up: true }) {
                break;
            }
        }
        drop(ready);

        Ok(Self {
            tracker,
            thread: Mutex::new(Some(thread)),
        })
    }

    pub fn tracker(&self) -> &Arc<LinkTracker> {
        &self.tracker
    }

    pub fn open(&self, host: &str, service: &str) -> Result<OpenedStream, StreamDialError> {
        self.tracker.open(host, service)
    }

    pub fn subscribe_links(&self) -> LinkSubscription {
        self.tracker.subscribe_links()
    }

    pub fn stop(&self) {
        self.tracker.stop();
        if let Some(t) = self.thread.lock().unwrap_or_else(|e| e.into_inner()).take() {
            let _ = t.join();
        }
    }
}

impl Drop for StreamDialer {
    fn drop(&mut self) {
        self.stop();
    }
}

#[cfg(test)]
mod wire_tests {
    use std::io::{Read, Write};
    use std::sync::mpsc;

    use super::*;
    use crate::contract::{
        STREAM_DIR_C2S, STREAM_DIR_S2C, stream_open_caller_of, stream_token_parts,
        subject_stream_data, subject_stream_open, subject_stream_open_any_caller,
        subject_stream_token, validate_stream_id, validate_stream_service,
    };

    const UNIT_TIMEOUT: Duration = Duration::from_secs(10);

    /// Reads `sock` to its end, waiting in `poll` before each read. macOS now and
    /// then doesn't wake a reader blocked in `recv` when the peer half-closes and
    /// keeps its socket open; one in `poll` is woken every time.
    fn read_to_end(sock: &mut UnixStream, out: &mut Vec<u8>) {
        let mut buf = [0u8; 16 * 1024];
        loop {
            let mut pfd = libc::pollfd {
                fd: sock.as_raw_fd(),
                events: libc::POLLIN,
                revents: 0,
            };
            // SAFETY: one valid pollfd, owned here, on an open socket.
            let rc = unsafe { libc::poll(&raw mut pfd, 1, -1) };
            if rc < 0 {
                let e = io::Error::last_os_error();
                assert_eq!(e.kind(), io::ErrorKind::Interrupted, "poll: {e}");
                continue;
            }
            match sock.read(&mut buf) {
                Ok(0) => return,
                Ok(n) => out.extend_from_slice(&buf[..n]),
                Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
                Err(e) => panic!("read: {e}"),
            }
        }
    }

    /// Opens an isolated in-process Zenoh session (scouting and listeners
    /// disabled, no network, no firewall prompt on macOS, no external
    /// `agent-busd` binary) for portable pump unit tests.
    fn in_process_zenoh_session() -> zenoh::Session {
        let mut cfg = zenoh::Config::default();
        cfg.insert_json5("scouting/multicast/enabled", "false")
            .unwrap();
        cfg.insert_json5("scouting/gossip/enabled", "false")
            .unwrap();
        cfg.insert_json5("listen/endpoints", "[]").unwrap();
        zenoh::open(cfg).wait().unwrap()
    }

    fn make_pump_parts(
        session: &zenoh::Session,
        role: PumpRole,
        tx_key: &str,
        rx_key: &str,
        window: u32,
        loop_iters: Option<Arc<AtomicU64>>,
    ) -> (PumpParts, Arc<RxState>, StreamAbort) {
        let (wake_rd, wake_tx) = wake_pipe().unwrap();
        let (abort, abort_ctx) = StreamAbort::new(&Context::background(), wake_tx.clone());
        let rx_state = RxState::new(window, wake_tx.clone());
        let rx_cb = Arc::clone(&rx_state);
        let rx_sub = session
            .declare_subscriber(rx_key.to_string())
            .callback(move |s| rx_cb.on_sample(&s))
            .wait()
            .unwrap();
        let tx_pub = session
            .declare_publisher(tx_key.to_string())
            .congestion_control(CongestionControl::Block)
            .priority(STREAM_PRIORITY)
            .wait()
            .unwrap();
        let pub_match = PubMatch::attach(&tx_pub, wake_tx).unwrap();
        rx_state.notify_on_peer_terminal(pub_match.terminal_notifier());
        let parts = PumpParts {
            role,
            tx_pub,
            pub_match,
            _rx_sub: rx_sub,
            stream_token: None,
            rx_state: Arc::clone(&rx_state),
            wake_rd,
            abort: abort.clone(),
            abort_ctx,
            peer_init_window: window,
            rx_window_limit: window,
            loop_iters,
            on_drain_mid: None,
            suppress_rst: None,
        };
        (parts, rx_state, abort)
    }

    #[test]
    fn frame_round_trip_data_win_fin_rst() {
        let data = StreamFrame::Data {
            seq: 42,
            payload: b"hello world".to_vec(),
        };
        let enc = data.encode().unwrap();
        assert_eq!(enc[0], FRAME_TAG_DATA);
        assert_eq!(enc.len(), 9 + 11);
        assert_eq!(StreamFrame::decode(&enc).unwrap(), data);

        let max_chunk = StreamFrame::Data {
            seq: u64::MAX,
            payload: vec![0xab; STREAM_CHUNK_MAX],
        };
        let enc_max = max_chunk.encode().unwrap();
        assert_eq!(StreamFrame::decode(&enc_max).unwrap(), max_chunk);

        let win = StreamFrame::Win {
            acked_total: STREAM_WINDOW as u64 * 100,
        };
        let enc_win = win.encode().unwrap();
        assert_eq!(enc_win[0], FRAME_TAG_WIN);
        assert_eq!(enc_win.len(), 9);
        assert_eq!(StreamFrame::decode(&enc_win).unwrap(), win);

        let fin = StreamFrame::Fin;
        let enc_fin = fin.encode().unwrap();
        assert_eq!(enc_fin, vec![FRAME_TAG_FIN]);
        assert_eq!(StreamFrame::decode(&enc_fin).unwrap(), fin);

        let rst = StreamFrame::Rst;
        let enc_rst = rst.encode().unwrap();
        assert_eq!(enc_rst, vec![FRAME_TAG_RST]);
        assert_eq!(StreamFrame::decode(&enc_rst).unwrap(), rst);
    }

    #[test]
    fn frame_rejects_malformed_and_out_of_bounds() {
        assert_eq!(StreamFrame::decode(&[]), Err(FrameError::Empty));
        assert_eq!(
            StreamFrame::decode(&[0x99]),
            Err(FrameError::UnknownTag(0x99))
        );

        assert_eq!(
            StreamFrame::decode(&[FRAME_TAG_DATA, 0, 1, 2]),
            Err(FrameError::TruncatedData(4))
        );
        let mut zero_seq = vec![FRAME_TAG_DATA];
        zero_seq.extend_from_slice(&0u64.to_be_bytes());
        zero_seq.push(b'a');
        assert_eq!(StreamFrame::decode(&zero_seq), Err(FrameError::ZeroSeq));
        assert_eq!(StreamFrame::encode_data(0, b"a"), Err(FrameError::ZeroSeq));

        let mut empty_data = vec![FRAME_TAG_DATA];
        empty_data.extend_from_slice(&1u64.to_be_bytes());
        assert_eq!(StreamFrame::decode(&empty_data), Err(FrameError::EmptyData));
        assert_eq!(StreamFrame::encode_data(1, &[]), Err(FrameError::EmptyData));

        let mut oversize = vec![FRAME_TAG_DATA];
        oversize.extend_from_slice(&1u64.to_be_bytes());
        oversize.resize(9 + STREAM_CHUNK_MAX + 1, 0);
        assert_eq!(
            StreamFrame::decode(&oversize),
            Err(FrameError::OversizeData(STREAM_CHUNK_MAX + 1))
        );
        assert_eq!(
            StreamFrame::encode_data(1, &vec![0; STREAM_CHUNK_MAX + 1]),
            Err(FrameError::OversizeData(STREAM_CHUNK_MAX + 1))
        );

        assert_eq!(
            StreamFrame::decode(&[FRAME_TAG_WIN, 0, 0, 1]),
            Err(FrameError::InvalidWinLen(4))
        );
        assert_eq!(
            StreamFrame::decode(&[FRAME_TAG_WIN, 0, 0, 0, 1]),
            Err(FrameError::InvalidWinLen(5))
        );
        let mut zero_win = vec![FRAME_TAG_WIN];
        zero_win.extend_from_slice(&0u64.to_be_bytes());
        assert_eq!(
            StreamFrame::decode(&zero_win),
            Err(FrameError::InvalidWinAck(0))
        );
        assert_eq!(
            StreamFrame::encode_win(0),
            Err(FrameError::InvalidWinAck(0))
        );

        assert_eq!(
            StreamFrame::decode(&[FRAME_TAG_FIN, 0]),
            Err(FrameError::InvalidFinLen(2))
        );
        assert_eq!(
            StreamFrame::decode(&[FRAME_TAG_RST, 0]),
            Err(FrameError::InvalidRstLen(2))
        );
    }

    #[test]
    fn stream_subjects_and_parsers() {
        assert_eq!(
            subject_stream_open("workstation", "laptop-2"),
            "rmux/workstation/stream/open/laptop-2"
        );
        assert_eq!(
            subject_stream_open_any_caller("workstation"),
            "rmux/workstation/stream/open/*"
        );
        assert_eq!(
            subject_stream_token("laptop-2", "abc123"),
            "rmux/laptop-2/stream/abc123"
        );
        assert_eq!(
            subject_stream_data("workstation", "laptop-2", "abc123", STREAM_DIR_C2S),
            "rmux/workstation/s/laptop-2/abc123/c2s"
        );
        assert_eq!(
            subject_stream_data("workstation", "laptop-2", "abc123", STREAM_DIR_S2C),
            "rmux/workstation/s/laptop-2/abc123/s2c"
        );

        assert_eq!(
            stream_open_caller_of("rmux/workstation/stream/open/laptop-2").unwrap(),
            "laptop-2"
        );
        for bad in [
            "rmux/workstation/stream/open",
            "rmux/workstation/stream/open/*",
            "rmux/workstation/stream/open/laptop-2/extra",
            "rmux/*/stream/open/laptop-2",
            "rmux/workstation/rpc/stream/laptop-2",
        ] {
            assert!(stream_open_caller_of(bad).is_err(), "accepted {bad}");
        }

        assert_eq!(
            stream_token_parts("rmux/laptop-2/stream/deadbeef"),
            Some(("laptop-2", "deadbeef"))
        );
        for bad in [
            "rmux/laptop-2/stream/open/extra",
            "rmux/laptop-2/stream/*",
            "rmux/*/stream/deadbeef",
            "rmux/laptop-2/other/deadbeef",
        ] {
            assert_eq!(stream_token_parts(bad), None, "accepted {bad}");
        }

        assert!(validate_stream_id("0123456789abcdef_XYZ-1").is_ok());
        assert!(validate_stream_id("").is_err());
        assert!(validate_stream_id("bad/id").is_err());
        assert!(validate_stream_id(&"a".repeat(65)).is_err());

        assert!(validate_stream_service("termd/agents").is_ok());
        assert!(validate_stream_service("").is_err());
        assert!(validate_stream_service("termd/bad space").is_err());
        assert!(validate_stream_service("termd/bad\nline").is_err());
    }

    /// M1: forces a concurrent `wake()` into the exact window inside
    /// `WakeSender::drain_and_clear` (after draining the pipe, before clearing
    /// `pending`) and proves a subsequent `wake()` is never lost.
    #[test]
    fn wake_sender_drain_and_clear_never_loses_concurrent_wake() {
        let (rd, tx) = wake_pipe().unwrap();
        tx.wake();
        assert!(tx.is_pending());

        let (entered_tx, entered_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel();
        let tx_bg = tx.clone();
        let racer = std::thread::spawn(move || {
            entered_rx.recv_timeout(UNIT_TIMEOUT).unwrap();
            // Runs right after `drain_pipe` emptied the pipe and before
            // `pending.store(false)`. With the old clear-then-drain order,
            // this left `pending = true` with an empty pipe forever.
            tx_bg.wake();
            release_tx.send(()).unwrap();
        });

        tx.drain_and_clear_with_hook(rd.as_raw_fd(), || {
            entered_tx.send(()).unwrap();
            release_rx.recv_timeout(UNIT_TIMEOUT).unwrap();
        });
        racer.join().unwrap();

        // `pending` is now `false`, so a subsequent `wake()` MUST write a byte
        // to the pipe and wake `poll(2)` immediately.
        assert!(!tx.is_pending());
        tx.wake();
        assert!(tx.is_pending());

        let mut pfd = libc::pollfd {
            fd: rd.as_raw_fd(),
            events: libc::POLLIN,
            revents: 0,
        };
        // SAFETY: valid 1-element pollfd pointing at open pipe fd.
        let rc = unsafe { libc::poll(&mut pfd, 1, 0) };
        assert_eq!(rc, 1, "subsequent wake must make pipe immediately readable");
        assert_ne!(pfd.revents & libc::POLLIN, 0);
    }

    /// M4: stalled viewer with > 256 KiB written and target service closed
    /// must NOT busy-spin the target pump at zero credit (checked via
    /// `cfg(test)` loop-iteration counter, zero sleeps), and unstalling with
    /// `WIN` must still deliver the remaining bytes + clean `FIN`.
    #[test]
    fn target_pump_zero_credit_closed_service_does_not_spin() {
        let session = in_process_zenoh_session();
        let c2s = "rmux/unit/s/m4/c2s";
        let s2c = "rmux/unit/s/m4/s2c";

        let iters = Arc::new(AtomicU64::new(0));
        let (target_parts, _, _) = make_pump_parts(
            &session,
            PumpRole::Target,
            s2c,
            c2s,
            STREAM_WINDOW,
            Some(Arc::clone(&iters)),
        );

        // Stalled caller side: receives s2c frames directly, sends NO `WIN`
        // until the test explicitly unstalls it.
        let received = Arc::new(Mutex::new(Vec::<u8>::new()));
        let (window_full_tx, window_full_rx) = mpsc::channel();
        let (fin_tx, fin_rx) = mpsc::channel();
        let (rst_tx, rst_rx) = mpsc::channel();
        let recv_cb = Arc::clone(&received);
        let signaled_full = Arc::new(AtomicBool::new(false));
        let full_flag = Arc::clone(&signaled_full);
        let _s2c_sub = session
            .declare_subscriber(s2c)
            .callback(move |sample| {
                let raw = sample.payload().to_bytes();
                match StreamFrame::decode(&raw).unwrap() {
                    StreamFrame::Data { payload, .. } => {
                        let mut g = recv_cb.lock().unwrap();
                        g.extend_from_slice(&payload);
                        if g.len() >= STREAM_WINDOW as usize
                            && !full_flag.swap(true, Ordering::SeqCst)
                        {
                            let _ = window_full_tx.send(());
                        }
                    }
                    StreamFrame::Fin => {
                        let _ = fin_tx.send(());
                    }
                    StreamFrame::Rst => {
                        let _ = rst_tx.send(());
                    }
                    StreamFrame::Win { .. } => {}
                }
            })
            .wait()
            .unwrap();
        let c2s_pub = session
            .declare_publisher(c2s)
            .congestion_control(CongestionControl::Block)
            .priority(STREAM_PRIORITY)
            .wait()
            .unwrap();

        let (target_sock, mut svc_sock) = UnixStream::pair().unwrap();
        let pump_handle =
            std::thread::spawn(move || run_stream_pump(target_parts, target_sock, Vec::new()));

        // Service writes 256 KiB + 4 KiB (fits inside macOS's 8 KiB unix
        // socket buffer once the target pump drains the first 256 KiB) and closes.
        let total_len = STREAM_WINDOW as usize + 4096;
        let expected: Vec<u8> = (0..total_len).map(|i| (i % 251) as u8).collect();
        let expected_writer = expected.clone();
        let (svc_closed_tx, svc_closed_rx) = mpsc::channel();
        let svc_writer = std::thread::spawn(move || {
            svc_sock.write_all(&expected_writer).unwrap();
            drop(svc_sock);
            let _ = svc_closed_tx.send(());
        });

        window_full_rx
            .recv_timeout(UNIT_TIMEOUT)
            .expect("target should fill the 256 KiB window");
        svc_closed_rx
            .recv_timeout(UNIT_TIMEOUT)
            .expect("service should finish writing 260 KiB and close");
        svc_writer.join().unwrap();

        // Give the target pump plenty of real cross-thread scheduling work via
        // an independent sibling pump pair (32 round-trips, zero sleeps) and
        // verify the backpressured closed-peer target pump does not spin.
        let (sib_c_parts, _, _) = make_pump_parts(
            &session,
            PumpRole::Caller,
            "rmux/unit/s/m4sib/c2s",
            "rmux/unit/s/m4sib/s2c",
            STREAM_WINDOW,
            None,
        );
        let (sib_t_parts, _, _) = make_pump_parts(
            &session,
            PumpRole::Target,
            "rmux/unit/s/m4sib/s2c",
            "rmux/unit/s/m4sib/c2s",
            STREAM_WINDOW,
            None,
        );
        let (mut sib_client, sib_c_bus) = UnixStream::pair().unwrap();
        let (sib_t_bus, mut sib_svc) = UnixStream::pair().unwrap();
        let sib_c_th =
            std::thread::spawn(move || run_stream_pump(sib_c_parts, sib_c_bus, Vec::new()));
        let sib_t_th =
            std::thread::spawn(move || run_stream_pump(sib_t_parts, sib_t_bus, Vec::new()));
        let sib_echo = std::thread::spawn(move || {
            let mut b = [0u8; 64];
            while let Ok(n) = sib_svc.read(&mut b) {
                if n == 0 || sib_svc.write_all(&b[..n]).is_err() {
                    break;
                }
            }
        });

        // Do 1 warmup round-trip so the closed-peer POLLHUP/EV_EOF latch fires
        // first, then sample iterations across 32 real round-trips.
        let mut rbuf = [0u8; 4];
        sib_client.write_all(b"warm").unwrap();
        sib_client.read_exact(&mut rbuf).unwrap();

        let before = iters.load(Ordering::Relaxed);
        for _ in 0..32 {
            sib_client.write_all(b"ping").unwrap();
            sib_client.read_exact(&mut rbuf).unwrap();
            assert_eq!(&rbuf, b"ping");
        }
        let after = iters.load(Ordering::Relaxed);
        drop(sib_client);
        let _ = sib_c_th.join();
        let _ = sib_t_th.join();
        let _ = sib_echo.join();

        let delta = after.saturating_sub(before);
        assert!(
            delta <= 8,
            "target pump busy-spun at zero credit with closed service: {delta} iterations across 32 sibling round-trips (before={before}, after={after})"
        );

        // Unstall with cumulative `WIN`: remaining 4 KiB + clean `FIN` arrive.
        c2s_pub
            .put(StreamFrame::encode_win(STREAM_WINDOW as u64).unwrap())
            .wait()
            .unwrap();
        fin_rx
            .recv_timeout(UNIT_TIMEOUT)
            .expect("remaining bytes and FIN must arrive after WIN");
        assert!(
            rst_rx.try_recv().is_err(),
            "clean drained close after FIN must not emit RST"
        );
        let reason = pump_handle.join().unwrap();
        assert_eq!(reason, "local_close");
        let got = received.lock().unwrap().clone();
        assert_eq!(got.len(), expected.len());
        assert_eq!(got, expected);
    }

    /// M5a: half-close (`shutdown(SHUT_WR)`) in either direction must deliver
    /// EOF to the far side while still delivering the full reply back
    /// (verifies `POLLHUP`/`EV_EOF` on `SHUT_WR` never tears down the stream).
    #[test]
    fn half_close_shut_wr_delivers_reply() {
        let session = in_process_zenoh_session();

        // Direction 1: caller half-closes (`SHUT_WR`), then reads target's reply.
        {
            let c2s = "rmux/unit/s/m5a1/c2s";
            let s2c = "rmux/unit/s/m5a1/s2c";
            let (c_parts, _, _) =
                make_pump_parts(&session, PumpRole::Caller, c2s, s2c, STREAM_WINDOW, None);
            let (t_parts, _, _) =
                make_pump_parts(&session, PumpRole::Target, s2c, c2s, STREAM_WINDOW, None);
            let (mut client_sock, c_bus) = UnixStream::pair().unwrap();
            let (t_bus, mut svc_sock) = UnixStream::pair().unwrap();

            let c_th = std::thread::spawn(move || run_stream_pump(c_parts, c_bus, Vec::new()));
            let t_th = std::thread::spawn(move || run_stream_pump(t_parts, t_bus, Vec::new()));

            let svc_th = std::thread::spawn(move || {
                let mut req = Vec::new();
                read_to_end(&mut svc_sock, &mut req);
                assert_eq!(req, b"HALF-CLOSE-REQ");
                svc_sock.write_all(b"HALF-CLOSE-REPLY").unwrap();
                drop(svc_sock);
            });

            client_sock.write_all(b"HALF-CLOSE-REQ").unwrap();
            client_sock.shutdown(Shutdown::Write).unwrap();

            let mut reply = Vec::new();
            read_to_end(&mut client_sock, &mut reply);
            assert_eq!(reply, b"HALF-CLOSE-REPLY");

            svc_th.join().unwrap();
            assert_eq!(c_th.join().unwrap(), "eof");
            assert_eq!(t_th.join().unwrap(), "eof");
        }

        // Direction 2: target service half-closes (`SHUT_WR`), then reads
        // caller's follow-up bytes (also tests `local_wr_shutdown == true` on
        // the caller pump while caller is still writing).
        {
            let c2s = "rmux/unit/s/m5a2/c2s";
            let s2c = "rmux/unit/s/m5a2/s2c";
            let (c_parts, _, _) =
                make_pump_parts(&session, PumpRole::Caller, c2s, s2c, STREAM_WINDOW, None);
            let (t_parts, _, _) =
                make_pump_parts(&session, PumpRole::Target, s2c, c2s, STREAM_WINDOW, None);
            let (mut client_sock, c_bus) = UnixStream::pair().unwrap();
            let (t_bus, mut svc_sock) = UnixStream::pair().unwrap();

            let c_th = std::thread::spawn(move || run_stream_pump(c_parts, c_bus, Vec::new()));
            let t_th = std::thread::spawn(move || run_stream_pump(t_parts, t_bus, Vec::new()));

            let svc_th = std::thread::spawn(move || {
                svc_sock.write_all(b"BANNER-THEN-HALF-CLOSE").unwrap();
                svc_sock.shutdown(Shutdown::Write).unwrap();
                let mut tail = Vec::new();
                read_to_end(&mut svc_sock, &mut tail);
                assert_eq!(tail, b"CALLER-FOLLOWUP-AFTER-REMOTE-FIN");
            });

            let mut banner = Vec::new();
            read_to_end(&mut client_sock, &mut banner);
            assert_eq!(banner, b"BANNER-THEN-HALF-CLOSE");
            client_sock
                .write_all(b"CALLER-FOLLOWUP-AFTER-REMOTE-FIN")
                .unwrap();
            client_sock.shutdown(Shutdown::Write).unwrap();

            svc_th.join().unwrap();
            assert_eq!(c_th.join().unwrap(), "eof");
            assert_eq!(t_th.join().unwrap(), "eof");
        }
    }

    /// M5b: caller full `close()` while backpressured at zero credit must be
    /// detected immediately on both Linux and macOS, tearing down the caller
    /// pump and sending `RST` to the target without hanging.
    #[test]
    fn close_at_zero_credit_tears_down_immediately() {
        let session = in_process_zenoh_session();
        let c2s = "rmux/unit/s/m5b/c2s";
        let s2c = "rmux/unit/s/m5b/s2c";

        let (c_parts, _, _) =
            make_pump_parts(&session, PumpRole::Caller, c2s, s2c, STREAM_WINDOW, None);

        let (full_tx, full_rx) = mpsc::channel();
        let (rst_tx, rst_rx) = mpsc::channel();
        let rx_bytes = Arc::new(AtomicU64::new(0));
        let full_flag = Arc::new(AtomicBool::new(false));
        let rx_bytes_cb = Arc::clone(&rx_bytes);
        let full_flag_cb = Arc::clone(&full_flag);
        // Stalled target: receives `c2s`, sends NO `WIN`.
        let _c2s_sub = session
            .declare_subscriber(c2s)
            .callback(move |sample| {
                let raw = sample.payload().to_bytes();
                match StreamFrame::decode(&raw).unwrap() {
                    StreamFrame::Data { payload, .. } => {
                        let total = rx_bytes_cb.fetch_add(payload.len() as u64, Ordering::SeqCst)
                            + payload.len() as u64;
                        if total >= STREAM_WINDOW as u64
                            && !full_flag_cb.swap(true, Ordering::SeqCst)
                        {
                            let _ = full_tx.send(());
                        }
                    }
                    StreamFrame::Rst => {
                        let _ = rst_tx.send(());
                    }
                    StreamFrame::Win { .. } | StreamFrame::Fin => {}
                }
            })
            .wait()
            .unwrap();

        let (mut client_sock, c_bus) = UnixStream::pair().unwrap();
        let (pump_done_tx, pump_done_rx) = mpsc::channel();
        let c_th = std::thread::spawn(move || {
            let r = run_stream_pump(c_parts, c_bus, Vec::new());
            let _ = pump_done_tx.send(r);
            r
        });

        // Fill caller's 256 KiB window + 4 KiB extra (fits in macOS's 8 KiB
        // unix socket buffer), wait until credit hits zero, then close completely.
        let payload = vec![0x5au8; STREAM_WINDOW as usize + 4096];
        let writer = std::thread::spawn(move || {
            client_sock.write_all(&payload).unwrap();
            full_rx
                .recv_timeout(UNIT_TIMEOUT)
                .expect("caller must reach zero credit");
            drop(client_sock);
        });

        let reason = pump_done_rx
            .recv_timeout(UNIT_TIMEOUT)
            .expect("caller pump must detect full close at zero credit immediately");
        assert_eq!(reason, "local_close");
        rst_rx
            .recv_timeout(UNIT_TIMEOUT)
            .expect("abortive caller close at zero credit must send RST");
        writer.join().unwrap();
        c_th.join().unwrap();
    }

    /// L3: dropping the first cumulative `WIN` frame via the `cfg(test)` seam
    /// must heal automatically on the next `WIN`, delivering 1 MiB + EOF cleanly.
    #[test]
    fn dropped_cumulative_win_heals_on_next_win() {
        let session = in_process_zenoh_session();
        let c2s = "rmux/unit/s/l3/c2s";
        let s2c = "rmux/unit/s/l3/s2c";

        let (c_parts, c_rx_state, _) =
            make_pump_parts(&session, PumpRole::Caller, c2s, s2c, STREAM_WINDOW, None);
        let (t_parts, _, _) =
            make_pump_parts(&session, PumpRole::Target, s2c, c2s, STREAM_WINDOW, None);

        // Drop the very first inbound `WIN` received by the caller pump.
        c_rx_state.drop_next_wins.store(1, Ordering::SeqCst);

        let (mut client_sock, c_bus) = UnixStream::pair().unwrap();
        let (t_bus, mut svc_sock) = UnixStream::pair().unwrap();

        let c_th = std::thread::spawn(move || run_stream_pump(c_parts, c_bus, Vec::new()));
        let t_th = std::thread::spawn(move || run_stream_pump(t_parts, t_bus, Vec::new()));

        let total_len = 1024 * 1024;
        let expected: Vec<u8> = (0..total_len).map(|i| ((i * 7) % 253) as u8).collect();
        let expected_w = expected.clone();
        let writer = std::thread::spawn(move || {
            // Write an unaligned prefix first so chunk boundaries overshoot
            // `win_threshold`, proving cumulative `WIN` heals even with
            // non-power-of-two chunk alignment.
            let mut off = 0usize;
            for step in [17_777usize, 29_111, 31_337] {
                let end = (off + step).min(expected_w.len());
                client_sock.write_all(&expected_w[off..end]).unwrap();
                off = end;
            }
            client_sock.write_all(&expected_w[off..]).unwrap();
            client_sock.shutdown(Shutdown::Write).unwrap();
            let mut drain = Vec::new();
            read_to_end(&mut client_sock, &mut drain);
            assert!(drain.is_empty());
        });

        let mut got = Vec::with_capacity(total_len);
        read_to_end(&mut svc_sock, &mut got);
        drop(svc_sock);

        writer.join().unwrap();
        assert_eq!(got.len(), expected.len());
        assert_eq!(got, expected);
        assert_eq!(
            c_rx_state.drop_next_wins.load(Ordering::SeqCst),
            0,
            "test seam must actually have dropped the first WIN"
        );
        assert_eq!(c_th.join().unwrap(), "eof");
        assert_eq!(t_th.join().unwrap(), "eof");
    }

    /// Round 2 A: when the target service writes its final bytes (`ERROR restart\n`)
    /// and closes while the caller streams c2s continuously, EPIPE/ECONNRESET on
    /// target's write step must NOT send RST or drop the service's final bytes;
    /// target drains to EOF + FIN and caller receives every final byte + clean EOF.
    #[test]
    fn target_write_epipe_drains_final_bytes_and_fin_no_rst() {
        let session = in_process_zenoh_session();
        let c2s = "rmux/unit/s/r2a/c2s";
        let s2c = "rmux/unit/s/r2a/s2c";

        let (c_parts, _, _) =
            make_pump_parts(&session, PumpRole::Caller, c2s, s2c, STREAM_WINDOW, None);
        let (t_parts, _, _) =
            make_pump_parts(&session, PumpRole::Target, s2c, c2s, STREAM_WINDOW, None);

        let (mut client_rd, c_bus) = UnixStream::pair().unwrap();
        let mut client_wr = client_rd.try_clone().unwrap();
        let (t_bus, mut svc_sock) = UnixStream::pair().unwrap();

        let c_th = std::thread::spawn(move || run_stream_pump(c_parts, c_bus, Vec::new()));
        let t_th = std::thread::spawn(move || run_stream_pump(t_parts, t_bus, Vec::new()));

        let mut expected = vec![b'R'; 4000];
        expected.extend_from_slice(b"ERROR restart\n");
        let expected_svc = expected.clone();

        // Caller continuously blasts c2s bytes while reading s2c to EOF.
        let stop_wr = Arc::new(AtomicBool::new(false));
        let stop_wr_bg = Arc::clone(&stop_wr);
        let wr_th = std::thread::spawn(move || {
            let chunk = [b'k'; 4096];
            while !stop_wr_bg.load(Ordering::Acquire) {
                if client_wr.write_all(&chunk).is_err() {
                    break;
                }
            }
        });

        // Service waits for live c2s traffic so writes are actively hitting
        // `t_bus`, then writes its final bytes and closes immediately.
        let svc_th = std::thread::spawn(move || {
            let mut one = [0u8; 1];
            svc_sock.read_exact(&mut one).unwrap();
            assert_eq!(one[0], b'k');
            svc_sock.write_all(&expected_svc).unwrap();
            drop(svc_sock);
        });

        let mut got = Vec::new();
        read_to_end(&mut client_rd, &mut got);
        stop_wr.store(true, Ordering::Release);
        drop(client_rd);

        svc_th.join().unwrap();
        wr_th.join().unwrap();
        let c_why = c_th.join().unwrap();
        let t_why = t_th.join().unwrap();

        assert_eq!(got, expected, "caller lost service final bytes");
        assert_ne!(
            c_why, "remote_rst",
            "target must drain and send FIN instead of RST on service close"
        );
        assert_eq!(t_why, "local_close");
    }

    /// Mac Round 2 A: when the target service writes its final bytes and closes
    /// BEFORE `run_stream_pump` starts (so macOS `setsockopt(SO_NOSIGPIPE)` sees
    /// `EINVAL` on the disconnected socket), target must still drain all unread
    /// bytes to EOF + `FIN` without sending `RST`.
    #[test]
    fn target_peer_closed_before_pump_start_delivers_final_bytes() {
        let session = in_process_zenoh_session();
        let c2s = "rmux/unit/s/mac2a/c2s";
        let s2c = "rmux/unit/s/mac2a/s2c";

        let (c_parts, _, _) =
            make_pump_parts(&session, PumpRole::Caller, c2s, s2c, STREAM_WINDOW, None);
        let (t_parts, _, _) =
            make_pump_parts(&session, PumpRole::Target, s2c, c2s, STREAM_WINDOW, None);

        let (mut client_sock, c_bus) = UnixStream::pair().unwrap();
        let (t_bus, mut svc_sock) = UnixStream::pair().unwrap();

        // Write and close `svc_sock` strictly BEFORE starting the target pump.
        svc_sock.write_all(b"ERROR restart\n").unwrap();
        drop(svc_sock);

        let c_th = std::thread::spawn(move || run_stream_pump(c_parts, c_bus, Vec::new()));
        let t_th = std::thread::spawn(move || run_stream_pump(t_parts, t_bus, Vec::new()));

        let mut got = Vec::new();
        read_to_end(&mut client_sock, &mut got);
        assert_eq!(got, b"ERROR restart\n");
        let c_why = c_th.join().unwrap();
        assert_eq!(c_why, "remote_eof");
        drop(client_sock);
        assert_eq!(t_th.join().unwrap(), "local_close");
    }

    /// Round 3 (1): `RST` delivered on the same publisher/priority as `DATA`
    /// closes the caller at once (`remote_rst`); with `RST` suppressed, target
    /// subscriber departure (`is_peer_gone`) alone does NOT close the caller,
    /// and the caller closes immediately when the liveliness `alive_delete`
    /// arrives.
    #[test]
    fn caller_closes_on_rst_and_with_rst_suppressed_closes_on_alive_delete() {
        let session = in_process_zenoh_session();

        // Part 1: with RST delivered, target shutdown closes caller immediately.
        {
            let c2s = "rmux/unit/s/r3rst1/c2s";
            let s2c = "rmux/unit/s/r3rst1/s2c";
            let (c_parts, _, _) =
                make_pump_parts(&session, PumpRole::Caller, c2s, s2c, STREAM_WINDOW, None);
            let (t_parts, _, t_abort) =
                make_pump_parts(&session, PumpRole::Target, s2c, c2s, STREAM_WINDOW, None);

            let (mut client_sock, c_bus) = UnixStream::pair().unwrap();
            let (t_bus, mut svc_sock) = UnixStream::pair().unwrap();

            let c_th = std::thread::spawn(move || run_stream_pump(c_parts, c_bus, Vec::new()));
            let t_th = std::thread::spawn(move || run_stream_pump(t_parts, t_bus, Vec::new()));

            client_sock.write_all(b"ok").unwrap();
            let mut two = [0u8; 2];
            svc_sock.read_exact(&mut two).unwrap();
            assert_eq!(&two, b"ok");

            t_abort.trigger("shutdown");
            assert_eq!(t_th.join().unwrap(), "shutdown");

            let mut buf = [0u8; 16];
            assert_eq!(
                client_sock.read(&mut buf).unwrap(),
                0,
                "caller must receive immediate EOF when target sends RST"
            );
            assert_eq!(c_th.join().unwrap(), "remote_rst");
        }

        // Part 2: with RST suppressed, target subscriber departure alone does
        // not close the caller; `alive_delete` abort closes it immediately.
        {
            let c2s = "rmux/unit/s/r3rst2/c2s";
            let s2c = "rmux/unit/s/r3rst2/s2c";
            let (c_parts, _, c_abort) =
                make_pump_parts(&session, PumpRole::Caller, c2s, s2c, STREAM_WINDOW, None);
            let (mut t_parts, _, t_abort) =
                make_pump_parts(&session, PumpRole::Target, s2c, c2s, STREAM_WINDOW, None);
            t_parts.suppress_rst = Some(Arc::new(AtomicBool::new(true)));

            let (mut client_sock, c_bus) = UnixStream::pair().unwrap();
            let (t_bus, mut svc_sock) = UnixStream::pair().unwrap();

            let c_th = std::thread::spawn(move || run_stream_pump(c_parts, c_bus, Vec::new()));
            let t_th = std::thread::spawn(move || run_stream_pump(t_parts, t_bus, Vec::new()));

            client_sock.write_all(b"ok").unwrap();
            let mut two = [0u8; 2];
            svc_sock.read_exact(&mut two).unwrap();
            assert_eq!(&two, b"ok");

            t_abort.trigger("shutdown");
            assert_eq!(t_th.join().unwrap(), "shutdown");

            // Transport teardown fires `alive_delete` on caller -> immediate EOF.
            c_abort.trigger("alive_delete");
            let mut buf = [0u8; 16];
            assert_eq!(
                client_sock.read(&mut buf).unwrap(),
                0,
                "caller must close immediately on alive_delete when RST was lost"
            );
            assert_eq!(c_th.join().unwrap(), "alive_delete");
        }
    }

    /// Regression (t189): a `StreamAbort::trigger("alive_delete")` firing
    /// inside the `drain_and_clear` window while `wake.pending == true`
    /// coalesces its pipe write and has `pending` cleared to `false`; checking
    /// `abort` strictly after `drain_and_clear` (with `SeqCst`) ensures the
    /// pump exits immediately rather than parking forever.
    #[test]
    fn pump_abort_triggered_during_drain_and_clear_does_not_park() {
        let session = in_process_zenoh_session();
        let c2s = "rmux/unit/s/abort-drain-race/c2s";
        let s2c = "rmux/unit/s/abort-drain-race/s2c";
        let (mut c_parts, c_rx, c_abort) =
            make_pump_parts(&session, PumpRole::Caller, c2s, s2c, STREAM_WINDOW, None);

        // Pre-arm `wake.pending = true` with a byte in the wake pipe, simulating
        // a concurrent wake (such as `PubMatch` peer_gone after `target.stop()`)
        // right as `alive_delete` arrives.
        c_rx.wake.wake();

        let abort_in_hook = c_abort.clone();
        let mut fired = false;
        c_parts.on_drain_mid = Some(Box::new(move || {
            if !fired {
                fired = true;
                // Fires after `drain_pipe` and before `pending.store(false)`:
                // `pending` is still `true`, so `trigger` writes no byte to the
                // wake pipe and `drain_and_clear` immediately clears `pending`.
                abort_in_hook.trigger("alive_delete");
            }
        }));

        let (mut client_sock, c_bus) = UnixStream::pair().unwrap();
        client_sock
            .set_read_timeout(Some(Duration::from_secs(2)))
            .unwrap();
        let c_th = std::thread::spawn(move || run_stream_pump(c_parts, c_bus, Vec::new()));

        let mut buf = [0u8; 16];
        assert_eq!(
            client_sock.read(&mut buf).unwrap(),
            0,
            "caller must receive immediate EOF when alive_delete races drain_and_clear"
        );
        assert_eq!(c_th.join().unwrap(), "alive_delete");
    }

    /// Deterministic unit test for `LinkState` probe-generation isolation,
    /// generation barrier clearing, and `not_ready` -> `host_offline` upgrade.
    #[test]
    fn link_state_probe_generations_and_not_ready_upgrade() {
        let mut st = LinkState::new();
        let (tx, rx) = std::sync::mpsc::sync_channel(64);
        st.watchers.insert(1, WatcherSlot { tx, wake: None });

        for h in ["host-a", "host-b"] {
            st.alive_hosts.insert(h.to_string());
            st.serves_stream_hosts.insert(h.to_string());
            st.maybe_mark_ready(h);
        }
        assert!(matches!(
            rx.try_recv().unwrap(),
            LinkFeedEvent::Link { ref host, up: true, ver: 1, .. } if host == "host-a"
        ));
        assert!(matches!(
            rx.try_recv().unwrap(),
            LinkFeedEvent::Link { ref host, up: true, ver: 1, .. } if host == "host-b"
        ));

        // Probe gen 1 arms "waking" on both; concurrent probe gen 2 arms
        // "network_changed" on host-b only. Clearing gen 1 must NOT clear gen 2.
        st.pending_probe_down_reason
            .insert("host-a".to_string(), (1, "waking"));
        st.pending_probe_down_reason
            .insert("host-b".to_string(), (1, "waking"));
        st.pending_probe_down_reason
            .insert("host-b".to_string(), (2, "network_changed"));

        // Clear gen 1 (barrier processed) -> host-a falls back to host_offline,
        // while host-b still consumes gen 2's "network_changed".
        st.pending_probe_down_reason.retain(|_, (g, _)| *g != 1);

        st.alive_hosts.remove("host-a");
        st.maybe_mark_down("host-a", None);
        assert_eq!(
            rx.try_recv().unwrap(),
            LinkFeedEvent::Link {
                host: "host-a".to_string(),
                up: false,
                reason: Some("host_offline".to_string()),
                ver: 2,
            }
        );

        st.alive_hosts.remove("host-b");
        st.maybe_mark_down("host-b", None);
        assert_eq!(
            rx.try_recv().unwrap(),
            LinkFeedEvent::Link {
                host: "host-b".to_string(),
                up: false,
                reason: Some("network_changed".to_string()),
                ver: 2,
            }
        );

        // Bring host-a back up, drop serves/stream (`not_ready`), then drop
        // alive (`host_offline` reason upgrade with bumped ver).
        st.alive_hosts.insert("host-a".to_string());
        st.serves_stream_hosts.insert("host-a".to_string());
        st.maybe_mark_ready("host-a");
        assert_eq!(
            rx.try_recv().unwrap(),
            LinkFeedEvent::Link {
                host: "host-a".to_string(),
                up: true,
                reason: None,
                ver: 3,
            }
        );

        st.serves_stream_hosts.remove("host-a");
        st.maybe_mark_down("host-a", Some("not_ready"));
        assert_eq!(
            rx.try_recv().unwrap(),
            LinkFeedEvent::Link {
                host: "host-a".to_string(),
                up: false,
                reason: Some("not_ready".to_string()),
                ver: 4,
            }
        );

        st.alive_hosts.remove("host-a");
        st.maybe_mark_down("host-a", None);
        assert_eq!(
            rx.try_recv().unwrap(),
            LinkFeedEvent::Link {
                host: "host-a".to_string(),
                up: false,
                reason: Some("host_offline".to_string()),
                ver: 5,
            }
        );
    }

    /// L2: two `LinkTracker`s on the same host carry distinct random nonces so
    /// one tracker's `probe_barrier` payload never matches or clears the other's
    /// armed probe reasons, even with identical `(session_id, pgen)`.
    #[test]
    fn probe_barrier_isolates_trackers_by_nonce() {
        let t1 = LinkTracker::new("host-a", None);
        let t2 = LinkTracker::new("host-a", None);
        assert_ne!(t1.tracker_nonce, t2.tracker_nonce);

        let b1 = encode_probe_barrier(&t1.tracker_nonce, 1, 7);
        let b2 = encode_probe_barrier(&t2.tracker_nonce, 1, 7);
        assert_eq!(parse_probe_barrier(&b1, &t1.tracker_nonce, 1), Some(7));
        assert_eq!(parse_probe_barrier(&b2, &t1.tracker_nonce, 1), None);
        assert_eq!(parse_probe_barrier(&b1, &t1.tracker_nonce, 2), None);
        assert_eq!(parse_probe_barrier(&b1[..16], &t1.tracker_nonce, 1), None);
    }

    /// M1: `LinkTracker::stop()` notifies `state_cv` so a `probe()` parked in
    /// `wait_probe_barrier` wakes promptly instead of stalling for `open_timeout`
    /// (60 s here, strictly above `UNIT_TIMEOUT`).
    #[test]
    fn stop_wakes_parked_probe_barrier_promptly() {
        let tracker =
            LinkTracker::with_options("host-a", None, STREAM_WINDOW, Duration::from_secs(60));
        {
            let mut st = tracker.state.lock().unwrap();
            st.bus_up = true;
            st.session_id = 1;
            st.pending_probe_down_reason
                .insert("host-b".to_string(), (42, "waking"));
        }

        let (parked_tx, parked_rx) = std::sync::mpsc::channel::<()>();
        let (done_tx, done_rx) = std::sync::mpsc::channel::<()>();
        let t_bg = Arc::clone(&tracker);
        let waiter = std::thread::spawn(move || {
            let mut signaled = false;
            t_bg.wait_probe_barrier(1, 42, || {
                if !signaled {
                    signaled = true;
                    let _ = parked_tx.send(());
                }
            });
            let _ = done_tx.send(());
        });

        // `on_wait` runs while holding `tracker.state` right before
        // `state_cv.wait_timeout` atomically unlocks it, so `tracker.stop()`
        // acquires `tracker.state` strictly after the waiter is parked.
        parked_rx.recv_timeout(UNIT_TIMEOUT).unwrap();
        tracker.stop();

        done_rx
            .recv_timeout(UNIT_TIMEOUT)
            .expect("LinkTracker::stop() must wake parked probe barrier promptly");
        waiter.join().unwrap();
        assert!(
            !tracker
                .state
                .lock()
                .unwrap()
                .pending_probe_down_reason
                .contains_key("host-b"),
            "probe barrier cleanup must remove pgen entries on stop"
        );
    }

    /// t185 / friction #125 (pump hangs): when Zenoh's async `MatchingListener`
    /// coalesces a fast `false -> true -> false` peer lifecycle into zero
    /// callbacks (peer delivered `DATA` + `FIN` and dropped its `c2s` subscriber
    /// before `ZRuntime::Net` ran the `true` transition), `run_stream_pump` must
    /// still exit `"remote_eof"` immediately instead of parking forever in
    /// `LocalWaiter::wait` — both at `send_credit == 0` with an active writer
    /// (`target_write_epipe_drains_final_bytes_and_fin_no_rst`) and at
    /// `send_credit > 0` with an idle open client socket
    /// (`target_peer_closed_before_pump_start_delivers_final_bytes`).
    #[test]
    fn pump_exits_remote_eof_when_matching_listener_coalesces_fast_peer_departure() {
        let session = in_process_zenoh_session();

        for (tag, window, write_bytes) in [
            ("zero-credit", 16u32, 64usize),
            ("idle-open-socket", STREAM_WINDOW, 0usize),
        ] {
            let c2s = format!("rmux/unit/s/t185-pump-{tag}/c2s");
            let s2c = format!("rmux/unit/s/t185-pump-{tag}/s2c");

            // Attach caller with no `c2s` subscriber present, deterministically
            // reproducing the post-coalescing state (`ever_matched == false`,
            // `peer_gone == false`) while no live peer subscriber exists.
            let (c_parts, _, _) =
                make_pump_parts(&session, PumpRole::Caller, &c2s, &s2c, window, None);
            assert!(
                !c_parts.pub_match.is_peer_gone(),
                "{tag}: precondition: peer_gone must start false"
            );

            let s2c_pub = session
                .declare_publisher(s2c)
                .congestion_control(CongestionControl::Block)
                .priority(STREAM_PRIORITY)
                .wait()
                .unwrap();
            s2c_pub
                .put(StreamFrame::encode_data(1, b"ERROR restart\n").unwrap())
                .wait()
                .unwrap();
            s2c_pub.put(StreamFrame::encode_fin()).wait().unwrap();

            let (mut client_rd, c_bus) = UnixStream::pair().unwrap();
            let mut client_wr = client_rd.try_clone().unwrap();
            if write_bytes > 0 {
                // Exceed the initial window so `c_th` hits `send_credit == 0`
                // with `client_wr` still open and unread bytes remaining in `c_bus`.
                client_wr.write_all(&vec![b'k'; write_bytes]).unwrap();
            }

            let (done_tx, done_rx) = std::sync::mpsc::channel();
            let c_th = std::thread::spawn(move || {
                let why = run_stream_pump(c_parts, c_bus, Vec::new());
                let _ = done_tx.send(why);
                why
            });

            let mut got = Vec::new();
            read_to_end(&mut client_rd, &mut got);
            assert_eq!(got, b"ERROR restart\n");

            // Notice `client_rd` and `client_wr` are STILL open when joining `c_th`,
            // matching `target_peer_closed_before_pump_start_delivers_final_bytes`.
            let why = done_rx.recv_timeout(UNIT_TIMEOUT).unwrap_or_else(|_| {
                panic!("{tag}: caller pump hung after remote FIN with coalesced peer departure")
            });
            assert_eq!(why, "remote_eof");
            assert_eq!(c_th.join().unwrap(), "remote_eof");
            drop(client_wr);
            drop(client_rd);
        }
    }

    /// t185 / friction #125 (re-arm on half-close): if the peer's subscriber is
    /// still present when `confirm_or_rearm_after_fin` runs after `FIN`, the
    /// pump stays alive (forwarding c2s bytes once `WIN` arrives), and the
    /// freshly installed `MatchingListener` callback wakes the pump and exits
    /// `"remote_eof"` when the peer drops its subscriber later at `send_credit == 0`.
    #[test]
    fn pump_rearms_after_fin_on_half_close_and_wakes_on_later_peer_drop() {
        let session = in_process_zenoh_session();
        let c2s = "rmux/unit/s/t185-half/c2s";
        let s2c = "rmux/unit/s/t185-half/s2c";

        let (c_parts, _, _) = make_pump_parts(&session, PumpRole::Caller, c2s, s2c, 32, None);

        // Target holds its `c2s` subscriber open (true half-close after s2c FIN).
        let (c2s_tx, c2s_rx) = std::sync::mpsc::channel::<Vec<u8>>();
        let t_c2s_sub = session
            .declare_subscriber(c2s.to_string())
            .callback(move |s| {
                let raw = s.payload().to_bytes();
                if let Ok(StreamFrame::Data { payload, .. }) = StreamFrame::decode(&raw) {
                    let _ = c2s_tx.send(payload);
                }
            })
            .wait()
            .unwrap();
        let s2c_pub = session
            .declare_publisher(s2c.to_string())
            .congestion_control(CongestionControl::Block)
            .priority(STREAM_PRIORITY)
            .wait()
            .unwrap();

        let (mut client_rd, c_bus) = UnixStream::pair().unwrap();
        let mut client_wr = client_rd.try_clone().unwrap();
        client_wr.write_all(&[b'a'; 32]).unwrap();

        let (done_tx, done_rx) = std::sync::mpsc::channel();
        let c_th = std::thread::spawn(move || {
            let why = run_stream_pump(c_parts, c_bus, Vec::new());
            let _ = done_tx.send(why);
            why
        });

        // Wait for the first 32 bytes to reach target so caller is at `send_credit == 0`.
        let mut seen = Vec::new();
        while seen.len() < 32 {
            seen.extend_from_slice(&c2s_rx.recv_timeout(UNIT_TIMEOUT).unwrap());
        }
        assert_eq!(seen, vec![b'a'; 32]);

        // Target half-closes s2c (DATA + FIN) while keeping `t_c2s_sub` alive.
        s2c_pub
            .put(StreamFrame::encode_data(1, b"half").unwrap())
            .wait()
            .unwrap();
        s2c_pub.put(StreamFrame::encode_fin()).wait().unwrap();

        let mut got = Vec::new();
        read_to_end(&mut client_rd, &mut got);
        assert_eq!(got, b"half");

        // Confirm pump stayed alive after FIN + re-arm by granting WIN(32) and
        // streaming 32 more c2s bytes through to `t_c2s_sub`, returning to credit 0.
        s2c_pub
            .put(StreamFrame::encode_win(32).unwrap())
            .wait()
            .unwrap();
        client_wr.write_all(&[b'b'; 32]).unwrap();
        let mut seen2 = Vec::new();
        while seen2.len() < 32 {
            seen2.extend_from_slice(&c2s_rx.recv_timeout(UNIT_TIMEOUT).unwrap());
        }
        assert_eq!(seen2, vec![b'b'; 32]);

        // Now target drops its `c2s` subscriber at zero credit while `client_wr`
        // is still open: the re-armed MatchingListener callback must wake `c_th`.
        drop(t_c2s_sub);

        let why = done_rx
            .recv_timeout(UNIT_TIMEOUT)
            .expect("re-armed MatchingListener callback did not wake caller pump on peer drop");
        assert_eq!(why, "remote_eof");
        assert_eq!(c_th.join().unwrap(), "remote_eof");
        drop(client_wr);
        drop(client_rd);
    }

    /// t185 / friction #125 (dial `wait_matched`): if Zenoh's async
    /// `MatchingListener` coalesces `false -> true -> false` into zero callbacks
    /// before `StreamDialer::dial` calls `pub_match.wait_matched()`, an early
    /// `FIN` or `RST` delivered on `s2c` must wake `wait_matched` immediately
    /// (both when already received and when arriving while `wait_matched` waits).
    #[test]
    fn dial_wait_matched_wakes_on_early_fin_and_rst_when_match_coalesced() {
        let session = in_process_zenoh_session();

        // Case 1: FIN already arrived before `wait_matched` (with no live `c2s` sub).
        {
            let c2s = "rmux/unit/s/t185-dial-fin/c2s";
            let s2c = "rmux/unit/s/t185-dial-fin/s2c";
            let (mut c_parts, _, _) =
                make_pump_parts(&session, PumpRole::Caller, c2s, s2c, STREAM_WINDOW, None);
            let s2c_pub = session
                .declare_publisher(s2c.to_string())
                .congestion_control(CongestionControl::Block)
                .priority(STREAM_PRIORITY)
                .wait()
                .unwrap();
            s2c_pub
                .put(StreamFrame::encode_data(1, b"ERROR restart\n").unwrap())
                .wait()
                .unwrap();
            s2c_pub.put(StreamFrame::encode_fin()).wait().unwrap();

            let (ctx, _cancel) = Context::with_timeout(&Context::background(), UNIT_TIMEOUT);
            c_parts
                .pub_match
                .wait_matched(&ctx)
                .expect("wait_matched must succeed when early FIN arrived");
        }

        // Case 2: RST arrives while `wait_matched` is waiting (with no live `c2s` sub).
        {
            let c2s = "rmux/unit/s/t185-dial-rst/c2s";
            let s2c = "rmux/unit/s/t185-dial-rst/s2c";
            let (mut c_parts, _, _) =
                make_pump_parts(&session, PumpRole::Caller, c2s, s2c, STREAM_WINDOW, None);
            let s2c_pub = session
                .declare_publisher(s2c.to_string())
                .congestion_control(CongestionControl::Block)
                .priority(STREAM_PRIORITY)
                .wait()
                .unwrap();

            let (done_tx, done_rx) = std::sync::mpsc::channel();
            let th = std::thread::spawn(move || {
                let (ctx, _cancel) = Context::with_timeout(&Context::background(), UNIT_TIMEOUT);
                let res = c_parts.pub_match.wait_matched(&ctx);
                let _ = done_tx.send(res);
            });

            s2c_pub.put(StreamFrame::encode_rst()).wait().unwrap();

            done_rx
                .recv_timeout(UNIT_TIMEOUT)
                .expect("wait_matched hung waiting on early RST")
                .expect("wait_matched must return Ok on early RST");
            th.join().unwrap();
        }
    }

    #[test]
    fn clamp_error_to_gate_keeps_link_wait_codes_aligned_with_gate() {
        let tracker = LinkTracker::new("host-a", None);

        // Gate up: host-b is alive and advertising serves/stream.
        {
            let mut st = tracker.state.lock().unwrap();
            st.bus_up = true;
            st.alive_hosts.insert("host-b".to_string());
            st.serves_stream_hosts.insert("host-b".to_string());
        }
        for code in [
            StreamErrorCode::BusDown,
            StreamErrorCode::HostOffline,
            StreamErrorCode::NotReady,
        ] {
            let err = tracker.clamp_error_to_gate("host-b", code, "remote target stopping");
            assert_eq!(
                err.code,
                StreamErrorCode::Refused,
                "{code:?} must clamp to Refused while gate shows host-b up"
            );
            assert_eq!(err.message, "remote target stopping");
        }
        // Non-link-wait error codes pass through unchanged even when gate is up.
        for code in [
            StreamErrorCode::NoHost,
            StreamErrorCode::Local,
            StreamErrorCode::Refused,
            StreamErrorCode::NotFound,
            StreamErrorCode::TooMany,
            StreamErrorCode::Timeout,
            StreamErrorCode::BadRequest,
        ] {
            let err = tracker.clamp_error_to_gate("host-b", code, "keep me");
            assert_eq!(err.code, code);
            assert_eq!(err.message, "keep me");
        }

        // Gate drops serves/stream -> NotReady.
        {
            let mut st = tracker.state.lock().unwrap();
            st.serves_stream_hosts.remove("host-b");
        }
        let err = tracker.clamp_error_to_gate("host-b", StreamErrorCode::BusDown, "target busy");
        assert_eq!(err.code, StreamErrorCode::NotReady);
        assert_eq!(err.message, "target busy");

        // Gate drops alive -> HostOffline.
        {
            let mut st = tracker.state.lock().unwrap();
            st.alive_hosts.remove("host-b");
        }
        let err = tracker.clamp_error_to_gate("host-b", StreamErrorCode::BusDown, "target gone");
        assert_eq!(err.code, StreamErrorCode::HostOffline);
        assert_eq!(err.message, "target gone");

        // Gate drops bus_up -> BusDown.
        {
            let mut st = tracker.state.lock().unwrap();
            st.bus_up = false;
        }
        let err = tracker.clamp_error_to_gate("host-b", StreamErrorCode::HostOffline, "bus gone");
        assert_eq!(err.code, StreamErrorCode::BusDown);
        assert_eq!(err.message, "bus gone");

        // Tracker stopped -> BusDown even if state fields were still set.
        {
            let mut st = tracker.state.lock().unwrap();
            st.bus_up = true;
            st.alive_hosts.insert("host-b".to_string());
            st.serves_stream_hosts.insert("host-b".to_string());
        }
        tracker.stop();
        let err = tracker.clamp_error_to_gate("host-b", StreamErrorCode::HostOffline, "stopping");
        assert_eq!(err.code, StreamErrorCode::BusDown);
        assert_eq!(err.message, "stopping");
    }

    #[test]
    fn wake_timeline_host_ready_emits_up_and_down_lines() {
        #[derive(Clone, Default)]
        struct BufWriter(Arc<Mutex<Vec<u8>>>);
        struct BufGuard(Arc<Mutex<Vec<u8>>>);
        impl std::io::Write for BufGuard {
            fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
                self.0.lock().unwrap().extend_from_slice(buf);
                Ok(buf.len())
            }
            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }
        impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for BufWriter {
            type Writer = BufGuard;
            fn make_writer(&'a self) -> Self::Writer {
                BufGuard(Arc::clone(&self.0))
            }
        }

        let buf = BufWriter::default();
        let subscriber = tracing_subscriber::fmt()
            .with_ansi(false)
            .with_writer(buf.clone())
            .finish();
        let tracker = LinkTracker::new("host-a", None);

        tracing::subscriber::with_default(subscriber, || {
            let (up_log, down_log) = {
                let mut st = tracker.state.lock().unwrap();
                st.alive_hosts.insert("host-b".to_string());
                st.serves_stream_hosts.insert("host-b".to_string());
                let up_log = st.maybe_mark_ready("host-b");
                st.alive_hosts.remove("host-b");
                let down_log = st.maybe_mark_down("host-b", None);
                (up_log, down_log)
            };
            // Lock is dropped before emitting; no log output occurred inside the lock.
            assert!(buf.0.lock().unwrap().is_empty());
            up_log.expect("up log").emit();
            down_log.expect("down log").emit();
        });

        assert!(tracker.since_host_up_ms("host-b").is_some());
        let logged = String::from_utf8(buf.0.lock().unwrap().clone()).unwrap();
        assert!(
            logged.contains("wake-timeline: host_ready")
                && logged.contains("host=\"host-b\"")
                && logged.contains("up=true")
                && logged.contains("up=false"),
            "expected host_ready up/down lines in:\n{logged}"
        );
    }
}
