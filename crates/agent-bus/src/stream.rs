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
//! Stream `DATA`, `WIN`, and `FIN` frames are all published on
//! [`STREAM_PRIORITY`] (`zenoh::qos::Priority::DataLow`, strictly below Zenoh's
//! default `Priority::Data` used by `alive`, RPC, and pub/sub control traffic)
//! with `CongestionControl::Block`. Putting `DATA`, `WIN`, and `FIN` on the
//! same priority guarantees `FIN` never overtakes `DATA`, while bus control
//! traffic preempts bulk stream floods. Publish calls select on the stream's
//! abort [`Context`] so an abort (`DELETE` or shutdown) unblocks a pump thread
//! even if `CongestionControl::Block` is parked on a stalled link (at worst
//! bounded by Zenoh's transport lease).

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
    PROBE_REASON_NETWORK, PROBE_REASON_WAKE, ProbeRequest, STREAM_CHUNK_MAX, STREAM_DIR_C2S,
    STREAM_DIR_S2C, STREAM_ERR_BAD_REQUEST, STREAM_ERR_BUS_DOWN, STREAM_ERR_HOST_OFFLINE,
    STREAM_ERR_LOCAL, STREAM_ERR_NO_HOST, STREAM_ERR_NOT_FOUND, STREAM_ERR_NOT_READY,
    STREAM_ERR_REFUSED, STREAM_ERR_TIMEOUT, STREAM_ERR_TOO_MANY, STREAM_WINDOW, StreamCounts,
    StreamOpenReply, StreamOpenRequest, host_of_key, stream_open_caller_of, stream_token_parts,
    subject_alive, subject_serves, subject_stream_data, subject_stream_open,
    subject_stream_open_any_caller, subject_stream_token, validate_host, validate_stream_id,
    validate_stream_service,
};
use crate::identity::{canonical_host, load_peers};
use crate::runtime::{CancelFn, Context, ContextError, block_on};

/// Binary frame tag for payload chunks: `[0x01, seq: u64 BE, payload: 1..=STREAM_CHUNK_MAX]`.
pub const FRAME_TAG_DATA: u8 = 0x01;
/// Binary frame tag for credit replenishment: `[0x02, credit: u32 BE]`.
pub const FRAME_TAG_WIN: u8 = 0x02;
/// Binary frame tag for graceful directional EOF: `[0x03]`.
pub const FRAME_TAG_FIN: u8 = 0x03;

/// Zenoh priority for stream `DATA`, `WIN`, and `FIN` frames: strictly below
/// Zenoh's default `Priority::Data` used by bus control traffic (`alive`, RPC,
/// pub/sub) so a bulk stream flood never delays liveliness or RPCs.
pub const STREAM_PRIORITY: Priority = Priority::DataLow;

/// Maximum recently-deleted `(caller, stream_id)` tokens remembered by
/// [`StreamTarget`] to close the window where a caller crashes and its token
/// `DELETE` arrives before its `stream/open` query is registered.
const RECENTLY_DELETED_CAP: usize = 256;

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
/// Each direction's key carries that sender's outbound `Data` and `Fin` frames
/// plus `Win` frames granting credit for the opposite direction's `Data`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StreamFrame {
    /// Opaque payload bytes with strictly consecutive `seq` (starting at 1).
    Data { seq: u64, payload: Vec<u8> },
    /// Credit replenishment for the peer's outbound direction (`1..=STREAM_WINDOW`).
    Win { credit: u32 },
    /// Graceful directional EOF: sender will send no more `Data` frames.
    Fin,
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
    #[error("invalid WIN frame length {0} (expected 5)")]
    InvalidWinLen(usize),
    #[error("invalid WIN credit {0} (must be 1..={STREAM_WINDOW})")]
    InvalidWinCredit(u32),
    #[error("invalid FIN frame length {0} (expected 1)")]
    InvalidFinLen(usize),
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

    /// Encodes a `WIN` frame (`[0x02, credit: u32 BE]`).
    pub fn encode_win(credit: u32) -> Result<Vec<u8>, FrameError> {
        if credit == 0 || credit > STREAM_WINDOW {
            return Err(FrameError::InvalidWinCredit(credit));
        }
        let mut out = Vec::with_capacity(5);
        out.push(FRAME_TAG_WIN);
        out.extend_from_slice(&credit.to_be_bytes());
        Ok(out)
    }

    /// Encodes a `FIN` frame (`[0x03]`).
    pub fn encode_fin() -> Vec<u8> {
        vec![FRAME_TAG_FIN]
    }

    /// Encodes this frame into its binary wire representation.
    pub fn encode(&self) -> Result<Vec<u8>, FrameError> {
        match self {
            Self::Data { seq, payload } => Self::encode_data(*seq, payload),
            Self::Win { credit } => Self::encode_win(*credit),
            Self::Fin => Ok(Self::encode_fin()),
        }
    }

    /// Decodes a binary frame payload from Zenoh, validating tag, lengths,
    /// non-zero sequence number, and chunk/credit bounds.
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
                if rest.len() != 4 {
                    return Err(FrameError::InvalidWinLen(raw.len()));
                }
                let credit = u32::from_be_bytes(rest.try_into().unwrap());
                if credit == 0 || credit > STREAM_WINDOW {
                    return Err(FrameError::InvalidWinCredit(credit));
                }
                Ok(Self::Win { credit })
            }
            FRAME_TAG_FIN => {
                if !rest.is_empty() {
                    return Err(FrameError::InvalidFinLen(raw.len()));
                }
                Ok(Self::Fin)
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

fn configure_local_socket(sock: &UnixStream) -> io::Result<()> {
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
            return Err(io::Error::last_os_error());
        }
    }
    Ok(())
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

/// Coalesced non-blocking self-pipe sender that wakes a pump's `poll(2)`.
#[derive(Clone)]
struct WakeSender {
    wr: Arc<OwnedFd>,
    pending: Arc<AtomicBool>,
}

impl WakeSender {
    fn wake(&self) {
        if !self.pending.swap(true, Ordering::AcqRel) {
            let b = [1u8];
            // SAFETY: non-blocking 1-byte write to owned pipe write end.
            let _ = unsafe { libc::write(self.wr.as_raw_fd(), b.as_ptr().cast(), 1) };
        }
    }

    fn clear_and_drain(&self, rd_fd: libc::c_int) {
        self.pending.store(false, Ordering::Release);
        drain_pipe(rd_fd);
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
        self.aborted.store(true, Ordering::Release);
        self.cancel.cancel();
        self.wake.wake();
    }

    fn is_aborted(&self) -> bool {
        self.aborted.load(Ordering::Acquire)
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
    pending_credit: u32,
    remote_fin: bool,
    protocol_err: Option<&'static str>,
}

struct RxState {
    window_limit: u32,
    wake: WakeSender,
    inner: Mutex<RxInner>,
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
                pending_credit: 0,
                remote_fin: false,
                protocol_err: None,
            }),
        })
    }

    /// Invoked from Zenoh's subscriber callback: leaf mutex only, O(1), never blocks.
    fn on_sample(&self, sample: &Sample) {
        let raw = sample.payload().to_bytes();
        let mut st = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        if st.protocol_err.is_some() {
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
            Ok(StreamFrame::Win { credit }) => match st.pending_credit.checked_add(credit) {
                Some(sum) => st.pending_credit = sum,
                None => st.protocol_err = Some("credit_overflow"),
            },
            Ok(StreamFrame::Fin) => {
                st.remote_fin = true;
            }
        }
        drop(st);
        self.wake.wake();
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
    rx: tokio::sync::watch::Receiver<bool>,
    peer_gone: Arc<AtomicBool>,
    _listener: MatchingListener<()>,
}

impl PubMatch {
    fn attach(pub_: &Publisher<'static>, wake: WakeSender) -> anyhow::Result<Self> {
        // Monotonic latch (`false -> true` only): once the peer's subscriber
        // has matched at least once, `rx` stays `true` even if a short-lived
        // target flushes its final bytes (`FIN`) and drops its subscriber
        // before the caller enters `wait_matched`.
        let (tx, rx) = tokio::sync::watch::channel(false);
        let ever_matched = Arc::new(AtomicBool::new(false));
        let peer_gone = Arc::new(AtomicBool::new(false));
        let ever_cl = Arc::clone(&ever_matched);
        let gone_cl = Arc::clone(&peer_gone);
        let wake_cb = wake.clone();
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
        if pub_
            .matching_status()
            .wait()
            .map_err(|e| anyhow::anyhow!("checking matching status: {e}"))?
            .matching()
        {
            ever_matched.store(true, Ordering::Release);
            let _ = tx.send(true);
            // Re-check in case an unmatched callback fired just before `ever_matched` was set.
            if !pub_
                .matching_status()
                .wait()
                .map_err(|e| anyhow::anyhow!("re-checking matching status: {e}"))?
                .matching()
            {
                peer_gone.store(true, Ordering::Release);
                wake.wake();
            }
        }
        Ok(Self {
            rx,
            peer_gone,
            _listener: listener,
        })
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
/// `CongestionControl::Block`), selecting on `abort_ctx` so an abort
/// (`DELETE` or server shutdown) can unblock a parked `put` cleanly.
fn publish_frame(
    tx_pub: &Publisher<'static>,
    bytes: Vec<u8>,
    abort: &StreamAbort,
    abort_ctx: &Context,
) -> Result<(), &'static str> {
    if abort_ctx.is_done() {
        return Err(abort.reason());
    }
    block_on(async {
        tokio::select! {
            biased;
            _ = abort_ctx.done() => Err(abort.reason()),
            res = tx_pub.put(bytes) => res.map_err(|_| "publish_error"),
        }
    })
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
}

fn run_stream_pump(
    mut parts: PumpParts,
    local_sock: UnixStream,
    initial_rx_from_local: Vec<u8>,
) -> &'static str {
    if configure_local_socket(&local_sock).is_err() {
        if let Some(mut tok) = parts.stream_token.take() {
            let _ = tok.undeclare();
        }
        return "local_socket_error";
    }

    let mut send_credit: u32 = parts.peer_init_window;
    let mut tx_seq: u64 = 0;
    let mut local_rd_eof = false;
    let mut local_hup = false;
    let mut sent_fin = false;
    let mut remote_fin = false;
    let mut local_wr_shutdown = false;
    let mut write_buf: VecDeque<(Vec<u8>, usize)> = VecDeque::new();
    let mut unacked_written: u32 = 0;
    let win_threshold: u32 = (parts.rx_window_limit / 2).max(1);

    let mut initial_tx = initial_rx_from_local;
    let mut initial_tx_off: usize = 0;
    let mut read_buf = vec![0u8; STREAM_CHUNK_MAX];

    let close_reason: &'static str = 'pump: loop {
        if parts.abort.is_aborted() || parts.abort_ctx.is_done() {
            break 'pump parts.abort.reason();
        }

        // 1. Drain wake pipe and collect inbound Zenoh state.
        parts
            .rx_state
            .wake
            .clear_and_drain(parts.wake_rd.as_raw_fd());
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
            if st.pending_credit > 0 {
                let c = st.pending_credit;
                st.pending_credit = 0;
                match send_credit.checked_add(c) {
                    Some(next) if next <= parts.peer_init_window => send_credit = next,
                    _ => break 'pump "credit_overflow",
                }
            }
            while let Some(chunk) = st.data_queue.pop_front() {
                write_buf.push_back((chunk, 0));
            }
            if st.remote_fin {
                remote_fin = true;
            }
        }

        // 2. Non-blocking write of buffered inbound bytes to local UnixStream (B5).
        while let Some((chunk, off)) = write_buf.front_mut() {
            if local_wr_shutdown {
                break;
            }
            match send_nonblocking_nosigpipe(&local_sock, &chunk[*off..]) {
                Ok(0) => {
                    local_wr_shutdown = true;
                    local_hup = true;
                    break;
                }
                Ok(n) => {
                    *off += n;
                    if *off >= chunk.len() {
                        write_buf.pop_front();
                    }
                    parts.rx_state.note_written(n);
                    unacked_written = unacked_written.saturating_add(n as u32);
                    if unacked_written >= win_threshold {
                        let grant = unacked_written.min(parts.rx_window_limit);
                        unacked_written -= grant;
                        if let Ok(frame) = StreamFrame::encode_win(grant)
                            && let Err(e) =
                                publish_frame(&parts.tx_pub, frame, &parts.abort, &parts.abort_ctx)
                        {
                            break 'pump e;
                        }
                    }
                }
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => break,
                Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                Err(_) => {
                    // Local peer closed its read side (EPIPE / ECONNRESET).
                    let mut dropped = 0usize;
                    while let Some((c, o)) = write_buf.pop_front() {
                        dropped += c.len().saturating_sub(o);
                    }
                    if dropped > 0 {
                        parts.rx_state.note_written(dropped);
                    }
                    if !sent_fin {
                        let _ = publish_frame(
                            &parts.tx_pub,
                            StreamFrame::encode_fin(),
                            &parts.abort,
                            &parts.abort_ctx,
                        );
                    }
                    break 'pump "local_write_closed";
                }
            }
        }

        // 3. Deliver clean directional EOF to local peer once pre-FIN bytes are flushed.
        if remote_fin && write_buf.is_empty() && !local_wr_shutdown {
            let _ = local_sock.shutdown(Shutdown::Write);
            local_wr_shutdown = true;
        }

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
            if let Err(e) = publish_frame(&parts.tx_pub, frame, &parts.abort, &parts.abort_ctx) {
                break 'pump e;
            }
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
                        if let Err(e) = publish_frame(
                            &parts.tx_pub,
                            StreamFrame::encode_fin(),
                            &parts.abort,
                            &parts.abort_ctx,
                        ) {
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
                    if let Err(e) =
                        publish_frame(&parts.tx_pub, frame, &parts.abort, &parts.abort_ctx)
                    {
                        break 'pump e;
                    }
                    send_credit -= n as u32;
                    chunks_this_turn += 1;
                }
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => break,
                Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                Err(_) => {
                    if !sent_fin {
                        let _ = publish_frame(
                            &parts.tx_pub,
                            StreamFrame::encode_fin(),
                            &parts.abort,
                            &parts.abort_ctx,
                        );
                    }
                    break 'pump "local_read_error";
                }
            }
        }

        // 6. Check clean completion and full-close (POLLHUP) conditions.
        if local_rd_eof && remote_fin && write_buf.is_empty() {
            break 'pump "eof";
        }
        if remote_fin && write_buf.is_empty() && parts.pub_match.is_peer_gone() {
            // Peer finished sending (FIN) AND dropped its inbound subscriber
            // (full close rather than half-close), and we already flushed every
            // pre-FIN byte and called shutdown(SHUT_WR) on our local socket.
            break 'pump "remote_eof";
        }
        if local_hup {
            match parts.role {
                PumpRole::Caller => {
                    // Viewer closed/SIGKILLed stream.sock completely (even if
                    // send_credit == 0): send FIN and tear down immediately so
                    // rmux/<caller>/stream/<id> undeclares without waiting.
                    if !sent_fin {
                        let _ = publish_frame(
                            &parts.tx_pub,
                            StreamFrame::encode_fin(),
                            &parts.abort,
                            &parts.abort_ctx,
                        );
                    }
                    break 'pump "local_close";
                }
                PumpRole::Target => {
                    // On target, only exit once all readable bytes (e.g. ERROR
                    // restart) have been drained to local_rd_eof; if backpressured
                    // (send_credit == 0), stay parked until WIN or caller abort.
                    if local_rd_eof {
                        break 'pump "local_close";
                    }
                }
            }
        }

        // If we stopped reading solely due to MAX_READ_CHUNKS_PER_TURN and still
        // have credit or queued rx, loop immediately without parking in poll(2).
        if chunks_this_turn >= MAX_READ_CHUNKS_PER_TURN && !local_rd_eof && send_credit > 0 {
            continue;
        }
        // Re-check pending wake before entering poll(2) so no event is missed.
        if parts.rx_state.wake.pending.load(Ordering::Acquire) {
            continue;
        }

        // 7. Park event-driven in poll(2) (zero timers).
        let mut local_events: libc::c_short = 0;
        if !local_rd_eof && initial_tx.is_empty() && send_credit > 0 {
            local_events |= libc::POLLIN;
        }
        if !write_buf.is_empty() && !local_wr_shutdown {
            local_events |= libc::POLLOUT;
        }
        let mut fds = [
            libc::pollfd {
                fd: local_sock.as_raw_fd(),
                events: local_events,
                revents: 0,
            },
            libc::pollfd {
                fd: parts.wake_rd.as_raw_fd(),
                events: libc::POLLIN,
                revents: 0,
            },
        ];
        // SAFETY: valid 2-element pollfd array pointing at owned open fds.
        let rc = unsafe { libc::poll(fds.as_mut_ptr(), fds.len() as libc::nfds_t, -1) };
        if rc < 0 {
            let err = io::Error::last_os_error();
            if err.kind() == io::ErrorKind::Interrupted {
                continue;
            }
            break 'pump "poll_error";
        }
        if (fds[0].revents & (libc::POLLHUP | libc::POLLERR | libc::POLLNVAL)) != 0 {
            local_hup = true;
        }
    };

    // Epilogue: close local socket, undeclare subscriber & stream token.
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
        }
    }
}

struct TargetRegistry {
    stopped: bool,
    total: usize,
    by_caller: BTreeMap<String, usize>,
    active: HashMap<(String, String), StreamAbort>,
    by_caller_ids: HashMap<String, HashSet<String>>,
    /// Bounded FIFO ring of recently-deleted `(caller, stream_id)` tokens so
    /// an open query arriving after a caller's token DELETE is rejected cleanly.
    deleted_order: VecDeque<(String, String)>,
    deleted_set: HashSet<(String, String)>,
    active_workers: usize,
    #[cfg(feature = "test-seams")]
    rx_states: HashMap<(String, String), Arc<RxState>>,
}

impl TargetRegistry {
    fn new() -> Self {
        Self {
            stopped: false,
            total: 0,
            by_caller: BTreeMap::new(),
            active: HashMap::new(),
            by_caller_ids: HashMap::new(),
            deleted_order: VecDeque::new(),
            deleted_set: HashSet::new(),
            active_workers: 0,
            #[cfg(feature = "test-seams")]
            rx_states: HashMap::new(),
        }
    }

    fn record_deleted_token(&mut self, caller: String, id: String) {
        let key = (caller, id);
        if self.deleted_set.insert(key.clone()) {
            self.deleted_order.push_back(key);
            while self.deleted_order.len() > RECENTLY_DELETED_CAP {
                if let Some(old) = self.deleted_order.pop_front() {
                    self.deleted_set.remove(&old);
                }
            }
        }
    }
}

struct TargetShared {
    cfg: StreamTargetConfig,
    conn: Conn,
    resolver: Arc<dyn ServiceResolver>,
    stop_ctx: Context,
    reg: Mutex<TargetRegistry>,
    workers_cv: Condvar,
}

struct TargetSlotGuard {
    shared: Arc<TargetShared>,
    caller: String,
    stream_id: String,
}

impl Drop for TargetSlotGuard {
    fn drop(&mut self) {
        let mut reg = self.shared.reg.lock().unwrap_or_else(|e| e.into_inner());
        reg.total = reg.total.saturating_sub(1);
        if let Some(c) = reg.by_caller.get_mut(&self.caller) {
            *c = c.saturating_sub(1);
            if *c == 0 {
                reg.by_caller.remove(&self.caller);
            }
        }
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
        let shared = Arc::new(TargetShared {
            cfg: cfg.clone(),
            conn: conn.clone(),
            resolver,
            stop_ctx: stop_ctx.clone(),
            reg: Mutex::new(TargetRegistry::new()),
            workers_cv: Condvar::new(),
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
    pub fn declare_serves_stream(&self) -> anyhow::Result<()> {
        let mut guard = self.serves_token.lock().unwrap_or_else(|e| e.into_inner());
        if guard.is_none() {
            let tok = self
                .shared
                .conn
                .declare_alive(&subject_serves(&self.shared.cfg.host, OP_STREAM))?;
            self.shared
                .conn
                .flush_timeout(self.shared.cfg.open_timeout)?;
            *guard = Some(tok);
        }
        Ok(())
    }

    /// Undeclares `rmux/<host>/serves/stream` immediately.
    pub fn undeclare_serves_stream(&self) -> anyhow::Result<()> {
        let mut guard = self.serves_token.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(mut tok) = guard.take() {
            tok.undeclare()?;
            let _ = self.shared.conn.flush_timeout(self.shared.cfg.open_timeout);
        }
        Ok(())
    }

    /// Current active incoming stream count and breakdown by verified caller host.
    pub fn counts(&self) -> (usize, BTreeMap<String, usize>) {
        let reg = self.shared.reg.lock().unwrap_or_else(|e| e.into_inner());
        (reg.total, reg.by_caller.clone())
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
        if let Some(mut tok) = self
            .serves_token
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take()
        {
            let _ = tok.undeclare();
        }
        // 2. Undeclare `stream/open/*` queryable.
        if let Some(mut sub) = self
            .open_sub
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take()
        {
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

    let (slot_guard, worker_guard) = {
        let mut reg = shared.reg.lock().unwrap_or_else(|e| e.into_inner());
        if reg.stopped {
            send_open_reply(
                &msg,
                &StreamOpenReply::err(StreamErrorCode::BusDown.as_str(), "stream target stopping"),
            );
            return;
        }
        let key = (caller.clone(), req.stream_id.clone());
        if reg.deleted_set.contains(&key) {
            send_open_reply(
                &msg,
                &StreamOpenReply::err(
                    StreamErrorCode::HostOffline.as_str(),
                    "caller stream token already closed",
                ),
            );
            return;
        }
        if reg.active.contains_key(&key) {
            send_open_reply(
                &msg,
                &StreamOpenReply::err(
                    StreamErrorCode::Refused.as_str(),
                    "duplicate stream id already open",
                ),
            );
            return;
        }
        if reg.total >= shared.cfg.max_streams_per_host {
            send_open_reply(
                &msg,
                &StreamOpenReply::err(
                    StreamErrorCode::TooMany.as_str(),
                    format!(
                        "host stream cap ({}) reached",
                        shared.cfg.max_streams_per_host
                    ),
                ),
            );
            return;
        }
        let caller_count = reg.by_caller.get(&caller).copied().unwrap_or(0);
        if caller_count >= shared.cfg.max_streams_per_caller {
            send_open_reply(
                &msg,
                &StreamOpenReply::err(
                    StreamErrorCode::TooMany.as_str(),
                    format!(
                        "per-caller stream cap ({}) reached for {caller}",
                        shared.cfg.max_streams_per_caller
                    ),
                ),
            );
            return;
        }
        reg.total += 1;
        *reg.by_caller.entry(caller.clone()).or_insert(0) += 1;
        reg.active.insert(key.clone(), abort.clone());
        #[cfg(feature = "test-seams")]
        reg.rx_states.insert(key, Arc::clone(&rx_state));
        reg.by_caller_ids
            .entry(caller.clone())
            .or_default()
            .insert(req.stream_id.clone());
        reg.active_workers += 1;
        (
            TargetSlotGuard {
                shared: Arc::clone(shared),
                caller: caller.clone(),
                stream_id: req.stream_id.clone(),
            },
            WorkerCountGuard {
                shared: Arc::clone(shared),
            },
        )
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
    seen_hosts: HashSet<String>,
    known_hosts: HashSet<String>,
    ready_hosts: HashSet<String>,
    link_ver: HashMap<String, u64>,
    down_reasons: HashMap<String, &'static str>,
    active_probe_down_reason: Option<&'static str>,
    next_watcher_id: u64,
    watchers: HashMap<u64, WatcherSlot>,
    outgoing: HashMap<String, HashMap<String, StreamAbort>>,
    active_pumps: usize,
    #[cfg(feature = "test-seams")]
    outgoing_rx: HashMap<(String, String), Arc<RxState>>,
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
            seen_hosts: HashSet::new(),
            known_hosts: HashSet::new(),
            ready_hosts: HashSet::new(),
            link_ver: HashMap::new(),
            down_reasons: HashMap::new(),
            active_probe_down_reason: None,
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

    fn maybe_mark_ready(&mut self, host: &str) {
        if self.alive_hosts.contains(host)
            && self.serves_stream_hosts.contains(host)
            && self.ready_hosts.insert(host.to_string())
        {
            self.down_reasons.remove(host);
            let ver = self.bump_ver(host);
            self.broadcast(LinkFeedEvent::Link {
                host: host.to_string(),
                up: true,
                reason: None,
                ver,
            });
        }
    }

    fn maybe_mark_down(&mut self, host: &str) {
        if self.ready_hosts.remove(host) {
            let reason = self.active_probe_down_reason.unwrap_or("host_offline");
            self.down_reasons.insert(host.to_string(), reason);
            let ver = self.bump_ver(host);
            self.broadcast(LinkFeedEvent::Link {
                host: host.to_string(),
                up: false,
                reason: Some(reason.to_string()),
                ver,
            });
        }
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

    /// Drains the wake pipe before calling [`LinkSubscription::try_recv_checked`].
    pub fn drain_wake(&self) {
        if let (Some(rd), Some(tx)) = (&self.wake_rd, &self.wake_tx) {
            tx.clear_and_drain(rd.as_raw_fd());
        }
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
    /// Runs the non-blocking credit-windowed byte pump on the current thread
    /// until EOF, `[FIN]`, protocol error, liveliness `DELETE`, or shutdown.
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
pub struct LinkTracker {
    own_host: String,
    bus_dir: Option<PathBuf>,
    window: u32,
    open_timeout: Duration,
    stop_ctx: Context,
    stop_cancel: CancelFn,
    next_session_id: AtomicU64,
    state: Mutex<LinkState>,
    pumps_cv: Condvar,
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
            stop_ctx,
            stop_cancel,
            next_session_id: AtomicU64::new(1),
            state: Mutex::new(LinkState::new()),
            pumps_cv: Condvar::new(),
        })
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

        let mut sub = alive_conn.subscribe_keys(&[
            SubscribeKey::Alive(subject_alive("*")),
            SubscribeKey::Alive(subject_serves("*", OP_STREAM)),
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
            st.alive_conn = Some(alive_conn);
            st.alive_hosts.clear();
            st.serves_stream_hosts.clear();
            st.ready_hosts.clear();
            st.broadcast(LinkFeedEvent::Bus { up: true });
        }
        on_ready();

        let serves_suffix = format!("serves/{OP_STREAM}");
        while let Ok(msg) = sub.next_msg_ctx(&loop_ctx) {
            let deleted = msg.is_delete();
            let alive_host = host_of_key(&msg.subject, "alive");
            if !alive_host.is_empty() {
                let aborts = {
                    let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
                    if st.session_id != session_id {
                        break;
                    }
                    if !deleted {
                        st.alive_hosts.insert(alive_host.to_string());
                        st.seen_hosts.insert(alive_host.to_string());
                        st.maybe_mark_ready(alive_host);
                        Vec::new()
                    } else {
                        st.alive_hosts.remove(alive_host);
                        st.maybe_mark_down(alive_host);
                        st.outgoing
                            .get(alive_host)
                            .map(|m| m.values().cloned().collect())
                            .unwrap_or_default()
                    }
                };
                for a in aborts {
                    a.trigger("alive_delete");
                }
                continue;
            }
            let serves_host = host_of_key(&msg.subject, &serves_suffix);
            if !serves_host.is_empty() {
                let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
                if st.session_id != session_id {
                    break;
                }
                if !deleted {
                    st.serves_stream_hosts.insert(serves_host.to_string());
                    st.seen_hosts.insert(serves_host.to_string());
                    st.maybe_mark_ready(serves_host);
                } else {
                    st.serves_stream_hosts.remove(serves_host);
                    st.maybe_mark_down(serves_host);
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
            st.ready_hosts.clear();
            st.broadcast(LinkFeedEvent::Bus { up: false });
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
    /// `agent-busd` delivers a genuine liveliness subscription `DELETE` tagged
    /// with the probe's down reason (`waking` or `network_changed`).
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

        let (conn, alive_conn) = {
            let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
            let Some(conn) = st.conn.clone() else {
                return Err(StreamDialError::new(
                    StreamErrorCode::BusDown,
                    "local bus is not connected",
                ));
            };
            st.active_probe_down_reason = down_reason;
            (conn, st.alive_conn.clone())
        };

        struct ProbeReasonGuard<'a>(&'a LinkTracker);
        impl Drop for ProbeReasonGuard<'_> {
            fn drop(&mut self) {
                self.0
                    .state
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .active_probe_down_reason = None;
            }
        }
        let _guard = ProbeReasonGuard(self);

        let req = ProbeRequest {
            reason: reason.to_string(),
            gone_addrs: Vec::new(),
        };
        if let Err(e) = conn.probe_ctx(&self.stop_ctx, &req, self.open_timeout) {
            if self.stop_ctx.is_done() {
                return Err(StreamDialError::new(
                    StreamErrorCode::BusDown,
                    "bus stream server stopping",
                ));
            }
            return Err(StreamDialError::new(
                StreamErrorCode::BusDown,
                format!("bus probe failed: {e:#}"),
            ));
        }
        if let Some(ac) = alive_conn {
            let _ = ac.flush_timeout(self.open_timeout);
        }
        Ok(())
    }

    fn is_known_host(&self, st: &LinkState, host: &str) -> bool {
        if st.alive_hosts.contains(host)
            || st.serves_stream_hosts.contains(host)
            || st.seen_hosts.contains(host)
            || st.known_hosts.contains(host)
        {
            return true;
        }
        if let Some(dir) = &self.bus_dir {
            return load_peers(dir)
                .unwrap_or_default()
                .iter()
                .any(|p| p.host == host);
        }
        false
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
        let host = match &self.bus_dir {
            Some(dir) => canonical_host(dir, &self.own_host, raw_host),
            None => raw_host.to_string(),
        };
        if let Err(e) = validate_host(&host) {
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
        let conn = {
            let st = self.state.lock().unwrap_or_else(|e| e.into_inner());
            let Some(conn) = st.conn.clone() else {
                return Err(StreamDialError::new(
                    StreamErrorCode::BusDown,
                    "local bus is not connected",
                ));
            };
            if !self.is_known_host(&st, &host) {
                return Err(StreamDialError::new(
                    StreamErrorCode::NoHost,
                    format!("unknown host {host:?}"),
                ));
            }
            if !st.alive_hosts.contains(&host) {
                return Err(StreamDialError::new(
                    StreamErrorCode::HostOffline,
                    format!("host {host} is offline"),
                ));
            }
            if !st.serves_stream_hosts.contains(&host) {
                return Err(StreamDialError::new(
                    StreamErrorCode::NotReady,
                    format!("host {host} is not advertising serves/stream yet"),
                ));
            }
            conn
        };

        let caller = conn.caller().to_string();
        let stream_id = random_stream_id()
            .map_err(|e| StreamDialError::new(StreamErrorCode::BusDown, format!("{e:#}")))?;
        let (wake_rd, wake_tx) = wake_pipe().map_err(|e| {
            StreamDialError::new(
                StreamErrorCode::BusDown,
                format!("allocating wake pipe: {e}"),
            )
        })?;
        let (abort, abort_ctx) = StreamAbort::new(&self.stop_ctx, wake_tx.clone());
        let rx_state = RxState::new(self.window, wake_tx.clone());

        let c2s_key = subject_stream_data(&host, &caller, &stream_id, STREAM_DIR_C2S);
        let s2c_key = subject_stream_data(&host, &caller, &stream_id, STREAM_DIR_S2C);
        let token_key = subject_stream_token(&caller, &stream_id);
        let open_key = subject_stream_open(&host, &caller);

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
            if !st.alive_hosts.contains(&host) {
                return Err(StreamDialError::new(
                    StreamErrorCode::HostOffline,
                    format!("host {host} went offline"),
                ));
            }
            st.outgoing
                .entry(host.clone())
                .or_default()
                .insert(stream_id.clone(), abort.clone());
            #[cfg(feature = "test-seams")]
            st.outgoing_rx
                .insert((host.clone(), stream_id.clone()), Arc::clone(&rx_state));
            st.active_pumps += 1;
            OutgoingGuard {
                tracker: Arc::clone(self),
                target: host.clone(),
                stream_id: stream_id.clone(),
                counted_pump: true,
            }
        };

        let open_deadline = Instant::now() + self.open_timeout;

        // B2 step 1: declare `s2c` subscriber, `c2s` publisher (with matching
        // listener), and `rmux/<caller>/stream/<id>` token, then flush router
        // BEFORE sending the open query.
        let s2c_sub = declare_stream_subscriber(&conn, &s2c_key, Arc::clone(&rx_state))
            .map_err(|e| StreamDialError::new(StreamErrorCode::BusDown, format!("{e:#}")))?;
        let c2s_pub = declare_stream_publisher(&conn, &c2s_key)
            .map_err(|e| StreamDialError::new(StreamErrorCode::BusDown, format!("{e:#}")))?;
        let mut pub_match = PubMatch::attach(&c2s_pub, wake_tx)
            .map_err(|e| StreamDialError::new(StreamErrorCode::BusDown, format!("{e:#}")))?;
        let stream_token = conn
            .declare_alive(&token_key)
            .map_err(|e| StreamDialError::new(StreamErrorCode::BusDown, format!("{e:#}")))?;
        conn.flush_timeout(self.open_timeout)
            .map_err(|e| StreamDialError::new(StreamErrorCode::BusDown, format!("{e:#}")))?;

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
            .map_err(|e| StreamDialError::new(StreamErrorCode::BusDown, format!("{e}")))?;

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
                if !st.alive_hosts.contains(&host) {
                    return Err(StreamDialError::new(
                        StreamErrorCode::HostOffline,
                        format!("host {host} is offline"),
                    ));
                }
                if !st.serves_stream_hosts.contains(&host) {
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
            return Err(StreamDialError::new(
                StreamErrorCode::parse(&reply.code),
                if reply.message.is_empty() {
                    format!("host {host} refused stream open ({})", reply.code)
                } else {
                    reply.message
                },
            ));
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
            st.outgoing
                .values()
                .flat_map(|m| m.values().cloned())
                .collect()
        };
        self.stop_cancel.cancel();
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
    use super::*;
    use crate::contract::{
        STREAM_DIR_C2S, STREAM_DIR_S2C, stream_open_caller_of, stream_token_parts,
        subject_stream_data, subject_stream_open, subject_stream_open_any_caller,
        subject_stream_token, validate_stream_id, validate_stream_service,
    };

    #[test]
    fn frame_round_trip_data_win_fin() {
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
            credit: STREAM_WINDOW,
        };
        let enc_win = win.encode().unwrap();
        assert_eq!(enc_win.len(), 5);
        assert_eq!(StreamFrame::decode(&enc_win).unwrap(), win);

        let fin = StreamFrame::Fin;
        let enc_fin = fin.encode().unwrap();
        assert_eq!(enc_fin, vec![FRAME_TAG_FIN]);
        assert_eq!(StreamFrame::decode(&enc_fin).unwrap(), fin);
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
        let mut zero_win = vec![FRAME_TAG_WIN];
        zero_win.extend_from_slice(&0u32.to_be_bytes());
        assert_eq!(
            StreamFrame::decode(&zero_win),
            Err(FrameError::InvalidWinCredit(0))
        );
        let mut over_win = vec![FRAME_TAG_WIN];
        over_win.extend_from_slice(&(STREAM_WINDOW + 1).to_be_bytes());
        assert_eq!(
            StreamFrame::decode(&over_win),
            Err(FrameError::InvalidWinCredit(STREAM_WINDOW + 1))
        );
        assert_eq!(
            StreamFrame::encode_win(0),
            Err(FrameError::InvalidWinCredit(0))
        );
        assert_eq!(
            StreamFrame::encode_win(STREAM_WINDOW + 1),
            Err(FrameError::InvalidWinCredit(STREAM_WINDOW + 1))
        );

        assert_eq!(
            StreamFrame::decode(&[FRAME_TAG_FIN, 0]),
            Err(FrameError::InvalidFinLen(2))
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
            "rmux/laptop-2/view/deadbeef",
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
}
