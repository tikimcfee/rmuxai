//! Per-connection inbox, bounded outbound frame queue, NDJSON encoders, and
//! socket EOF/drain helpers for `<bus_dir>/control.sock`.

use std::collections::{HashSet, VecDeque};
use std::io;
use std::os::fd::{AsRawFd, OwnedFd};
use std::os::unix::net::UnixStream;
use std::sync::{Arc, Condvar, Mutex};

use agent_base::util::sanitize_terminal;
use agent_wire::{
    CONTROL_CLOSE_SLOW_SUBSCRIBER, CONTROL_EV_CLOSING, ControlClosingEvent, ControlEvent,
    ControlResponse,
};

use super::super::bus_sock::{is_peer_write_closed, send_nosigpipe, wake_fd};
use super::{MAX_CONTROL_RECV_BYTES_PER_ITER, MAX_CONTROL_RESP_LINE, MAX_CONTROL_TOTAL_OUT_BYTES};

/// Discards any buffered unread client bytes before closing `sock` after
/// writing a terminal reply (`close_after_flush` or connection-cap refusal) so
/// Linux `AF_UNIX` `close()` delivers a clean EOF instead of `ECONNRESET`.
pub(super) fn drain_unread_nonblocking(sock: &UnixStream) {
    let mut buf = [0u8; 4096];
    let mut drained = 0usize;
    while drained < MAX_CONTROL_RECV_BYTES_PER_ITER {
        // SAFETY: non-blocking drain of owned socket fd into stack buffer.
        let n = unsafe {
            libc::recv(
                sock.as_raw_fd(),
                buf.as_mut_ptr().cast(),
                buf.len(),
                libc::MSG_DONTWAIT,
            )
        };
        if n > 0 {
            drained += n as usize;
        } else {
            break;
        }
    }
}

pub(super) struct ConnInboxState {
    pub(super) rpc_replies: VecDeque<Arc<[u8]>>,
    pub(super) events: VecDeque<Arc<[u8]>>,
    pub(super) event_bytes: usize,
    pub(super) slow_overflow: bool,
    /// `None` => all hosts; `Some(set)` => only those canonical host names.
    pub(super) hosts_filter: Option<HashSet<String>>,
    pub(super) own_host_subscribed: bool,
    pub(super) subscribed: bool,
    /// Set once `handle_control_conn` begins teardown so off-slot workers
    /// (`OP_SPAWN`) drop late replies cleanly without queuing or touching the
    /// wake pipe.
    pub(super) closed: bool,
    /// Number of off-slot `OP_SPAWN` workers started by this connection whose
    /// reply has not been pushed yet (used so half-close `SHUT_WR` waits for
    /// the reply while a full disconnect exits immediately).
    pub(super) pending_spawns: usize,
}

impl ConnInboxState {
    pub(super) fn new() -> Self {
        Self {
            rpc_replies: VecDeque::new(),
            events: VecDeque::new(),
            event_bytes: 0,
            slow_overflow: false,
            hosts_filter: None,
            own_host_subscribed: false,
            subscribed: false,
            closed: false,
            pending_spawns: 0,
        }
    }

    pub(super) fn matches_host(&self, host: Option<&str>) -> bool {
        match (&self.hosts_filter, host) {
            (None, _) => true,
            (Some(_), None) => true,
            (Some(set), Some(h)) => set.iter().any(|want| want.eq_ignore_ascii_case(h)),
        }
    }
}

pub(super) struct ConnInbox {
    pub(super) mu: Mutex<ConnInboxState>,
    pub(super) wake_wr: Arc<OwnedFd>,
    pub(super) max_event_bytes: usize,
}

impl ConnInbox {
    pub(super) fn new(wake_wr: Arc<OwnedFd>, max_event_bytes: usize) -> Self {
        Self {
            mu: Mutex::new(ConnInboxState::new()),
            wake_wr,
            max_event_bytes,
        }
    }

    /// Queues one pre-encoded event line for this connection. If queueing
    /// `line` would exceed `max_event_bytes` (including a single event larger
    /// than `max_event_bytes`), latches `slow_overflow = true`, drops queued
    /// events, and wakes the connection loop to enter slow-subscriber close.
    pub(super) fn push_event_line(&self, line: Arc<[u8]>) {
        let mut st = self.mu.lock().unwrap_or_else(|e| e.into_inner());
        if !st.subscribed || st.slow_overflow {
            return;
        }
        if st.event_bytes.saturating_add(line.len()) > self.max_event_bytes {
            st.slow_overflow = true;
            st.events.clear();
            st.event_bytes = 0;
        } else {
            st.event_bytes += line.len();
            st.events.push_back(line);
        }
        drop(st);
        wake_fd(self.wake_wr.as_raw_fd());
    }

    pub(super) fn push_rpc_reply(&self, line: Vec<u8>) {
        let mut st = self.mu.lock().unwrap_or_else(|e| e.into_inner());
        if st.closed {
            return;
        }
        st.rpc_replies.push_back(Arc::from(line));
        drop(st);
        wake_fd(self.wake_wr.as_raw_fd());
    }

    pub(super) fn begin_spawn(&self) {
        let mut st = self.mu.lock().unwrap_or_else(|e| e.into_inner());
        st.pending_spawns = st.pending_spawns.saturating_add(1);
    }

    /// Completes one off-slot `OP_SPAWN` worker for this connection, pushing
    /// `reply` if present and the connection is still open, and waking the
    /// connection's `poll(2)` loop. If the connection already closed, silently
    /// drops the reply without panicking, logging, or touching `wake_wr`.
    pub(super) fn finish_spawn(&self, reply: Option<Vec<u8>>) {
        let mut st = self.mu.lock().unwrap_or_else(|e| e.into_inner());
        st.pending_spawns = st.pending_spawns.saturating_sub(1);
        if st.closed {
            return;
        }
        if let Some(line) = reply {
            st.rpc_replies.push_back(Arc::from(line));
        }
        drop(st);
        wake_fd(self.wake_wr.as_raw_fd());
    }
}

struct OutFrame {
    bytes: Arc<[u8]>,
    off: usize,
    is_event: bool,
}

/// Bounded outbound NDJSON write queue for a single `control.sock` connection.
///
/// Tracks total queued bytes (capped at [`MAX_CONTROL_TOTAL_OUT_BYTES`]) and
/// queued event bytes (capped at `max_event_bytes`) separately so slow event
/// subscribers trigger a clean terminal [`ControlClosingEvent`] without
/// unbounded memory growth.
pub(super) struct OutboundQueue {
    frames: VecDeque<OutFrame>,
    total_bytes: usize,
    event_bytes: usize,
    max_event_bytes: usize,
}

impl OutboundQueue {
    pub(super) fn new(max_event_bytes: usize) -> Self {
        Self {
            frames: VecDeque::new(),
            total_bytes: 0,
            event_bytes: 0,
            max_event_bytes,
        }
    }

    pub(super) fn is_empty(&self) -> bool {
        self.frames.is_empty()
    }

    pub(super) fn clear(&mut self) {
        self.frames.clear();
        self.total_bytes = 0;
        self.event_bytes = 0;
    }

    pub(super) fn push(
        &mut self,
        bytes: Arc<[u8]>,
        is_event: bool,
    ) -> Result<(), (usize, &'static str)> {
        if is_event && self.event_bytes.saturating_add(bytes.len()) > self.max_event_bytes {
            return Err((self.max_event_bytes, "outbound event queue"));
        }
        if self.total_bytes.saturating_add(bytes.len()) > MAX_CONTROL_TOTAL_OUT_BYTES {
            return Err((MAX_CONTROL_TOTAL_OUT_BYTES, "outbound queue"));
        }
        self.total_bytes += bytes.len();
        if is_event {
            self.event_bytes += bytes.len();
        }
        self.frames.push_back(OutFrame {
            bytes,
            off: 0,
            is_event,
        });
        Ok(())
    }

    /// Flushes queued frames non-blockingly onto `sock`. Returns `true` if the
    /// peer read side closed (`Ok(0)` or terminal socket write error).
    pub(super) fn flush_to(&mut self, sock: &UnixStream) -> bool {
        while let Some(front) = self.frames.front_mut() {
            match send_nosigpipe(sock, &front.bytes[front.off..]) {
                Ok(0) => return true,
                Ok(n) => {
                    front.off += n;
                    self.total_bytes = self.total_bytes.saturating_sub(n);
                    if front.is_event {
                        self.event_bytes = self.event_bytes.saturating_sub(n);
                    }
                    if front.off >= front.bytes.len() {
                        self.frames.pop_front();
                    }
                }
                Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => break,
                Err(_) => return true,
            }
        }
        false
    }

    /// Rewrites the queue for bounded slow-subscriber shutdown: keeps only the
    /// unwritten tail of any partially-written front frame (plus already-queued
    /// non-event replies when only the event queue overflowed), drops all unsent
    /// event frames, appends the terminal [`ControlClosingEvent`], and recomputes
    /// `total_bytes` / `event_bytes`. The caller drops event guards, sets
    /// `close_after_flush = true`, and stays in the existing `poll(2)` loop on
    /// `POLLOUT`, the wake pipe, and `stop` (bounded memory, zero timers).
    pub(super) fn prepare_slow_closing(
        &mut self,
        keep_non_event_replies: bool,
        limit_bytes: usize,
        what: &str,
    ) {
        let mut kept = VecDeque::new();
        let mut total = 0usize;
        while let Some(frame) = self.frames.pop_front() {
            if frame.off > 0 || (keep_non_event_replies && !frame.is_event) {
                total += frame.bytes.len().saturating_sub(frame.off);
                kept.push_back(frame);
            }
        }
        let closing = ControlClosingEvent {
            ev: CONTROL_EV_CLOSING.to_string(),
            reason: CONTROL_CLOSE_SLOW_SUBSCRIBER.to_string(),
            limit_bytes: limit_bytes as u64,
            message: format!("{what} exceeded {limit_bytes} bytes; closing connection"),
        };
        if let Some(bytes) = encode_closing_line(&closing) {
            total += bytes.len();
            kept.push_back(OutFrame {
                bytes: Arc::from(bytes),
                off: 0,
                is_event: false,
            });
        }
        self.frames = kept;
        self.total_bytes = total;
        self.event_bytes = 0;
    }

    /// Drops unsent queued event frames on `events_unsubscribe` while
    /// preserving any partially-written front frame and all non-event replies.
    pub(super) fn drop_unsent_events(&mut self) {
        let mut kept = VecDeque::with_capacity(self.frames.len());
        let mut total = 0usize;
        let mut event_total = 0usize;
        while let Some(frame) = self.frames.pop_front() {
            if frame.off > 0 || !frame.is_event {
                let rem = frame.bytes.len().saturating_sub(frame.off);
                total += rem;
                if frame.is_event {
                    event_total += rem;
                }
                kept.push_back(frame);
            }
        }
        self.frames = kept;
        self.total_bytes = total;
        self.event_bytes = event_total;
    }
}

pub(super) fn encode_response_line(resp: &ControlResponse) -> Vec<u8> {
    let encoded = match serde_json::to_vec(resp) {
        Ok(mut v) => {
            v.push(b'\n');
            v
        }
        Err(e) => {
            let fallback = ControlResponse {
                id: resp.id,
                ok: false,
                error: sanitize_terminal(&format!("encoding control response: {e}")),
                ..Default::default()
            };
            let mut v = serde_json::to_vec(&fallback)
                .unwrap_or_else(|_| br#"{"id":0,"ok":false,"error":"encoding error"}"#.to_vec());
            v.push(b'\n');
            v
        }
    };
    if encoded.len() > MAX_CONTROL_RESP_LINE {
        let too_big = ControlResponse {
            id: resp.id,
            ok: false,
            error: format!(
                "RPC response exceeds {} byte limit (narrow `only`, `sessions`, or `history`)",
                MAX_CONTROL_RESP_LINE
            ),
            ..Default::default()
        };
        let mut v = serde_json::to_vec(&too_big)
            .unwrap_or_else(|_| br#"{"id":0,"ok":false,"error":"response too large"}"#.to_vec());
        v.push(b'\n');
        return v;
    }
    encoded
}

pub(super) fn encode_event_line(ev: &ControlEvent) -> Option<Vec<u8>> {
    let mut v = serde_json::to_vec(ev).ok()?;
    v.push(b'\n');
    Some(v)
}

/// Encodes one [`ControlClosingEvent`] as a single NDJSON wire line.
pub(super) fn encode_closing_line(closing: &ControlClosingEvent) -> Option<Vec<u8>> {
    let mut bytes = serde_json::to_vec(closing).ok()?;
    bytes.push(b'\n');
    Some(bytes)
}

/// Returns `true` when a connection that already hit `read_eof` with an empty
/// (or unwritable) outbound queue can safely close.
///
/// Lock order is strictly `rpc_workers` then `inbox.mu` (reverse of the RPC
/// worker's push-reply-then-decrement order) so a reply pushed right before a
/// worker drops `in_flight` to 0 can never be missed on half-close.
pub(super) fn should_exit_on_read_eof(
    rpc_workers: &(Mutex<usize>, Condvar),
    inbox: &ConnInbox,
    sock: &UnixStream,
    write_closed: bool,
) -> bool {
    let in_flight = *rpc_workers.0.lock().unwrap_or_else(|e| e.into_inner());
    let (subscribed, has_pending_replies, pending_spawns) = {
        let st = inbox.mu.lock().unwrap_or_else(|e| e.into_inner());
        (st.subscribed, !st.rpc_replies.is_empty(), st.pending_spawns)
    };
    if in_flight != 0 {
        return false;
    }
    if write_closed {
        return true;
    }
    !has_pending_replies && (!(subscribed || pending_spawns > 0) || is_peer_write_closed(sock))
}
