//! Symmetric per-stream non-blocking `poll(2)` / `kqueue(2)` byte pump (B4, B5).

use std::collections::VecDeque;
use std::io;
use std::net::Shutdown;
use std::os::fd::{AsRawFd, OwnedFd};
use std::os::unix::net::UnixStream;
use std::sync::Arc;
#[cfg(test)]
use std::sync::atomic::AtomicU64;
#[cfg(any(test, feature = "test-seams"))]
use std::sync::atomic::{AtomicBool, Ordering};

use zenoh::Wait;
use zenoh::pubsub::{Publisher, Subscriber};

use crate::client::AliveToken;
use crate::contract::{STREAM_CHUNK_MAX, STREAM_WIN_THRESHOLD};
use crate::runtime::Context;

use super::StreamFrame;
use super::channel::{PubMatch, RxState, publish_frame};
use super::io::{
    LocalWaiter, LocalWakeEvent, StreamAbort, configure_local_socket, recv_nonblocking,
    send_nonblocking_nosigpipe,
};

/// Max `DATA` chunks read per pump loop iteration before re-checking inbound
/// writes and `WIN` credits, keeping bidirectional traffic responsive under flood.
const MAX_READ_CHUNKS_PER_TURN: usize = 4;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum PumpRole {
    Caller,
    Target,
}

pub(super) struct PumpParts {
    pub(super) role: PumpRole,
    pub(super) tx_pub: Publisher<'static>,
    pub(super) pub_match: PubMatch,
    pub(super) _rx_sub: Subscriber<()>,
    pub(super) stream_token: Option<AliveToken>,
    pub(super) rx_state: Arc<RxState>,
    pub(super) wake_rd: OwnedFd,
    pub(super) abort: StreamAbort,
    pub(super) abort_ctx: Context,
    pub(super) peer_init_window: u32,
    pub(super) rx_window_limit: u32,
    #[cfg(test)]
    pub(super) loop_iters: Option<Arc<AtomicU64>>,
    #[cfg(test)]
    pub(super) on_drain_mid: Option<Box<dyn FnMut() + Send>>,
    #[cfg(any(test, feature = "test-seams"))]
    pub(super) suppress_rst: Option<Arc<AtomicBool>>,
}

/// Outbound flow-control credit window, sequence counter, and pipelined initial bytes.
struct TxWindow {
    peer_window: u64,
    sent_total: u64,
    peer_acked_total: u64,
    seq: u64,
    sent_fin: bool,
    initial_tx: Vec<u8>,
    initial_tx_off: usize,
}

impl TxWindow {
    fn new(peer_init_window: u32, initial_tx: Vec<u8>) -> Self {
        Self {
            peer_window: peer_init_window as u64,
            sent_total: 0,
            peer_acked_total: 0,
            seq: 0,
            sent_fin: false,
            initial_tx,
            initial_tx_off: 0,
        }
    }

    fn apply_win(&mut self, max_win_acked: u64) -> Result<(), &'static str> {
        if max_win_acked > self.peer_acked_total {
            if max_win_acked > self.sent_total {
                return Err("credit_overflow");
            }
            self.peer_acked_total = max_win_acked;
        }
        Ok(())
    }

    fn send_credit(&self) -> u32 {
        self.peer_acked_total
            .saturating_add(self.peer_window)
            .saturating_sub(self.sent_total)
            .min(self.peer_window) as u32
    }

    fn flush_initial(
        &mut self,
        parts: &PumpParts,
        put_failed: &mut bool,
    ) -> Result<(), &'static str> {
        let mut send_credit = self.send_credit();
        while self.initial_tx_off < self.initial_tx.len() && send_credit > 0 {
            let take = (self.initial_tx.len() - self.initial_tx_off)
                .min(send_credit as usize)
                .min(STREAM_CHUNK_MAX);
            self.seq = self.seq.saturating_add(1);
            let frame = StreamFrame::encode_data(
                self.seq,
                &self.initial_tx[self.initial_tx_off..self.initial_tx_off + take],
            )
            .map_err(|_| "encode_error")?;
            if let Err((e, pf)) =
                publish_frame(&parts.tx_pub, frame, &parts.abort, &parts.abort_ctx)
            {
                *put_failed = pf;
                return Err(e);
            }
            self.sent_total = self.sent_total.saturating_add(take as u64);
            send_credit -= take as u32;
            self.initial_tx_off += take;
            if self.initial_tx_off == self.initial_tx.len() {
                self.initial_tx.clear();
                self.initial_tx_off = 0;
            }
        }
        Ok(())
    }

    fn send_data(
        &mut self,
        payload: &[u8],
        parts: &PumpParts,
        put_failed: &mut bool,
    ) -> Result<(), &'static str> {
        self.seq = self.seq.saturating_add(1);
        let frame = StreamFrame::encode_data(self.seq, payload).map_err(|_| "encode_error")?;
        if let Err((e, pf)) = publish_frame(&parts.tx_pub, frame, &parts.abort, &parts.abort_ctx) {
            *put_failed = pf;
            return Err(e);
        }
        self.sent_total = self.sent_total.saturating_add(payload.len() as u64);
        Ok(())
    }

    fn send_fin_once(
        &mut self,
        parts: &PumpParts,
        put_failed: &mut bool,
    ) -> Result<(), &'static str> {
        if !self.sent_fin {
            self.sent_fin = true;
            if let Err((e, pf)) = publish_frame(
                &parts.tx_pub,
                StreamFrame::encode_fin(),
                &parts.abort,
                &parts.abort_ctx,
            ) {
                *put_failed = pf;
                return Err(e);
            }
        }
        Ok(())
    }
}

/// Inbound local-socket write queue, cumulative `WIN` ack accounting, and `FIN` shutdown state.
struct RxDrain {
    write_buf: VecDeque<(Vec<u8>, usize)>,
    written_total: u64,
    acked_total: u64,
    win_threshold: u64,
    remote_fin: bool,
    local_wr_shutdown: bool,
}

impl RxDrain {
    fn new(rx_window_limit: u32, peer_already_closed: bool) -> Self {
        Self {
            write_buf: VecDeque::new(),
            written_total: 0,
            acked_total: 0,
            win_threshold: (rx_window_limit / 4).clamp(1, STREAM_WIN_THRESHOLD) as u64,
            remote_fin: false,
            local_wr_shutdown: peer_already_closed,
        }
    }

    fn drop_write_buf(&mut self, rx_state: &RxState) {
        let mut dropped = 0usize;
        while let Some((c, o)) = self.write_buf.pop_front() {
            dropped += c.len().saturating_sub(o);
        }
        if dropped > 0 {
            rx_state.note_written(dropped);
        }
    }

    fn drain_to_local(
        &mut self,
        local_sock: &UnixStream,
        parts: &PumpParts,
        local_peer_closed: &mut bool,
        put_failed: &mut bool,
    ) -> Result<(), &'static str> {
        if self.local_wr_shutdown && !self.write_buf.is_empty() {
            self.drop_write_buf(&parts.rx_state);
        }
        while let Some((chunk, off)) = self.write_buf.front_mut() {
            if self.local_wr_shutdown {
                break;
            }
            match send_nonblocking_nosigpipe(local_sock, &chunk[*off..]) {
                Ok(0) => {
                    self.drop_write_buf(&parts.rx_state);
                    self.local_wr_shutdown = true;
                    *local_peer_closed = true;
                    break;
                }
                Ok(n) => {
                    *off += n;
                    if *off >= chunk.len() {
                        self.write_buf.pop_front();
                    }
                    parts.rx_state.note_written(n);
                    self.written_total = self.written_total.saturating_add(n as u64);
                    if self.written_total.saturating_sub(self.acked_total) >= self.win_threshold {
                        self.acked_total = self.written_total;
                        if let Ok(frame) = StreamFrame::encode_win(self.acked_total)
                            && let Err((e, pf)) =
                                publish_frame(&parts.tx_pub, frame, &parts.abort, &parts.abort_ctx)
                        {
                            *put_failed = pf;
                            return Err(e);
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
                    self.drop_write_buf(&parts.rx_state);
                    self.local_wr_shutdown = true;
                    *local_peer_closed = true;
                    break;
                }
                Err(_) => {
                    self.drop_write_buf(&parts.rx_state);
                    return Err("local_write_error");
                }
            }
        }
        // Replenish on drain-to-empty with unacked bytes so every lost `WIN`
        // except the very last one before a stall recovers on the burst tail.
        if self.write_buf.is_empty()
            && !self.local_wr_shutdown
            && !self.remote_fin
            && self.written_total > self.acked_total
        {
            self.acked_total = self.written_total;
            if let Ok(frame) = StreamFrame::encode_win(self.acked_total)
                && let Err((e, pf)) =
                    publish_frame(&parts.tx_pub, frame, &parts.abort, &parts.abort_ctx)
            {
                *put_failed = pf;
                return Err(e);
            }
        }
        Ok(())
    }

    fn maybe_shutdown_write(&mut self, local_sock: &UnixStream) {
        if self.remote_fin && self.write_buf.is_empty() && !self.local_wr_shutdown {
            let _ = local_sock.shutdown(Shutdown::Write);
            self.local_wr_shutdown = true;
        }
    }
}

/// Active state machine for a single bidirectional bus-to-UnixStream byte pump.
struct StreamPump {
    parts: PumpParts,
    local_sock: UnixStream,
    waiter: LocalWaiter,
    tx: TxWindow,
    rx: RxDrain,
    local_rd_eof: bool,
    checked_eof_close: bool,
    local_peer_closed: bool,
    checked_peer_after_fin: bool,
    put_failed: bool,
    read_buf: Vec<u8>,
}

impl StreamPump {
    fn drain_wake_and_collect_inbound(&mut self) -> Result<(), &'static str> {
        // 1. Drain wake pipe BEFORE clearing pending (M1), then check abort
        //    and collect inbound Zenoh state. Checking abort strictly AFTER
        //    `drain_and_clear` (paired with `SeqCst` on `aborted` and
        //    `pending`) guarantees a concurrent `StreamAbort::trigger` that
        //    coalesced into an already-pending wake cannot be lost before we
        //    park in `LocalWaiter::wait`.
        #[cfg(test)]
        if let Some(hook) = self.parts.on_drain_mid.as_mut() {
            self.parts
                .rx_state
                .wake
                .drain_and_clear_with_hook(self.parts.wake_rd.as_raw_fd(), hook);
        } else {
            self.parts
                .rx_state
                .wake
                .drain_and_clear(self.parts.wake_rd.as_raw_fd());
        }
        #[cfg(not(test))]
        self.parts
            .rx_state
            .wake
            .drain_and_clear(self.parts.wake_rd.as_raw_fd());
        if self.parts.abort.is_aborted() || self.parts.abort_ctx.is_done() {
            return Err(self.parts.abort.reason());
        }
        let mut st = self
            .parts
            .rx_state
            .inner
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if let Some(err) = st.protocol_err {
            // Fail-closed EOF immediately without writing corrupted bytes.
            return Err(err);
        }
        if st.remote_rst {
            // Peer sent abortive RST: immediate fail-closed EOF, no drain promised (M2).
            return Err("remote_rst");
        }
        self.tx.apply_win(st.max_win_acked)?;
        while let Some(chunk) = st.data_queue.pop_front() {
            self.rx.write_buf.push_back((chunk, 0));
        }
        if st.remote_fin {
            self.rx.remote_fin = true;
        }
        Ok(())
    }

    fn read_local_chunks(&mut self) -> Result<usize, &'static str> {
        let mut send_credit = self.tx.send_credit();
        let mut chunks_this_turn = 0usize;
        while !self.local_rd_eof
            && self.tx.initial_tx.is_empty()
            && send_credit > 0
            && chunks_this_turn < MAX_READ_CHUNKS_PER_TURN
        {
            let cap = (send_credit as usize).min(STREAM_CHUNK_MAX);
            match recv_nonblocking(&self.local_sock, &mut self.read_buf[..cap]) {
                Ok(0) => {
                    self.local_rd_eof = true;
                    self.tx.send_fin_once(&self.parts, &mut self.put_failed)?;
                    break;
                }
                Ok(n) => {
                    self.tx
                        .send_data(&self.read_buf[..n], &self.parts, &mut self.put_failed)?;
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
                    self.local_peer_closed = true;
                    if self.parts.role == PumpRole::Target {
                        self.local_rd_eof = true;
                        self.tx.send_fin_once(&self.parts, &mut self.put_failed)?;
                    }
                    break;
                }
                Err(_) => return Err("local_read_error"),
            }
        }
        Ok(chunks_this_turn)
    }

    fn check_completion(&mut self) -> Option<&'static str> {
        // 6. Distinguish half-close (`shutdown(SHUT_WR)`) from full close (`close()`)
        //    once read EOF is seen (M5), then check completion conditions.
        if self.local_rd_eof && !self.checked_eof_close {
            self.checked_eof_close = true;
            if !self.local_peer_closed
                && !self.rx.local_wr_shutdown
                && self.waiter.check_peer_write_closed(&self.local_sock)
            {
                self.local_peer_closed = true;
            }
        }
        if self.local_rd_eof && self.rx.remote_fin && self.rx.write_buf.is_empty() {
            return Some("eof");
        }
        if self.rx.remote_fin && self.rx.write_buf.is_empty() {
            if !self.checked_peer_after_fin && !self.parts.pub_match.is_peer_gone() {
                self.checked_peer_after_fin = true;
                self.parts
                    .pub_match
                    .confirm_or_rearm_after_fin(&self.parts.tx_pub, &self.parts.rx_state.wake);
            }
            if self.parts.pub_match.is_peer_gone() {
                // Peer finished sending (FIN) AND dropped its inbound subscriber
                // (full close rather than half-close), and we already flushed every
                // pre-FIN byte and called shutdown(SHUT_WR) on our local socket.
                // `is_peer_gone()` alone never closes the caller without FIN: FIN
                // and RST share the same publisher and priority as DATA, so they
                // arrive in order behind it, and a lost RST can only come from
                // Zenoh closing the transport, which fires the `alive` (or
                // stream-token) DELETE that aborts the pump.
                return Some("remote_eof");
            }
        }
        if self.local_peer_closed {
            match self.parts.role {
                PumpRole::Caller => {
                    // Viewer closed/SIGKILLed stream.sock completely (abortive
                    // full close, L4): tear down immediately (sending RST if
                    // FIN wasn't already sent) so `rmux/<caller>/stream/<id>`
                    // undeclares without waiting for credit.
                    return Some("local_close");
                }
                PumpRole::Target => {
                    // On target, exit once all readable bytes (e.g. ERROR
                    // restart) have been drained to `local_rd_eof` (FIN sent);
                    // if backpressured (`send_credit == 0`), park with `local_sock`
                    // disabled (M4) until WIN or caller abort.
                    if self.local_rd_eof {
                        return Some("local_close");
                    }
                }
            }
        }
        None
    }

    fn run(mut self) -> &'static str {
        let close_reason: &'static str = 'pump: loop {
            #[cfg(test)]
            if let Some(ref c) = self.parts.loop_iters {
                c.fetch_add(1, Ordering::Relaxed);
            }

            if let Err(reason) = self.drain_wake_and_collect_inbound() {
                break 'pump reason;
            }

            // 2. Non-blocking write of buffered inbound bytes to local UnixStream (B5).
            if let Err(reason) = self.rx.drain_to_local(
                &self.local_sock,
                &self.parts,
                &mut self.local_peer_closed,
                &mut self.put_failed,
            ) {
                break 'pump reason;
            }

            // 3. Deliver clean directional EOF to local peer once pre-FIN bytes are flushed.
            self.rx.maybe_shutdown_write(&self.local_sock);

            // 4. Flush any pipelined bytes that arrived right after the dial JSON line.
            if let Err(reason) = self.tx.flush_initial(&self.parts, &mut self.put_failed) {
                break 'pump reason;
            }

            // 5. Read local UnixStream while send_credit > 0 (capped chunks per turn).
            let chunks_this_turn = match self.read_local_chunks() {
                Ok(n) => n,
                Err(reason) => break 'pump reason,
            };

            if let Some(reason) = self.check_completion() {
                break 'pump reason;
            }

            let send_credit = self.tx.send_credit();
            // If we stopped reading solely due to MAX_READ_CHUNKS_PER_TURN and still
            // have credit or queued rx, loop immediately without parking.
            if chunks_this_turn >= MAX_READ_CHUNKS_PER_TURN && !self.local_rd_eof && send_credit > 0
            {
                continue;
            }
            // Re-check abort and pending wake before parking so no event is missed (M1).
            if self.parts.abort.is_aborted() || self.parts.abort_ctx.is_done() {
                break 'pump self.parts.abort.reason();
            }
            if self.parts.rx_state.wake.is_pending() {
                continue;
            }

            // 7. Park event-driven in `LocalWaiter` (zero timers, zero spin).
            let need_read = !self.local_rd_eof && self.tx.initial_tx.is_empty() && send_credit > 0;
            let need_write = !self.rx.write_buf.is_empty() && !self.rx.local_wr_shutdown;
            if let LocalWakeEvent::Error = self.waiter.wait(
                &self.local_sock,
                self.parts.wake_rd.as_raw_fd(),
                need_read,
                need_write,
                self.rx.local_wr_shutdown,
                &mut self.local_peer_closed,
            ) {
                break 'pump "poll_error";
            }
        };

        self.finish(close_reason)
    }

    fn finish(mut self, close_reason: &'static str) -> &'static str {
        // M2 + D: notify peer with best-effort `0x04 RST` on the same publisher and
        // priority as `DATA`/`FIN` on every fail-closed, error, shutdown, or abortive
        // close exit not already triggered by peer DELETE/RST or a prior failed `put()`.
        #[cfg(any(test, feature = "test-seams"))]
        let rst_suppressed = self
            .parts
            .suppress_rst
            .as_ref()
            .is_some_and(|f| f.load(Ordering::SeqCst));
        #[cfg(not(any(test, feature = "test-seams")))]
        let rst_suppressed = false;
        let send_rst = !self.put_failed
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
            && !(close_reason == "local_close" && self.tx.sent_fin);
        if send_rst {
            let _ = self.parts.tx_pub.put(StreamFrame::encode_rst()).wait();
        }

        // Epilogue: on clean remote EOF (`remote_eof` / `eof`), shut down read+write
        // and drain any unread local-writer bytes before closing `local_sock` so the
        // OS kernel does not convert the local reader's trailing EOF into `ECONNRESET`
        // when a viewer was still writing keystrokes as the remote service closed.
        if matches!(close_reason, "remote_eof" | "eof") {
            let _ = self.local_sock.shutdown(Shutdown::Both);
            let mut scratch = [0u8; 4096];
            while let Ok(n) = recv_nonblocking(&self.local_sock, &mut scratch) {
                if n == 0 {
                    break;
                }
            }
        }

        // Close kqueue waiter (macOS) before local socket, then undeclare
        // subscriber & stream token.
        #[allow(clippy::drop_non_drop)]
        drop(self.waiter);
        drop(self.local_sock);
        drop(self.parts._rx_sub);
        if let Some(mut tok) = self.parts.stream_token.take() {
            let _ = tok.undeclare();
        }
        drop(self.parts.pub_match);
        drop(self.parts.tx_pub);
        close_reason
    }
}

pub(super) fn run_stream_pump(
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
    let waiter = match LocalWaiter::open(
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

    let tx = TxWindow::new(parts.peer_init_window, initial_rx_from_local);
    let rx = RxDrain::new(parts.rx_window_limit, peer_already_closed);
    StreamPump {
        parts,
        local_sock,
        waiter,
        tx,
        rx,
        local_rd_eof: false,
        checked_eof_close: false,
        local_peer_closed: peer_already_closed,
        checked_peer_after_fin: false,
        put_failed: false,
        read_buf: vec![0u8; STREAM_CHUNK_MAX],
    }
    .run()
}
