//! Per-connection `poll(2)`/`kqueue` event loop and lifecycle management for
//! `<bus_dir>/control.sock`.

use std::collections::HashSet;
use std::io;
use std::os::fd::{AsRawFd, OwnedFd};
use std::os::unix::net::UnixStream;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex};

use agent_bus::{CancelFn, Context, DoneGuard};
use agent_wire::{
    CONTROL_CLOSE_TOO_MANY_CONNECTIONS, CONTROL_EV_CLOSING, ControlClosingEvent, ControlResponse,
};

#[cfg(target_os = "macos")]
use super::super::bus_sock::wait_write_or_wake_macos;
use super::super::bus_sock::{
    ActiveConns, configure_control_sock, configure_nosigpipe, drain_fd, is_peer_write_closed,
    send_nosigpipe, wake_fd,
};
use super::super::signals::nonblocking_pipe;
use super::dispatch::ConnSession;
use super::framing::{
    ConnInbox, OutboundQueue, drain_unread_nonblocking, encode_closing_line, encode_response_line,
    should_exit_on_read_eof,
};
use super::peer_caller::ConnPeerCaller;
use super::{ControlShared, MAX_CONTROL_CONNS, MAX_CONTROL_REQ_LINE};

pub(super) fn spawn_control_conn(
    sock: UnixStream,
    shared: Arc<ControlShared>,
    stop: Arc<AtomicBool>,
    stop_ctx: Context,
    conns: &ActiveConns,
) {
    let Some(guard) = conns.try_enter(MAX_CONTROL_CONNS) else {
        if configure_nosigpipe(&sock).is_ok() {
            let closing = ControlClosingEvent {
                ev: CONTROL_EV_CLOSING.to_string(),
                reason: CONTROL_CLOSE_TOO_MANY_CONNECTIONS.to_string(),
                limit_bytes: 0,
                message: format!(
                    "bus control server at connection limit ({MAX_CONTROL_CONNS}); closing connection"
                ),
            };
            if let Some(line) = encode_closing_line(&closing) {
                let _ = send_nosigpipe(&sock, &line);
            }
            drain_unread_nonblocking(&sock);
        }
        return;
    };
    let conn_id = shared.next_conn_id.fetch_add(1, Ordering::Relaxed);
    let _ = std::thread::Builder::new()
        .name("bus-control-conn".into())
        .spawn(move || {
            let _guard = guard;
            handle_control_conn(conn_id, sock, shared, stop, stop_ctx);
        });
}

fn handle_control_conn(
    conn_id: u64,
    sock: UnixStream,
    shared: Arc<ControlShared>,
    stop: Arc<AtomicBool>,
    stop_ctx: Context,
) {
    handle_control_conn_with_hook(conn_id, sock, shared, stop, stop_ctx, || {});
}

pub(super) fn handle_control_conn_with_hook<F: FnMut()>(
    conn_id: u64,
    sock: UnixStream,
    shared: Arc<ControlShared>,
    stop: Arc<AtomicBool>,
    stop_ctx: Context,
    before_drain: F,
) {
    if let Some(conn) = ControlConn::new(conn_id, sock, shared, stop, stop_ctx) {
        conn.run(before_drain);
    }
}

enum PollStep {
    Continue,
    Break,
    ReadReady,
}

/// Owns all per-connection socket I/O, framing buffers, wake pipe, and logical
/// [`ConnSession`] state for one client connected to `control.sock`.
struct ControlConn {
    sock: UnixStream,
    stop: Arc<AtomicBool>,
    conn_wake_rd: OwnedFd,
    _on_stop: Option<DoneGuard>,
    conn_cancel: CancelFn,
    read_buf: Vec<u8>,
    out: OutboundQueue,
    write_closed: bool,
    read_eof: bool,
    close_after_flush: bool,
    session: ConnSession,
}

impl ControlConn {
    fn new(
        conn_id: u64,
        sock: UnixStream,
        shared: Arc<ControlShared>,
        stop: Arc<AtomicBool>,
        stop_ctx: Context,
    ) -> Option<Self> {
        #[cfg(test)]
        let peer_caller = Arc::new(match shared.test_runtime.peer_caller_override.clone() {
            Some(caller) => ConnPeerCaller::fixed(caller),
            None => ConnPeerCaller::from_socket(&sock),
        });
        #[cfg(not(test))]
        let peer_caller = Arc::new(ConnPeerCaller::from_socket(&sock));

        let write_closed = match configure_control_sock(&sock) {
            Ok(writable) => !writable,
            Err(_) => return None,
        };
        #[cfg(test)]
        if let Some(bytes) = shared.test_runtime.sock_sndbuf {
            // SAFETY: valid setsockopt on owned UnixStream fd for tests mimicking
            // smaller macOS AF_UNIX send buffers.
            unsafe {
                libc::setsockopt(
                    sock.as_raw_fd(),
                    libc::SOL_SOCKET,
                    libc::SO_SNDBUF,
                    (&raw const bytes).cast(),
                    std::mem::size_of::<libc::c_int>() as libc::socklen_t,
                );
            }
        }
        let (conn_wake_rd, conn_wake_wr) = nonblocking_pipe().ok()?;
        let conn_wake_wr = Arc::new(conn_wake_wr);
        let (conn_ctx, conn_cancel) = Context::with_cancel(&stop_ctx);
        let wake_on_stop = Arc::clone(&conn_wake_wr);
        let on_stop = stop_ctx.on_done(move || wake_fd(wake_on_stop.as_raw_fd()));

        let max_event_out_bytes = shared.max_event_out_bytes;
        let inbox = Arc::new(ConnInbox::new(conn_wake_wr, max_event_out_bytes));
        let rpc_workers = Arc::new((Mutex::new(0usize), Condvar::new()));

        Some(Self {
            sock,
            stop,
            conn_wake_rd,
            _on_stop: on_stop,
            conn_cancel,
            read_buf: Vec::with_capacity(512),
            out: OutboundQueue::new(max_event_out_bytes),
            write_closed,
            read_eof: false,
            close_after_flush: false,
            session: ConnSession {
                conn_id,
                shared,
                peer_caller,
                conn_ctx,
                inbox,
                rpc_workers,
                owned_focus_clients: HashSet::new(),
                local_guard: None,
                remote_guard: None,
            },
        })
    }

    fn flush_out(&mut self) {
        if self.write_closed {
            return;
        }
        if self.out.flush_to(&self.sock) {
            self.handle_write_closed();
        }
    }

    /// Discards queued outbound frames and stops event delivery once the peer
    /// read side is gone (`EPIPE`/`ECONNRESET`), without exiting `'conn` while
    /// `!read_eof` so any remaining complete buffered request lines are still
    /// read and executed for their side effects.
    fn handle_write_closed(&mut self) {
        self.write_closed = true;
        self.out.clear();
        self.session.drop_event_guards();
        let mut st = self
            .session
            .inbox
            .mu
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        st.subscribed = false;
        st.events.clear();
        st.event_bytes = 0;
    }

    fn enter_slow_closing(&mut self, keep_non_event_replies: bool, limit_bytes: usize, what: &str) {
        self.session.drop_event_guards();
        self.conn_cancel.cancel();
        {
            let mut st = self
                .session
                .inbox
                .mu
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            st.subscribed = false;
            st.slow_overflow = true;
            st.events.clear();
            st.event_bytes = 0;
            st.rpc_replies.clear();
        }
        self.out
            .prepare_slow_closing(keep_non_event_replies, limit_bytes, what);
        self.close_after_flush = true;
        #[cfg(test)]
        self.session.shared.test_runtime.status.note_slow_closing();
    }

    fn drain_inbox(&mut self) {
        if self.close_after_flush || self.write_closed {
            let mut st = self
                .session
                .inbox
                .mu
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            st.rpc_replies.clear();
            st.events.clear();
            st.event_bytes = 0;
            return;
        }
        let (rpc_replies, events, slow_overflow) = {
            let mut st = self
                .session
                .inbox
                .mu
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            let replies = std::mem::take(&mut st.rpc_replies);
            let evs = std::mem::take(&mut st.events);
            st.event_bytes = 0;
            (replies, evs, st.slow_overflow)
        };
        if slow_overflow {
            let max_ev = self.session.shared.max_event_out_bytes;
            self.enter_slow_closing(true, max_ev, "outbound event queue");
            return;
        }
        for line in rpc_replies {
            if let Err((limit, what)) = self.out.push(line, false) {
                self.enter_slow_closing(false, limit, what);
                return;
            }
        }
        for line in events {
            if let Err((limit, what)) = self.out.push(line, true) {
                self.enter_slow_closing(what == "outbound event queue", limit, what);
                return;
            }
        }
    }

    fn reject_oversized_request(&mut self, clear_read_buf: bool) {
        let line = encode_response_line(&ControlResponse {
            id: 0,
            ok: false,
            error: format!("request line exceeds {MAX_CONTROL_REQ_LINE} bytes"),
            ..Default::default()
        });
        self.session.drop_event_guards();
        self.session
            .inbox
            .mu
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .subscribed = false;
        if !self.write_closed {
            let _ = self.out.push(Arc::from(line), false);
        }
        self.close_after_flush = true;
        if clear_read_buf {
            self.read_buf.clear();
        }
    }

    fn poll_once(&mut self) -> PollStep {
        // 3. Park event-driven on `poll(2)` (or macOS `kqueue` for write-only
        // waits after read EOF / slow-closing so XNU's sticky half-close
        // `POLLHUP` never spins). Zero timers, zero sleeps.
        #[cfg(target_os = "macos")]
        if (self.read_eof || self.close_after_flush) && !self.out.is_empty() && !self.write_closed {
            return match wait_write_or_wake_macos(&self.sock, self.conn_wake_rd.as_raw_fd()) {
                Ok(true) => {
                    if self.close_after_flush {
                        PollStep::Break
                    } else {
                        self.handle_write_closed();
                        PollStep::Continue
                    }
                }
                Ok(false) => PollStep::Continue,
                Err(e) if e.kind() == io::ErrorKind::Interrupted => PollStep::Continue,
                Err(_) => PollStep::Break,
            };
        }

        let mut sock_events: libc::c_short = 0;
        if !self.read_eof && !self.close_after_flush {
            sock_events |= libc::POLLIN;
        }
        if !self.out.is_empty() && !self.write_closed {
            sock_events |= libc::POLLOUT;
        }
        #[cfg(target_os = "macos")]
        let sock_fd = if (self.read_eof || self.close_after_flush)
            && (self.out.is_empty() || self.write_closed)
        {
            -1
        } else {
            self.sock.as_raw_fd()
        };
        #[cfg(not(target_os = "macos"))]
        let sock_fd = if self.read_eof && self.write_closed {
            -1
        } else {
            self.sock.as_raw_fd()
        };

        let mut fds = [
            libc::pollfd {
                fd: sock_fd,
                events: sock_events,
                revents: 0,
            },
            libc::pollfd {
                fd: self.conn_wake_rd.as_raw_fd(),
                events: libc::POLLIN,
                revents: 0,
            },
        ];
        // SAFETY: valid 2-element pollfd array on owned open fds (or -1 when socket wait is unneeded).
        let rc = unsafe { libc::poll(fds.as_mut_ptr(), fds.len() as libc::nfds_t, -1) };
        if rc < 0 {
            if io::Error::last_os_error().kind() == io::ErrorKind::Interrupted {
                return PollStep::Continue;
            }
            return PollStep::Break;
        }
        if self.stop.load(Ordering::SeqCst) {
            return PollStep::Break;
        }
        if (fds[0].revents & libc::POLLNVAL) != 0 {
            return PollStep::Break;
        }
        // Never set `read_eof` from POLLHUP or break on POLLERR while unread
        // request bytes may still sit in the socket buffer: on macOS
        // `shutdown(SHUT_WR)` raises POLLHUP alongside unread POLLIN bytes,
        // and on both platforms a full `close()` may raise POLLHUP/POLLERR
        // while complete request lines remain buffered in the kernel. Only
        // treat POLLHUP/POLLERR as write-side close once we are done reading.
        if (self.read_eof || self.close_after_flush)
            && ((fds[0].revents & libc::POLLERR) != 0
                || ((fds[0].revents & libc::POLLHUP) != 0 && is_peer_write_closed(&self.sock)))
        {
            if self.close_after_flush {
                return PollStep::Break;
            }
            self.handle_write_closed();
            return PollStep::Continue;
        }

        if !self.read_eof
            && !self.close_after_flush
            && (fds[0].revents & (libc::POLLIN | libc::POLLHUP | libc::POLLERR)) != 0
        {
            PollStep::ReadReady
        } else {
            PollStep::Continue
        }
    }

    /// Reads incoming NDJSON request lines non-blockingly, bounded per outer
    /// iteration so a flood cannot hold off stop. Returns `true` if server stop
    /// was signaled and the caller should exit `'conn`.
    fn read_and_dispatch(&mut self) -> bool {
        let mut tmp = [0u8; 4096];
        let mut bytes_this_iter = 0usize;
        let recv_cap = self.session.shared.recv_bytes_per_iter();
        loop {
            if self.stop.load(Ordering::SeqCst) {
                return true;
            }
            if bytes_this_iter >= recv_cap {
                break;
            }
            let want = tmp.len().min(recv_cap - bytes_this_iter);
            // SAFETY: non-blocking recv on owned socket fd into stack buffer.
            let n = unsafe {
                libc::recv(
                    self.sock.as_raw_fd(),
                    tmp.as_mut_ptr().cast(),
                    want,
                    libc::MSG_DONTWAIT,
                )
            };
            if n > 0 {
                bytes_this_iter += n as usize;
                self.read_buf.extend_from_slice(&tmp[..n as usize]);
                loop {
                    if self.stop.load(Ordering::SeqCst) {
                        return true;
                    }
                    let Some(pos) = self.read_buf.iter().position(|&b| b == b'\n') else {
                        if self.read_buf.len() > MAX_CONTROL_REQ_LINE {
                            self.reject_oversized_request(true);
                        }
                        break;
                    };
                    let mut req_line: Vec<u8> = self.read_buf.drain(..=pos).collect();
                    req_line.pop(); // strip '\n'
                    if req_line.last() == Some(&b'\r') {
                        req_line.pop();
                    }
                    if req_line.len() > MAX_CONTROL_REQ_LINE {
                        self.reject_oversized_request(false);
                        break;
                    }
                    if req_line.is_empty() {
                        continue;
                    }
                    let dispatched = self.session.dispatch_line(&req_line);
                    if dispatched.drop_unsent_events {
                        self.out.drop_unsent_events();
                    }
                    if !self.write_closed {
                        for (bytes, is_event) in dispatched.frames {
                            if let Err((limit, what)) = self.out.push(Arc::from(bytes), is_event) {
                                self.enter_slow_closing(
                                    what == "outbound event queue",
                                    limit,
                                    what,
                                );
                                break;
                            }
                        }
                    }
                    if self.close_after_flush {
                        break;
                    }
                }
                if self.close_after_flush {
                    break;
                }
            } else if n == 0 {
                self.read_eof = true;
                break;
            } else {
                let err = io::Error::last_os_error();
                if err.kind() == io::ErrorKind::Interrupted {
                    continue;
                }
                if err.kind() == io::ErrorKind::WouldBlock {
                    break;
                }
                self.read_eof = true;
                self.write_closed = true;
                self.out.clear();
                break;
            }
        }
        false
    }

    fn run<F: FnMut()>(mut self, mut before_drain: F) {
        'conn: loop {
            // 1. Drain the wake pipe BEFORE checking `stop` so a concurrent
            // `ControlServer::stop()` can never have its one-shot wake byte eaten
            // by `drain_fd` after `stop.load` returned false.
            before_drain();
            drain_fd(self.conn_wake_rd.as_raw_fd());
            if self.stop.load(Ordering::SeqCst) {
                break 'conn;
            }

            // Pre-flush `out` before moving new `inbox` events into it so that
            // when `POLLOUT` wakes us with freed socket space, already-queued
            // bytes drain first and do not falsely trigger `max_event_out_bytes`.
            if !self.out.is_empty() && !self.write_closed {
                self.flush_out();
            }

            self.drain_inbox();

            // 2. Non-blocking write flush of `out`.
            if !self.out.is_empty() && !self.write_closed {
                self.flush_out();
            }

            if self.close_after_flush && (self.out.is_empty() || self.write_closed) {
                break 'conn;
            }

            // If client reached EOF on its write side, keep going while there are
            // queued replies, in-flight RPCs, pending replies in `inbox`, or an
            // active event stream whose peer read side is still open
            // (`shutdown(SHUT_WR)`).
            if self.read_eof
                && (self.out.is_empty() || self.write_closed)
                && should_exit_on_read_eof(
                    &self.session.rpc_workers,
                    &self.session.inbox,
                    &self.sock,
                    self.write_closed,
                )
            {
                break 'conn;
            }

            // Re-check inbox and `stop` right before parking in `poll(2)` /
            // `kqueue` so a wake racing `drain_fd` can never strand an event,
            // RPC reply, or shutdown signal.
            if self.stop.load(Ordering::SeqCst) {
                break 'conn;
            }
            if !self.close_after_flush && !self.write_closed {
                let st = self
                    .session
                    .inbox
                    .mu
                    .lock()
                    .unwrap_or_else(|e| e.into_inner());
                if st.slow_overflow || !st.rpc_replies.is_empty() || !st.events.is_empty() {
                    continue 'conn;
                }
            }

            match self.poll_once() {
                PollStep::Continue => continue 'conn,
                PollStep::Break => break 'conn,
                PollStep::ReadReady => {
                    // 4. Read incoming NDJSON request lines non-blockingly on
                    // POLLIN, POLLHUP, or POLLERR, bounded per outer iteration
                    // so a flood cannot hold off stop. `read_eof` is set
                    // strictly when `recv` returns 0 (or a terminal recv error
                    // after buffered bytes drain).
                    if self.read_and_dispatch() {
                        break 'conn;
                    }
                }
            }
        }

        self.teardown();
    }

    fn teardown(self) {
        // Teardown: cancel in-flight RPCs, mark inbox closed so late off-slot spawn
        // replies drop cleanly, drop event subscriptions & socket, immediately
        // auto-clear owned focus records, then join any canceled RPC worker threads
        // before releasing the connection slot.
        let Self {
            sock,
            conn_wake_rd,
            _on_stop,
            conn_cancel,
            close_after_flush,
            mut session,
            ..
        } = self;

        conn_cancel.cancel();
        {
            let mut st = session.inbox.mu.lock().unwrap_or_else(|e| e.into_inner());
            st.closed = true;
            st.rpc_replies.clear();
            st.events.clear();
            st.event_bytes = 0;
        }
        session.drop_event_guards();
        if close_after_flush {
            drain_unread_nonblocking(&sock);
        }
        drop(sock);
        session
            .shared
            .focus
            .clear_owned_on_disconnect(session.conn_id, &session.owned_focus_clients);
        session.wait_rpc_workers();
        drop(conn_wake_rd);
        drop(_on_stop);
    }
}
