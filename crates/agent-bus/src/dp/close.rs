//! Bidirectional `tokio::net::UnixStream` <-> QUIC stream bridge implementing
//! the full 6-row close-semantics matrix (`I4`, Checklist #7).
//!
//! # Critical `quinn 0.11` Invariant
//!
//! Dropping a `quinn::SendStream` **implicitly calls `finish()`** (sending a
//! clean `FIN`), which would mask truncated or crashed streams as cleanly
//! completed. [`ExplicitSendStream`] eliminates that hazard structurally: if
//! dropped while still open (e.g. on cancellation or an early error return), it
//! explicitly sends `RESET_STREAM(ERR_BRIDGE_ERROR)` before dropping the inner
//! stream.
//!
//! # Close-Semantics Matrix
//!
//! 1. **Target EOF, or `ECONNRESET` after bytes read:** `send.finish()` + await
//!    `send.stopped()` before returning (preserving drained `ERROR restart\n`).
//! 2. **`EPIPE`/`ECONNRESET` writing `client -> target`:** drop pending c2s
//!    bytes, keep draining `target -> client` to `send.finish()` + `stopped()`.
//! 3. **Viewer `SHUT_WR`:** `send.finish()` on `client -> target` only; keep
//!    reading `target -> client` until target EOF (`shutdown(SHUT_WR)` locally).
//! 4. **Viewer full close:** `send.reset(ERR_CLIENT_CLOSED)` +
//!    `recv.stop(ERR_CLIENT_CLOSED)` immediately.
//! 5. **QUIC connection lost (or remote `RESET_STREAM`):** abortive close of the
//!    local Unix socket (no flush, no `shutdown(SHUT_WR)`).
//! 6. **Any other bridge error or cancellation:** explicit
//!    `send.reset(ERR_BRIDGE_ERROR)` + `recv.stop(ERR_BRIDGE_ERROR)`; never rely
//!    on `SendStream::drop`.

use std::io;
use std::os::fd::{AsRawFd, RawFd};

use quinn::{ReadError, VarInt, WriteError};
use tokio::io::Interest;
use tokio::net::UnixStream;
use tokio::sync::watch;

/// Application close code for event-driven idle connection shutdown.
pub const ERR_CONN_IDLE: u32 = 0;
/// Stream error code when a caller/viewer closes its local socket completely.
pub const ERR_CLIENT_CLOSED: u32 = 1;
/// Stream error code for any bridge/local/internal error path.
pub const ERR_BRIDGE_ERROR: u32 = 2;
/// Stream error code when a stream open preamble is rejected or malformed.
pub const ERR_PREAMBLE_REJECTED: u32 = 3;
/// Connection/stream error code when the local endpoint shuts down.
pub const ERR_SHUTDOWN: u32 = 4;
/// Stream stop code sent by target after draining its own full close + `FIN` ACK.
pub const ERR_TARGET_CLOSED: u32 = 5;

const BRIDGE_BUF_SIZE: usize = 32 * 1024;

/// Which end of a bridged stream this side owns.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BridgeRole {
    /// Local socket faces a viewer / `stream.sock` client.
    Caller,
    /// Local socket faces a target service (such as `g3d-termd` or transcript).
    Target,
}

/// Terminal reason reported when [`bridge_stream`] completes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BridgeExitReason {
    /// Clean bidirectional EOF.
    Eof,
    /// Remote peer finished sending and closed its read side cleanly.
    RemoteEof,
    /// Target local service closed cleanly after draining output to `FIN` + `stopped()`.
    LocalClose,
    /// Target local service closed with `ECONNRESET` after bytes were read, drained to `FIN` + `stopped()`.
    LocalDrainedReset,
    /// Caller/viewer closed its full local socket (sent `RESET` + `STOP_SENDING`).
    ClientClosed,
    /// Remote peer reset the stream or sent `STOP_SENDING(ERR_CLIENT_CLOSED)`.
    RemoteReset,
    /// Underlying QUIC connection was lost (local socket closed abortively).
    ConnectionLost,
    /// Cancelled via shutdown watch channel.
    Cancelled,
    /// Local or QUIC I/O error (sent explicit `RESET(ERR_BRIDGE_ERROR)`).
    BridgeError,
}

impl BridgeExitReason {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Eof => "eof",
            Self::RemoteEof => "remote_eof",
            Self::LocalClose => "local_close",
            Self::LocalDrainedReset => "local_drained_reset",
            Self::ClientClosed => "client_closed",
            Self::RemoteReset => "remote_reset",
            Self::ConnectionLost => "connection_lost",
            Self::Cancelled => "cancelled",
            Self::BridgeError => "bridge_error",
        }
    }
}

/// Summary returned by [`bridge_stream`] for telemetry and audit hooks.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BridgeOutcome {
    pub reason: BridgeExitReason,
    pub bytes_local_to_quic: u64,
    pub bytes_quic_to_local: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SendState {
    Open,
    Finished,
    Reset,
}

/// Wrapper around [`quinn::SendStream`] that NEVER relies on `quinn`'s implicit
/// `FIN`-on-drop. If dropped while still [`SendState::Open`], it explicitly
/// calls `reset(ERR_BRIDGE_ERROR)`.
pub struct ExplicitSendStream {
    inner: quinn::SendStream,
    state: SendState,
}

impl ExplicitSendStream {
    pub fn new(inner: quinn::SendStream) -> Self {
        Self {
            inner,
            state: SendState::Open,
        }
    }

    pub async fn write(&mut self, buf: &[u8]) -> Result<usize, WriteError> {
        self.inner.write(buf).await
    }

    pub fn finish(&mut self) -> Result<(), quinn::ClosedStream> {
        if self.state != SendState::Open {
            return Ok(());
        }
        self.state = SendState::Finished;
        self.inner.finish()
    }

    pub fn reset(&mut self, code: u32) {
        if self.state == SendState::Reset {
            return;
        }
        self.state = SendState::Reset;
        let _ = self.inner.reset(VarInt::from_u32(code));
    }

    pub fn is_finished(&self) -> bool {
        self.state == SendState::Finished
    }

    pub fn is_reset(&self) -> bool {
        self.state == SendState::Reset
    }

    pub fn stopped(
        &self,
    ) -> impl std::future::Future<Output = Result<Option<VarInt>, quinn::StoppedError>>
    + Send
    + Sync
    + 'static {
        self.inner.stopped()
    }
}

impl Drop for ExplicitSendStream {
    fn drop(&mut self) {
        if self.state == SendState::Open {
            self.state = SendState::Reset;
            let _ = self.inner.reset(VarInt::from_u32(ERR_BRIDGE_ERROR));
        }
    }
}

/// Bridges a connected local [`UnixStream`] to a QUIC `(SendStream, RecvStream)`
/// pair according to the 6-row close-semantics matrix.
///
/// Guarantees that on any graceful `FIN` exit, `send.stopped().await` resolves
/// before returning so an event-driven idle connection close cannot drop
/// unacknowledged final bytes (such as `ERROR restart\n`).
pub async fn bridge_stream(
    role: BridgeRole,
    local: UnixStream,
    send: quinn::SendStream,
    mut recv: quinn::RecvStream,
    initial_local_to_quic: Vec<u8>,
    initial_quic_to_local: Vec<u8>,
    mut cancel: Option<watch::Receiver<bool>>,
) -> BridgeOutcome {
    let mut send = ExplicitSendStream::new(send);

    // Configure SIGPIPE-free writes on macOS; on Linux every write uses MSG_NOSIGNAL.
    let peer_already_closed = match configure_local_socket(&local) {
        Ok(closed) => closed,
        Err(_) => {
            send.reset(ERR_BRIDGE_ERROR);
            let _ = recv.stop(VarInt::from_u32(ERR_BRIDGE_ERROR));
            return BridgeOutcome {
                reason: BridgeExitReason::BridgeError,
                bytes_local_to_quic: 0,
                bytes_quic_to_local: 0,
            };
        }
    };

    let mut l2q_buf = initial_local_to_quic;
    let mut l2q_off = 0usize;
    let mut q2l_buf = initial_quic_to_local;
    let mut q2l_off = 0usize;
    let mut rx_chunk = vec![0u8; BRIDGE_BUF_SIZE];
    let mut tx_chunk = vec![0u8; BRIDGE_BUF_SIZE];

    let mut local_rd_eof = false;
    let mut local_bytes_read = l2q_buf.len() as u64;
    let mut local_wr_closed = peer_already_closed;
    let mut local_peer_closed = peer_already_closed;
    let mut local_drained_reset = false;
    let mut remote_fin = false;
    let mut peer_stopped_send = false;
    let mut peer_stop_code: Option<u32> = None;
    let mut bytes_local_to_quic = 0u64;
    let mut bytes_quic_to_local = 0u64;

    if peer_already_closed && !q2l_buf.is_empty() {
        q2l_buf.clear();
        q2l_off = 0;
    }

    let mut send_stopped = std::pin::pin!(send.stopped());
    let mut send_stopped_done = false;

    let reason = loop {
        if let Some(rx) = cancel.as_ref()
            && *rx.borrow()
        {
            send.reset(ERR_SHUTDOWN);
            let _ = recv.stop(VarInt::from_u32(ERR_SHUTDOWN));
            break BridgeExitReason::Cancelled;
        }

        // Deliver directional EOF to local peer once pre-FIN bytes are flushed.
        if remote_fin && q2l_off >= q2l_buf.len() && !local_wr_closed {
            shutdown_local_write(local.as_raw_fd());
            local_wr_closed = true;
        }

        // Clean bidirectional EOF (check BEFORE Row 4 so a viewer closing after
        // draining a completed target FIN exits cleanly with `Eof`).
        if local_rd_eof && l2q_off >= l2q_buf.len() && remote_fin && q2l_off >= q2l_buf.len() {
            if !send.is_finished() && !send.is_reset() && !peer_stopped_send {
                let _ = send.finish();
            }
            break BridgeExitReason::Eof;
        }

        // Row 4: Viewer full close -> reset + stop_sending immediately WITHOUT a
        // preceding `finish()` (otherwise the target could observe FIN before RESET
        // and deliver a graceful EOF to termd instead of an abort).
        if role == BridgeRole::Caller && local_peer_closed {
            send.reset(ERR_CLIENT_CLOSED);
            let _ = recv.stop(VarInt::from_u32(ERR_CLIENT_CLOSED));
            break BridgeExitReason::ClientClosed;
        }

        // Finish QUIC send side once local read hit EOF and buffered bytes drained
        // (half-close `SHUT_WR` on Caller, or Target EOF before remote FIN).
        if local_rd_eof
            && l2q_off >= l2q_buf.len()
            && !send.is_finished()
            && !send.is_reset()
            && !peer_stopped_send
        {
            let _ = send.finish();
        }

        // Row 1 & 2 on Target: target service closed completely and we finished
        // draining all target->client bytes to `send.finish()`. Exit loop so the
        // epilogue awaits `send.stopped()` before returning / closing connection.
        if role == BridgeRole::Target
            && local_rd_eof
            && l2q_off >= l2q_buf.len()
            && local_peer_closed
        {
            break if local_drained_reset {
                BridgeExitReason::LocalDrainedReset
            } else {
                BridgeExitReason::LocalClose
            };
        }

        // Target post-FIN `STOP_SENDING` (any code, including non-1 `ERR_BRIDGE_ERROR` /
        // `ERR_SHUTDOWN` / `0`): peer already finished sending (`remote_fin` + `SHUT_WR`
        // delivered) AND stopped reading (`peer_stopped_send`), so neither direction can
        // make further progress. Exit cleanly to close `local` and release guards.
        if role == BridgeRole::Target && remote_fin && q2l_off >= q2l_buf.len() && peer_stopped_send
        {
            if !send.is_finished() && !send.is_reset() {
                send.reset(peer_stop_code.unwrap_or(ERR_BRIDGE_ERROR));
            }
            break BridgeExitReason::RemoteReset;
        }

        // Caller drained remote FIN + target already sent STOP_SENDING after full close.
        if role == BridgeRole::Caller && remote_fin && q2l_off >= q2l_buf.len() && peer_stopped_send
        {
            if !send.is_finished() && !send.is_reset() {
                send.reset(ERR_TARGET_CLOSED);
            }
            break BridgeExitReason::RemoteEof;
        }

        let want_q_write = l2q_off < l2q_buf.len()
            && !send.is_finished()
            && !send.is_reset()
            && !peer_stopped_send;
        let want_l_read = l2q_off >= l2q_buf.len()
            && !local_rd_eof
            && !send.is_finished()
            && !send.is_reset()
            && !peer_stopped_send;
        let want_l_write = q2l_off < q2l_buf.len() && !local_wr_closed;
        let want_q_read = q2l_off >= q2l_buf.len() && !remote_fin;
        let want_send_stopped = !send_stopped_done;
        let want_cancel = cancel.is_some();

        // On Linux, after Caller `SHUT_WR` (when `want_l_read` is false and we are
        // still waiting on `recv`), watch `Interest::ERROR` so a subsequent viewer
        // full `close()` (`EPOLLHUP`) triggers Row 4 immediately without spinning.
        #[cfg(target_os = "linux")]
        let want_caller_hup =
            role == BridgeRole::Caller && local_rd_eof && !local_wr_closed && !local_peer_closed;
        #[cfg(not(target_os = "linux"))]
        let want_caller_hup = false;

        tokio::select! {
            biased;

            changed = async {
                match cancel.as_mut() {
                    Some(rx) => rx.changed().await,
                    None => std::future::pending().await,
                }
            }, if want_cancel => {
                if changed.is_err() || cancel.as_ref().is_some_and(|rx| *rx.borrow()) {
                    send.reset(ERR_SHUTDOWN);
                    let _ = recv.stop(VarInt::from_u32(ERR_SHUTDOWN));
                    break BridgeExitReason::Cancelled;
                }
            }

            res = &mut send_stopped, if want_send_stopped => {
                send_stopped_done = true;
                match res {
                    Ok(Some(code)) => {
                        if role == BridgeRole::Target && code == VarInt::from_u32(ERR_CLIENT_CLOSED) {
                            send.reset(ERR_CLIENT_CLOSED);
                            let _ = recv.stop(VarInt::from_u32(ERR_CLIENT_CLOSED));
                            break BridgeExitReason::RemoteReset;
                        }
                        peer_stopped_send = true;
                        peer_stop_code = Some(code.into_inner().min(u64::from(u32::MAX)) as u32);
                        l2q_buf.clear();
                        l2q_off = 0;
                    }
                    Ok(None) => {
                        // Our `FIN` and all preceding bytes have been acknowledged by peer.
                    }
                    Err(quinn::StoppedError::ConnectionLost(ref conn_err))
                        if role == BridgeRole::Caller && is_peer_idle_close(conn_err) =>
                    {
                        // Row 1 race (`I4`): Target's `send.stopped()` resolved once our
                        // QUIC stack ACKed its `FIN`, and dropping its last stream guard
                        // immediately sent `CONNECTION_CLOSE(ERR_CONN_IDLE)` while
                        // already-received `DataRecvd` bytes (e.g. `ERROR restart\n`) still
                        // sit in `recv` or `q2l_buf`. Stop sending and drain `recv` +
                        // `q2l_buf` to `local`; abort with `ConnectionLost` only if
                        // `recv.read()` itself returns `ReadError::ConnectionLost`.
                        peer_stopped_send = true;
                        l2q_buf.clear();
                        l2q_off = 0;
                    }
                    Err(_) => {
                        // Row 5: QUIC connection lost.
                        send.reset(ERR_BRIDGE_ERROR);
                        let _ = recv.stop(VarInt::from_u32(ERR_BRIDGE_ERROR));
                        break BridgeExitReason::ConnectionLost;
                    }
                }
            }

            res = send.write(&l2q_buf[l2q_off..]), if want_q_write => {
                match res {
                    Ok(n) => {
                        l2q_off += n;
                        bytes_local_to_quic = bytes_local_to_quic.saturating_add(n as u64);
                        if l2q_off >= l2q_buf.len() {
                            l2q_buf.clear();
                            l2q_off = 0;
                        }
                    }
                    Err(WriteError::Stopped(code)) => {
                        if role == BridgeRole::Target && code == VarInt::from_u32(ERR_CLIENT_CLOSED) {
                            send.reset(ERR_CLIENT_CLOSED);
                            let _ = recv.stop(VarInt::from_u32(ERR_CLIENT_CLOSED));
                            break BridgeExitReason::RemoteReset;
                        }
                        peer_stopped_send = true;
                        peer_stop_code = Some(code.into_inner().min(u64::from(u32::MAX)) as u32);
                        send_stopped_done = true;
                        l2q_buf.clear();
                        l2q_off = 0;
                    }
                    Err(WriteError::ConnectionLost(ref conn_err))
                        if role == BridgeRole::Caller && is_peer_idle_close(conn_err) =>
                    {
                        // Row 1 race (`I4`): peer closed idle after sending FIN; drain
                        // `recv` + `q2l_buf` to `local` instead of aborting prematurely.
                        peer_stopped_send = true;
                        send_stopped_done = true;
                        l2q_buf.clear();
                        l2q_off = 0;
                    }
                    Err(WriteError::ConnectionLost(_)) => {
                        send.reset(ERR_BRIDGE_ERROR);
                        let _ = recv.stop(VarInt::from_u32(ERR_BRIDGE_ERROR));
                        break BridgeExitReason::ConnectionLost;
                    }
                    Err(_) => {
                        send.reset(ERR_BRIDGE_ERROR);
                        let _ = recv.stop(VarInt::from_u32(ERR_BRIDGE_ERROR));
                        break BridgeExitReason::BridgeError;
                    }
                }
            }

            res = local.writable(), if want_l_write => {
                match res {
                    Ok(()) => {
                        match local.try_io(Interest::WRITABLE, || {
                            send_nonblocking_nosigpipe_fd(local.as_raw_fd(), &q2l_buf[q2l_off..])
                        }) {
                            Ok(0) => {
                                q2l_buf.clear();
                                q2l_off = 0;
                                local_wr_closed = true;
                                local_peer_closed = true;
                            }
                            Ok(n) => {
                                q2l_off += n;
                                bytes_quic_to_local = bytes_quic_to_local.saturating_add(n as u64);
                                if q2l_off >= q2l_buf.len() {
                                    q2l_buf.clear();
                                    q2l_off = 0;
                                }
                            }
                            Err(e) if e.kind() == io::ErrorKind::WouldBlock => {}
                            Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
                            Err(e)
                                if matches!(
                                    e.kind(),
                                    io::ErrorKind::BrokenPipe | io::ErrorKind::ConnectionReset
                                ) =>
                            {
                                // Row 2 (Target): drop pending c2s bytes and keep draining
                                // target->client to `finish()` + `stopped()`.
                                // Row 4 (Caller): `local_peer_closed = true` triggers reset
                                // at the top of the next iteration.
                                q2l_buf.clear();
                                q2l_off = 0;
                                local_wr_closed = true;
                                local_peer_closed = true;
                            }
                            Err(_) => {
                                send.reset(ERR_BRIDGE_ERROR);
                                let _ = recv.stop(VarInt::from_u32(ERR_BRIDGE_ERROR));
                                break BridgeExitReason::BridgeError;
                            }
                        }
                    }
                    Err(_) => {
                        send.reset(ERR_BRIDGE_ERROR);
                        let _ = recv.stop(VarInt::from_u32(ERR_BRIDGE_ERROR));
                        break BridgeExitReason::BridgeError;
                    }
                }
            }

            res = local.readable(), if want_l_read => {
                match res {
                    Ok(()) => {
                        match local.try_io(Interest::READABLE, || {
                            recv_nonblocking_fd(local.as_raw_fd(), &mut tx_chunk)
                        }) {
                            Ok(0) => {
                                local_rd_eof = true;
                                if !local_peer_closed
                                    && !local_wr_closed
                                    && is_local_peer_write_closed_fd(local.as_raw_fd())
                                {
                                    local_peer_closed = true;
                                }
                            }
                            Ok(n) => {
                                local_bytes_read = local_bytes_read.saturating_add(n as u64);
                                l2q_buf.extend_from_slice(&tx_chunk[..n]);
                                l2q_off = 0;
                            }
                            Err(e) if e.kind() == io::ErrorKind::WouldBlock => {}
                            Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
                            Err(e) if e.kind() == io::ErrorKind::ConnectionReset => {
                                match role {
                                    BridgeRole::Target if local_bytes_read > 0 => {
                                        // Row 1: Target wrote bytes (e.g. `ERROR restart\n`) and
                                        // closed with unread c2s bytes in its recv buffer.
                                        local_rd_eof = true;
                                        local_peer_closed = true;
                                        local_drained_reset = true;
                                    }
                                    BridgeRole::Caller => {
                                        // Row 4: Viewer closed completely with unread s2c bytes.
                                        send.reset(ERR_CLIENT_CLOSED);
                                        let _ = recv.stop(VarInt::from_u32(ERR_CLIENT_CLOSED));
                                        break BridgeExitReason::ClientClosed;
                                    }
                                    BridgeRole::Target => {
                                        // Row 6: Target reset before sending any bytes.
                                        send.reset(ERR_BRIDGE_ERROR);
                                        let _ = recv.stop(VarInt::from_u32(ERR_BRIDGE_ERROR));
                                        break BridgeExitReason::BridgeError;
                                    }
                                }
                            }
                            Err(_) => {
                                send.reset(ERR_BRIDGE_ERROR);
                                let _ = recv.stop(VarInt::from_u32(ERR_BRIDGE_ERROR));
                                break BridgeExitReason::BridgeError;
                            }
                        }
                    }
                    Err(_) => {
                        send.reset(ERR_BRIDGE_ERROR);
                        let _ = recv.stop(VarInt::from_u32(ERR_BRIDGE_ERROR));
                        break BridgeExitReason::BridgeError;
                    }
                }
            }

            res = recv.read(&mut rx_chunk), if want_q_read => {
                match res {
                    Ok(Some(n)) => {
                        if !local_wr_closed {
                            q2l_buf.extend_from_slice(&rx_chunk[..n]);
                            q2l_off = 0;
                        }
                        // On Row 2 (`local_wr_closed` on Target), discard c2s bytes
                        // silently so caller's send stream never stalls while target
                        // drains s2c bytes.
                    }
                    Ok(None) => {
                        remote_fin = true;
                    }
                    Err(ReadError::Reset(_)) => {
                        send.reset(ERR_BRIDGE_ERROR);
                        break BridgeExitReason::RemoteReset;
                    }
                    Err(ReadError::ConnectionLost(_)) => {
                        // Row 5: QUIC connection lost -> abortive close of local socket.
                        send.reset(ERR_BRIDGE_ERROR);
                        break BridgeExitReason::ConnectionLost;
                    }
                    Err(_) => {
                        send.reset(ERR_BRIDGE_ERROR);
                        let _ = recv.stop(VarInt::from_u32(ERR_BRIDGE_ERROR));
                        break BridgeExitReason::BridgeError;
                    }
                }
            }

            res = local.ready(Interest::ERROR), if want_caller_hup => {
                match res {
                    Ok(_) => {
                        if is_local_peer_write_closed_fd(local.as_raw_fd()) {
                            local_peer_closed = true;
                        } else {
                            // Clear spurious readiness if peer only did SHUT_WR.
                            let _ = local.try_io(Interest::ERROR, || Err::<(), _>(io::Error::from(io::ErrorKind::WouldBlock)));
                        }
                    }
                    Err(_) => {
                        send.reset(ERR_BRIDGE_ERROR);
                        let _ = recv.stop(VarInt::from_u32(ERR_BRIDGE_ERROR));
                        break BridgeExitReason::BridgeError;
                    }
                }
            }
        }
    };

    // Epilogue: on every graceful `FIN` path, send `STOP_SENDING(ERR_TARGET_CLOSED)`
    // (when target is fully closed) before awaiting `send.stopped()` so the peer
    // learns immediately and `Connection::close()` cannot drop the STOP_SENDING
    // frame or race ahead of unacknowledged `FIN` bytes.
    if matches!(
        reason,
        BridgeExitReason::Eof | BridgeExitReason::LocalClose | BridgeExitReason::LocalDrainedReset
    ) {
        if role == BridgeRole::Target && local_peer_closed && !remote_fin {
            let _ = recv.stop(VarInt::from_u32(ERR_TARGET_CLOSED));
        }
        if send.is_finished() && !send_stopped_done {
            let _ = (&mut send_stopped).await;
        }
    }

    // Explicit drop: on non-graceful exits, `local` is dropped abortively
    // without calling `shutdown(SHUT_WR)` or flushing queued bytes.
    drop(local);

    BridgeOutcome {
        reason,
        bytes_local_to_quic,
        bytes_quic_to_local,
    }
}

/// True when `err` is the peer's graceful `ApplicationClosed(ERR_CONN_IDLE)` close.
fn is_peer_idle_close(err: &quinn::ConnectionError) -> bool {
    matches!(
        err,
        quinn::ConnectionError::ApplicationClosed(ac)
            if ac.error_code == VarInt::from_u32(ERR_CONN_IDLE)
    )
}

fn configure_local_socket(sock: &UnixStream) -> io::Result<bool> {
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
                Some(libc::EINVAL | libc::ENOTCONN | libc::EPIPE | libc::ECONNRESET)
            ) {
                return Ok(true);
            }
            return Err(err);
        }
    }
    #[cfg(not(target_os = "macos"))]
    let _ = sock;
    Ok(false)
}

fn send_nonblocking_nosigpipe_fd(fd: RawFd, buf: &[u8]) -> io::Result<usize> {
    #[cfg(target_os = "linux")]
    let flags = libc::MSG_NOSIGNAL | libc::MSG_DONTWAIT;
    #[cfg(not(target_os = "linux"))]
    let flags = libc::MSG_DONTWAIT;
    // SAFETY: `fd` is an open connected Unix socket and `buf` is valid for `buf.len()` bytes.
    let n = unsafe { libc::send(fd, buf.as_ptr().cast(), buf.len(), flags) };
    if n < 0 {
        Err(io::Error::last_os_error())
    } else {
        Ok(n as usize)
    }
}

fn recv_nonblocking_fd(fd: RawFd, buf: &mut [u8]) -> io::Result<usize> {
    // SAFETY: `fd` is an open connected Unix socket and `buf` is valid for `buf.len()` writable bytes.
    let n = unsafe { libc::recv(fd, buf.as_mut_ptr().cast(), buf.len(), libc::MSG_DONTWAIT) };
    if n < 0 {
        Err(io::Error::last_os_error())
    } else {
        Ok(n as usize)
    }
}

fn shutdown_local_write(fd: RawFd) {
    // SAFETY: `fd` is an open socket descriptor.
    let _ = unsafe { libc::shutdown(fd, libc::SHUT_WR) };
}

/// Distinguishes a peer's full `close()` (read side closed too -> `EPIPE`/`ECONNRESET`
/// on 0-byte send / `EV_EOF` on kqueue `EVFILT_WRITE`) from a write-side half-close
/// (`shutdown(SHUT_WR)`).
pub(crate) fn is_local_peer_write_closed_fd(fd: RawFd) -> bool {
    if let Err(e) = send_nonblocking_nosigpipe_fd(fd, &[])
        && matches!(
            e.kind(),
            io::ErrorKind::BrokenPipe | io::ErrorKind::ConnectionReset
        )
    {
        return true;
    }
    #[cfg(target_os = "macos")]
    {
        use std::os::fd::{FromRawFd, OwnedFd};
        // SAFETY: scratch kqueue fd for a 0-timeout EVFILT_WRITE EV_EOF probe.
        let kq_raw = unsafe { libc::kqueue() };
        if kq_raw < 0 {
            return false;
        }
        // SAFETY: freshly created owned kqueue fd.
        let probe_kq = unsafe { OwnedFd::from_raw_fd(kq_raw) };
        let add = libc::kevent {
            ident: fd as usize,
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
    #[cfg(not(target_os = "macos"))]
    {
        false
    }
}
